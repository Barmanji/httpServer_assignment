use std::{
    io,
    path::{Path, PathBuf},
};

use clap::Parser;
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

const MAX_RESPONSE_HEADER_BYTES: usize = 16 * 1024;
const MAX_RESPONSE_HEADERS: usize = 64;
const CLIENT_BUFFER_BYTES: usize = 16 * 1024;

#[derive(Debug, Parser)]
#[command(version, about = "Download an artifact over HTTP")]
struct Cli {
    /// HTTP URL of the artifact to download.
    #[arg(long)]
    url: String,

    /// Destination path to publish after verification.
    #[arg(long)]
    output: PathBuf,
}

struct HttpUrl {
    host: String,
    host_header: String,
    port: u16,
    target: String,
}

impl HttpUrl {
    fn parse(value: &str) -> io::Result<Self> {
        let rest = value
            .strip_prefix("http://")
            .ok_or_else(|| invalid("only http:// URLs are supported"))?;
        if rest.contains('#') || rest.contains('@') {
            return Err(invalid(
                "URL fragments and user information are unsupported",
            ));
        }
        let split = rest.find(['/', '?']).unwrap_or(rest.len());
        let authority = &rest[..split];
        let path = &rest[split..];
        if authority.is_empty() || authority.bytes().any(|byte| byte <= b' ' || byte >= 0x7f) {
            return Err(invalid("URL authority is empty or invalid"));
        }

        let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
            let close = bracketed
                .find(']')
                .ok_or_else(|| invalid("invalid IPv6 URL host"))?;
            let host = &bracketed[..close];
            let suffix = &bracketed[close + 1..];
            let port = if suffix.is_empty() {
                80
            } else {
                suffix
                    .strip_prefix(':')
                    .ok_or_else(|| invalid("invalid URL port"))?
                    .parse()
                    .map_err(|_| invalid("invalid URL port"))?
            };
            (host.to_owned(), port)
        } else if let Some((host, port)) = authority.rsplit_once(':') {
            if host.contains(':') {
                return Err(invalid("IPv6 URL hosts must use brackets"));
            }
            (
                host.to_owned(),
                port.parse().map_err(|_| invalid("invalid URL port"))?,
            )
        } else {
            (authority.to_owned(), 80)
        };
        if host.is_empty() || port == 0 {
            return Err(invalid("URL host and port must be valid"));
        }
        let target = match path {
            "" => "/".to_owned(),
            value if value.starts_with('?') => format!("/{value}"),
            value => value.to_owned(),
        };
        if target.bytes().any(|byte| byte <= b' ' || byte == 0x7f) {
            return Err(invalid("URL path contains an invalid character"));
        }
        Ok(Self {
            host,
            host_header: authority.to_owned(),
            port,
            target,
        })
    }
}

pub(crate) async fn download_once(url: &str, output: &Path) -> io::Result<()> {
    let url = HttpUrl::parse(url)?;
    let mut stream = TcpStream::connect((url.host.as_str(), url.port)).await?;
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept-Encoding: identity\r\n\r\n",
        url.target, url.host_header
    );
    stream.write_all(request.as_bytes()).await?;

    let mut header_bytes = Vec::with_capacity(4096);
    let (header_end, length) = loop {
        if let Some(parsed) = parse_response_headers(&header_bytes)? {
            break parsed;
        }
        if header_bytes.len() >= MAX_RESPONSE_HEADER_BYTES {
            return Err(invalid("HTTP response headers exceed the size limit"));
        }
        let mut buffer = [0; 4096];
        let read = stream.read(&mut buffer).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "server closed before response headers completed",
            ));
        }
        header_bytes.extend_from_slice(&buffer[..read]);
        if header_bytes.len() > MAX_RESPONSE_HEADER_BYTES {
            return Err(invalid("HTTP response headers exceed the size limit"));
        }
    };

    let part_path = part_path(output);
    let mut file = File::create(part_path).await?;
    let mut remaining = length;
    let prefetched = header_bytes.len() - header_end;
    if prefetched > 0 {
        let initial = prefetched.min(usize::try_from(remaining).unwrap_or(usize::MAX));
        file.write_all(&header_bytes[header_end..header_end + initial])
            .await?;
        remaining -= initial as u64;
    }
    let mut buffer = [0; CLIENT_BUFFER_BYTES];
    while remaining > 0 {
        let maximum = usize::try_from(remaining.min(buffer.len() as u64))
            .map_err(|_| io::Error::other("response chunk length overflow"))?;
        let read = stream.read(&mut buffer[..maximum]).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "response body ended before Content-Length",
            ));
        }
        file.write_all(&buffer[..read]).await?;
        remaining -= read as u64;
    }
    file.flush().await
}

fn parse_response_headers(bytes: &[u8]) -> io::Result<Option<(usize, u64)>> {
    let mut response = [httparse::EMPTY_HEADER; MAX_RESPONSE_HEADERS];
    let mut parsed = httparse::Response::new(&mut response);
    let end = match parsed.parse(bytes) {
        Ok(httparse::Status::Complete(end)) => end,
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(_) => return Err(invalid("malformed HTTP response headers")),
    };
    if parsed.version != Some(1) || parsed.code != Some(200) {
        return Err(invalid("server did not return HTTP/1.1 200 OK"));
    }
    let mut content_length = None;
    for header in parsed.headers.iter() {
        if header.name.eq_ignore_ascii_case("Transfer-Encoding") {
            return Err(invalid("transfer-encoded responses are unsupported"));
        }
        if header.name.eq_ignore_ascii_case("Content-Length") {
            if content_length.is_some() {
                return Err(invalid("duplicate Content-Length header"));
            }
            let value = std::str::from_utf8(header.value)
                .map_err(|_| invalid("invalid Content-Length header"))?;
            content_length = Some(
                value
                    .parse::<u64>()
                    .map_err(|_| invalid("invalid Content-Length header"))?,
            );
        }
    }
    let length = content_length.ok_or_else(|| invalid("response has no Content-Length"))?;
    Ok(Some((end, length)))
}

fn part_path(output: &Path) -> PathBuf {
    let mut name = output.as_os_str().to_owned();
    name.push(".part");
    PathBuf::from(name)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[allow(dead_code, reason = "the CLI binary calls this entry point")]
pub(crate) async fn run() -> io::Result<()> {
    let cli = Cli::parse();
    download_once(&cli.url, &cli.output).await?;
    println!("Downloaded response to {}.part", cli.output.display());
    Ok(())
}
