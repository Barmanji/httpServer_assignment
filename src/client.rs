use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use clap::Parser;
use sha2::{Digest, Sha256};
use tokio::{
    fs::{self, File, OpenOptions},
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, sleep, timeout, timeout_at},
};

const MAX_RESPONSE_HEADER_BYTES: usize = 16 * 1024;
const MAX_RESPONSE_HEADERS: usize = 64;
const CLIENT_BUFFER_BYTES: usize = 16 * 1024;
const MAX_ATTEMPTS: usize = 5;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const READ_PROGRESS_TIMEOUT: Duration = Duration::from_secs(60);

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
        if rest.contains('#') {
            return Err(invalid("URL fragments are unsupported"));
        }
        let split = rest.find(['/', '?']).unwrap_or(rest.len());
        let authority = &rest[..split];
        if authority.contains('@') {
            return Err(invalid("URL user information is unsupported"));
        }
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

fn part_path(output: &Path) -> PathBuf {
    let mut name = output.as_os_str().to_owned();
    name.push(".part");
    PathBuf::from(name)
}

fn metadata_path(output: &Path) -> PathBuf {
    let mut name = output.as_os_str().to_owned();
    name.push(".part.meta");
    PathBuf::from(name)
}

#[derive(Clone)]
struct Version {
    etag: String,
    total: u64,
    digest: [u8; 32],
}

struct ResponseHead {
    status: u16,
    length: u64,
    etag: String,
    digest: [u8; 32],
    content_range: Option<(u64, u64, u64)>,
}

pub(crate) async fn download_resumable(url: &str, output: &Path) -> io::Result<()> {
    let url = HttpUrl::parse(url)?;
    let part = part_path(output);
    let sidecar = metadata_path(output);
    if let Some(version) = load_version(&sidecar).await?
        && let Ok(metadata) = fs::metadata(&part).await
        && metadata.len() == version.total
    {
        if verify_part(&part, &version).await.is_ok() {
            return publish(&part, &sidecar, output).await;
        }
        fs::remove_file(&part).await?;
        fs::remove_file(&sidecar).await?;
    }

    for attempt in 0..MAX_ATTEMPTS {
        match download_attempt(&url, &part, &sidecar).await {
            Ok(version) => {
                if let Err(error) = verify_part(&part, &version).await {
                    fs::remove_file(&part).await?;
                    fs::remove_file(&sidecar).await?;
                    return Err(error);
                }
                return publish(&part, &sidecar, output).await;
            }
            Err(error) if retryable(&error) && attempt + 1 < MAX_ATTEMPTS => {
                sleep(Duration::from_millis(100 * (1 << attempt))).await;
            }
            Err(error) => return Err(error),
        }
    }
    unreachable!("every attempt returns or retries")
}

async fn download_attempt(url: &HttpUrl, part: &Path, sidecar: &Path) -> io::Result<Version> {
    let saved = load_version(sidecar).await?;
    let offset = if let Some(version) = &saved {
        match fs::metadata(part).await {
            Ok(metadata) if metadata.len() < version.total => metadata.len(),
            Ok(_) | Err(_) => 0,
        }
    } else {
        0
    };
    let mut stream = timeout(
        CONNECT_TIMEOUT,
        TcpStream::connect((url.host.as_str(), url.port)),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TCP connect timed out"))??;
    let range = if offset > 0 {
        let version = saved
            .as_ref()
            .ok_or_else(|| invalid("missing saved version"))?;
        format!("Range: bytes={offset}-\r\nIf-Range: {}\r\n", version.etag)
    } else {
        String::new()
    };
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\nAccept-Encoding: identity\r\n{range}\r\n",
        url.target, url.host_header
    );
    stream.write_all(request.as_bytes()).await?;
    let (head, buffer, body_start) = read_response_head(&mut stream).await?;

    let (mut file, version) = match head.status {
        200 => {
            let version = Version {
                etag: head.etag,
                total: head.length,
                digest: head.digest,
            };
            let file = File::create(part).await?;
            save_version(sidecar, &version).await?;
            (file, version)
        }
        206 => {
            let old = saved.ok_or_else(|| invalid("unsolicited partial response"))?;
            let (start, end, total) = head
                .content_range
                .ok_or_else(|| invalid("missing Content-Range"))?;
            if offset == 0
                || start != offset
                || total != old.total
                || end.checked_add(1) != Some(total)
                || end - start + 1 != head.length
                || head.etag != old.etag
                || head.digest != old.digest
            {
                return Err(invalid(
                    "partial response does not match saved artifact version",
                ));
            }
            let file = OpenOptions::new().append(true).open(part).await?;
            (file, old)
        }
        _ => return Err(invalid("server returned an unsupported HTTP status")),
    };
    let result = stream_body(&mut stream, &mut file, &buffer[body_start..], head.length).await;
    file.flush().await?;
    result?;
    Ok(version)
}

async fn read_response_head(stream: &mut TcpStream) -> io::Result<(ResponseHead, Vec<u8>, usize)> {
    let mut bytes = Vec::with_capacity(4096);
    let deadline = Instant::now() + HEADER_TIMEOUT;
    loop {
        if let Some((head, end)) = parse_resumable_headers(&bytes)? {
            return Ok((head, bytes, end));
        }
        if bytes.len() >= MAX_RESPONSE_HEADER_BYTES {
            return Err(invalid("HTTP response headers exceed the size limit"));
        }
        let mut chunk = [0; 4096];
        let capacity = (MAX_RESPONSE_HEADER_BYTES - bytes.len()).min(chunk.len());
        let read = timeout_at(deadline, stream.read(&mut chunk[..capacity]))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "response headers timed out"))??;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "response headers ended early",
            ));
        }
        bytes.extend_from_slice(&chunk[..read]);
    }
}

fn parse_resumable_headers(bytes: &[u8]) -> io::Result<Option<(ResponseHead, usize)>> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_RESPONSE_HEADERS];
    let mut parsed = httparse::Response::new(&mut headers);
    let end = match parsed.parse(bytes) {
        Ok(httparse::Status::Complete(end)) => end,
        Ok(httparse::Status::Partial) => return Ok(None),
        Err(_) => return Err(invalid("malformed HTTP response headers")),
    };
    if bytes[..end]
        .iter()
        .enumerate()
        .any(|(index, byte)| *byte == b'\n' && (index == 0 || bytes[index - 1] != b'\r'))
    {
        return Err(invalid("HTTP response headers require CRLF line endings"));
    }
    if parsed.version != Some(1) {
        return Err(invalid("server did not return HTTP/1.1"));
    }
    let status = parsed
        .code
        .ok_or_else(|| invalid("missing HTTP response status"))?;
    if matches!(status, 408 | 429 | 500 | 502 | 503 | 504) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            format!("temporary HTTP status {status}"),
        ));
    }
    if status != 200 && status != 206 {
        return Err(invalid("server returned an unsupported HTTP status"));
    }
    let mut length = None;
    let mut etag = None;
    let mut digest = None;
    let mut content_range = None;
    for header in parsed.headers.iter() {
        let value =
            std::str::from_utf8(header.value).map_err(|_| invalid("non-ASCII response header"))?;
        if header.name.eq_ignore_ascii_case("Transfer-Encoding") {
            return Err(invalid("transfer-encoded responses are unsupported"));
        } else if header.name.eq_ignore_ascii_case("Content-Length") {
            if length
                .replace(
                    value
                        .parse()
                        .map_err(|_| invalid("invalid Content-Length"))?,
                )
                .is_some()
            {
                return Err(invalid("duplicate Content-Length"));
            }
        } else if header.name.eq_ignore_ascii_case("ETag") {
            if etag.replace(value.to_owned()).is_some() {
                return Err(invalid("duplicate ETag"));
            }
        } else if header.name.eq_ignore_ascii_case("Repr-Digest") {
            if digest.replace(parse_digest(value)?).is_some() {
                return Err(invalid("duplicate Repr-Digest"));
            }
        } else if header.name.eq_ignore_ascii_case("Content-Range")
            && content_range.replace(parse_content_range(value)?).is_some()
        {
            return Err(invalid("duplicate Content-Range"));
        }
    }
    let etag = etag.ok_or_else(|| invalid("missing ETag"))?;
    if !valid_etag(&etag) {
        return Err(invalid("weak or invalid ETag"));
    }
    Ok(Some((
        ResponseHead {
            status,
            length: length.ok_or_else(|| invalid("missing Content-Length"))?,
            etag,
            digest: digest.ok_or_else(|| invalid("missing Repr-Digest"))?,
            content_range,
        },
        end,
    )))
}

fn valid_etag(value: &str) -> bool {
    value.len() >= 2
        && value.starts_with('"')
        && value.ends_with('"')
        && value[1..value.len() - 1]
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && byte != b'"')
}

fn parse_digest(value: &str) -> io::Result<[u8; 32]> {
    let encoded = value
        .strip_prefix("sha-256=:")
        .and_then(|rest| rest.strip_suffix(':'))
        .ok_or_else(|| invalid("unsupported Repr-Digest"))?;
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| invalid("invalid Repr-Digest"))?;
    bytes
        .try_into()
        .map_err(|_| invalid("SHA-256 digest must contain 32 bytes"))
}

fn parse_content_range(value: &str) -> io::Result<(u64, u64, u64)> {
    let (span, total) = value
        .strip_prefix("bytes ")
        .and_then(|rest| rest.split_once('/'))
        .ok_or_else(|| invalid("invalid Content-Range"))?;
    let (start, end) = span
        .split_once('-')
        .ok_or_else(|| invalid("invalid Content-Range"))?;
    let start: u64 = start
        .parse()
        .map_err(|_| invalid("invalid Content-Range start"))?;
    let end: u64 = end
        .parse()
        .map_err(|_| invalid("invalid Content-Range end"))?;
    let total: u64 = total
        .parse()
        .map_err(|_| invalid("invalid Content-Range total"))?;
    if start > end || end >= total {
        return Err(invalid("unsatisfiable Content-Range"));
    }
    Ok((start, end, total))
}

async fn stream_body(
    stream: &mut TcpStream,
    file: &mut File,
    initial: &[u8],
    length: u64,
) -> io::Result<()> {
    let mut remaining = length;
    let first = initial
        .len()
        .min(usize::try_from(remaining).unwrap_or(usize::MAX));
    file.write_all(&initial[..first]).await?;
    remaining -= first as u64;
    let mut buffer = [0; CLIENT_BUFFER_BYTES];
    while remaining > 0 {
        let maximum = remaining.min(buffer.len() as u64) as usize;
        let read = timeout(READ_PROGRESS_TIMEOUT, stream.read(&mut buffer[..maximum]))
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    "response body stopped making progress",
                )
            })??;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "response body ended early",
            ));
        }
        file.write_all(&buffer[..read]).await?;
        remaining -= read as u64;
    }
    Ok(())
}

async fn load_version(path: &Path) -> io::Result<Option<Version>> {
    let metadata = match fs::metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if metadata.len() > 512 {
        return Ok(None);
    }
    let text = match fs::read_to_string(path).await {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::InvalidData => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut lines = text.lines();
    let (Some(etag), Some(total), Some(digest), None) =
        (lines.next(), lines.next(), lines.next(), lines.next())
    else {
        return Ok(None);
    };
    if !valid_etag(etag) {
        return Ok(None);
    }
    let Ok(total) = total.parse() else {
        return Ok(None);
    };
    let Ok(digest) = parse_digest(digest) else {
        return Ok(None);
    };
    Ok(Some(Version {
        etag: etag.to_owned(),
        total,
        digest,
    }))
}

async fn save_version(path: &Path, version: &Version) -> io::Result<()> {
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    let temporary = PathBuf::from(temporary);
    let mut file = File::create(&temporary).await?;
    file.write_all(
        format!(
            "{}\n{}\nsha-256=:{}:\n",
            version.etag,
            version.total,
            STANDARD.encode(version.digest)
        )
        .as_bytes(),
    )
    .await?;
    file.sync_all().await?;
    fs::rename(temporary, path).await
}

async fn verify_part(path: &Path, version: &Version) -> io::Result<()> {
    let mut file = File::open(path).await?;
    if file.metadata().await?.len() != version.total {
        return Err(invalid(
            "downloaded file size does not match artifact metadata",
        ));
    }
    let mut hasher = Sha256::new();
    let mut buffer = [0; CLIENT_BUFFER_BYTES];
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    let actual: [u8; 32] = hasher.finalize().into();
    if actual != version.digest {
        return Err(invalid(
            "downloaded artifact SHA-256 does not match Repr-Digest",
        ));
    }
    Ok(())
}

async fn publish(part: &Path, sidecar: &Path, output: &Path) -> io::Result<()> {
    File::open(part).await?.sync_all().await?;
    fs::remove_file(sidecar).await?;
    fs::rename(part, output).await
}

fn retryable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::TimedOut
            | io::ErrorKind::Interrupted
    )
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[allow(dead_code, reason = "the CLI binary calls this entry point")]
pub(crate) async fn run() -> io::Result<()> {
    let cli = Cli::parse();
    download_resumable(&cli.url, &cli.output).await?;
    println!("Verified artifact at {}", cli.output.display());
    Ok(())
}
