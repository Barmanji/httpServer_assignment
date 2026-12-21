use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use clap::Parser;
use reqwest::{
    Client, Url, Version as HttpVersion,
    header::{
        ACCEPT_ENCODING, CONTENT_ENCODING, CONTENT_LENGTH, CONTENT_RANGE, ETAG, HeaderMap,
        IF_RANGE, RANGE,
    },
    redirect::Policy,
};
use sha2::{Digest, Sha256};
use tokio::{
    fs::{self, File, OpenOptions},
    io::{AsyncReadExt, AsyncWriteExt},
    time::sleep,
};

const CLIENT_BUFFER_BYTES: usize = 16 * 1024;
const MAX_ATTEMPTS: usize = 5;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const READ_PROGRESS_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_SIDECAR_BYTES: u64 = 4096;

#[derive(Debug, Parser)]
#[command(version, about = "Download an artifact over HTTP or HTTPS")]
struct Cli {
    /// HTTP or HTTPS URL of the artifact to download.
    #[arg(long)]
    url: String,

    /// Destination path to publish after verification.
    #[arg(long)]
    output: PathBuf,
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
    source_url: String,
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
    let url = Url::parse(url).map_err(|_| invalid("invalid artifact URL"))?;
    if !matches!(url.scheme(), "http" | "https") || url.host().is_none() {
        return Err(invalid("artifact URL must use HTTP or HTTPS"));
    }
    if url.fragment().is_some() || !url.username().is_empty() || url.password().is_some() {
        return Err(invalid(
            "URL fragments and user information are unsupported",
        ));
    }
    let source_url = url.as_str();
    if source_url.len() > 3000 {
        return Err(invalid("artifact URL is too long to persist safely"));
    }
    let client = Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .read_timeout(READ_PROGRESS_TIMEOUT)
        .redirect(Policy::none())
        .http1_only()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .build()
        .map_err(transport_error)?;
    let part = part_path(output);
    let sidecar = metadata_path(output);
    if let Some(version) = load_version(&sidecar).await?
        && version.source_url == source_url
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
        match download_attempt(&client, &url, &part, &sidecar).await {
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

async fn download_attempt(
    client: &Client,
    url: &Url,
    part: &Path,
    sidecar: &Path,
) -> io::Result<Version> {
    let saved = load_version(sidecar)
        .await?
        .filter(|version| version.source_url == url.as_str());
    let offset = if let Some(version) = &saved {
        match fs::metadata(part).await {
            Ok(metadata) if metadata.len() < version.total => metadata.len(),
            Ok(_) | Err(_) => 0,
        }
    } else {
        0
    };
    let mut request = client.get(url.clone()).header(ACCEPT_ENCODING, "identity");
    if offset > 0 {
        let version = saved
            .as_ref()
            .ok_or_else(|| invalid("missing saved version"))?;
        request = request
            .header(RANGE, format!("bytes={offset}-"))
            .header(IF_RANGE, version.etag.as_str());
    }
    let mut response = request.send().await.map_err(transport_error)?;
    let head = parse_resumable_headers(&response)?;

    let (mut file, version) = match head.status {
        200 => {
            let version = Version {
                source_url: url.as_str().to_owned(),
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
    let result = stream_body(&mut response, &mut file, head.length).await;
    file.flush().await?;
    result?;
    Ok(version)
}

fn parse_resumable_headers(response: &reqwest::Response) -> io::Result<ResponseHead> {
    if response.version() != HttpVersion::HTTP_11 {
        return Err(invalid("server did not return HTTP/1.1"));
    }
    let status = response.status().as_u16();
    if matches!(status, 408 | 429 | 500 | 502 | 503 | 504) {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            format!("temporary HTTP status {status}"),
        ));
    }
    if status != 200 && status != 206 {
        return Err(invalid("server returned an unsupported HTTP status"));
    }
    let headers = response.headers();
    if headers.contains_key(reqwest::header::TRANSFER_ENCODING) {
        return Err(invalid("transfer-encoded responses are unsupported"));
    }
    if let Some(encoding) = optional_header(headers, CONTENT_ENCODING)?
        && !encoding.eq_ignore_ascii_case("identity")
    {
        return Err(invalid("encoded artifact responses are unsupported"));
    }
    let length = required_header(headers, CONTENT_LENGTH)?
        .parse()
        .map_err(|_| invalid("invalid Content-Length"))?;
    let etag = required_header(headers, ETAG)?.to_owned();
    if !valid_etag(&etag) {
        return Err(invalid("weak or invalid ETag"));
    }
    let digest = parse_digest(required_header(
        headers,
        reqwest::header::HeaderName::from_static("repr-digest"),
    )?)?;
    let content_range = optional_header(headers, CONTENT_RANGE)?
        .map(parse_content_range)
        .transpose()?;
    Ok(ResponseHead {
        status,
        length,
        etag,
        digest,
        content_range,
    })
}

fn required_header(headers: &HeaderMap, name: reqwest::header::HeaderName) -> io::Result<&str> {
    optional_header(headers, name)?
        .ok_or_else(|| invalid("missing required artifact response header"))
}

fn optional_header(
    headers: &HeaderMap,
    name: reqwest::header::HeaderName,
) -> io::Result<Option<&str>> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(invalid("duplicate artifact response header"));
    }
    value
        .map(|value| {
            value
                .to_str()
                .map_err(|_| invalid("non-ASCII response header"))
        })
        .transpose()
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
    response: &mut reqwest::Response,
    file: &mut File,
    length: u64,
) -> io::Result<()> {
    let mut remaining = length;
    while remaining > 0 {
        let chunk = response
            .chunk()
            .await
            .map_err(transport_error)?
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::UnexpectedEof, "response body ended early")
            })?;
        if chunk.len() as u64 > remaining {
            return Err(invalid("response body exceeds Content-Length"));
        }
        for bytes in chunk.chunks(CLIENT_BUFFER_BYTES) {
            file.write_all(bytes).await?;
        }
        remaining -= chunk.len() as u64;
    }
    Ok(())
}

async fn load_version(path: &Path) -> io::Result<Option<Version>> {
    let metadata = match fs::metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if metadata.len() > MAX_SIDECAR_BYTES {
        return Ok(None);
    }
    let text = match fs::read_to_string(path).await {
        Ok(text) => text,
        Err(error) if error.kind() == io::ErrorKind::InvalidData => return Ok(None),
        Err(error) => return Err(error),
    };
    let mut lines = text.lines();
    let (Some("v2"), Some(source_url), Some(etag), Some(total), Some(digest), None) = (
        lines.next(),
        lines.next(),
        lines.next(),
        lines.next(),
        lines.next(),
        lines.next(),
    ) else {
        return Ok(None);
    };
    if !valid_etag(etag) || source_url.is_empty() {
        return Ok(None);
    }
    let Ok(total) = total.parse() else {
        return Ok(None);
    };
    let Ok(digest) = parse_digest(digest) else {
        return Ok(None);
    };
    Ok(Some(Version {
        source_url: source_url.to_owned(),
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
            "v2\n{}\n{}\n{}\nsha-256=:{}:\n",
            version.source_url,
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

fn transport_error(error: reqwest::Error) -> io::Error {
    let kind = if error.is_timeout() {
        io::ErrorKind::TimedOut
    } else if error.is_connect() || error.is_body() || error.is_decode() {
        io::ErrorKind::ConnectionAborted
    } else {
        io::ErrorKind::InvalidData
    };
    io::Error::new(kind, error)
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
