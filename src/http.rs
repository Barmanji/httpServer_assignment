use std::{
    io,
    time::{Duration, SystemTime},
};

use tokio::net::TcpStream;
use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::{Instant, timeout, timeout_at},
};

use crate::metrics::Metrics;
use crate::range::ByteRange;

const MAX_HEADER_BYTES: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;

fn date_header() -> String {
    format!("Date: {}\r\n", httpdate::fmt_http_date(SystemTime::now()))
}

#[derive(Debug)]
pub(crate) struct Request {
    pub(crate) method: String,
    pub(crate) target: String,
    headers: Vec<(String, Vec<u8>)>,
}

impl Request {
    pub(crate) fn path(&self) -> &str {
        self.target
            .split_once('?')
            .map_or(self.target.as_str(), |(path, _)| path)
    }

    pub(crate) fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers
            .iter()
            .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_slice())
    }

    pub(crate) fn header_values<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a [u8]> {
        self.headers
            .iter()
            .filter(move |(header_name, _)| header_name.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_slice())
    }

    pub(crate) fn connection_close(&self) -> bool {
        self.headers.iter().any(|(name, value)| {
            name.eq_ignore_ascii_case("Connection")
                && value
                    .split(|byte| *byte == b',')
                    .any(|token| token.trim_ascii().eq_ignore_ascii_case(b"close"))
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Status {
    BadRequest,
    PreconditionFailed,
    Forbidden,
    NotFound,
    MethodNotAllowed,
    RequestTimeout,
    InternalServerError,
}

pub(crate) async fn write_all_with_progress<W>(
    writer: &mut W,
    bytes: &[u8],
    progress_timeout: Duration,
) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut written = 0;
    while written < bytes.len() {
        let count = timeout(progress_timeout, writer.write(&bytes[written..]))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "socket write stalled"))??;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "socket closed during write",
            ));
        }
        written += count;
    }
    Ok(())
}

pub(crate) async fn write_artifact_with_progress(
    stream: &mut TcpStream,
    bytes: &[u8],
    progress_timeout: Duration,
    metrics: &Metrics,
) -> io::Result<()> {
    let mut written = 0;
    while written < bytes.len() {
        let count = timeout(progress_timeout, stream.write(&bytes[written..]))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "socket write stalled"))??;
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "socket closed during write",
            ));
        }
        written += count;
        metrics.add_artifact_bytes(count as u64);
    }
    Ok(())
}

pub(crate) async fn write_metrics_response(
    stream: &mut TcpStream,
    body: &str,
    head_only: bool,
    close: bool,
    progress_timeout: Duration,
) -> io::Result<()> {
    let connection = if close { "Connection: close\r\n" } else { "" };
    let date = date_header();
    let head = format!(
        "HTTP/1.1 200 OK\r\n{date}Content-Length: {}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n{connection}\r\n",
        body.len()
    );
    write_all_with_progress(stream, head.as_bytes(), progress_timeout).await?;
    if !head_only {
        write_all_with_progress(stream, body.as_bytes(), progress_timeout).await?;
    }
    Ok(())
}

pub(crate) async fn write_file_headers(
    stream: &mut TcpStream,
    length: u64,
    digest: &str,
    etag: &str,
    close: bool,
    progress_timeout: Duration,
    metrics: &Metrics,
) -> io::Result<()> {
    let connection = if close { "Connection: close\r\n" } else { "" };
    let date = date_header();
    let head = format!(
        "HTTP/1.1 200 OK\r\n{date}Content-Length: {length}\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n{connection}\r\n"
    );
    write_all_with_progress(stream, head.as_bytes(), progress_timeout).await?;
    metrics.record_response(200);
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "keeps response fields explicit at this call site"
)]
pub(crate) async fn write_range_headers(
    stream: &mut TcpStream,
    range: &ByteRange,
    total: u64,
    digest: &str,
    etag: &str,
    close: bool,
    progress_timeout: Duration,
    metrics: &Metrics,
) -> io::Result<()> {
    let ByteRange::Closed { start, end } = range else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "response range must be resolved",
        ));
    };
    let length = end - start + 1;
    let connection = if close { "Connection: close\r\n" } else { "" };
    let date = date_header();
    let head = format!(
        "HTTP/1.1 206 Partial Content\r\n{date}Content-Length: {length}\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n{connection}\r\n"
    );
    write_all_with_progress(stream, head.as_bytes(), progress_timeout).await?;
    metrics.record_response(206);
    Ok(())
}

pub(crate) async fn write_unsatisfiable_range(
    stream: &mut TcpStream,
    total: u64,
    close: bool,
    progress_timeout: Duration,
    metrics: &Metrics,
) -> io::Result<()> {
    let connection = if close { "Connection: close\r\n" } else { "" };
    let date = date_header();
    let head = format!(
        "HTTP/1.1 416 Range Not Satisfiable\r\n{date}Content-Length: 0\r\nContent-Range: bytes */{total}\r\n{connection}\r\n"
    );
    write_all_with_progress(stream, head.as_bytes(), progress_timeout).await?;
    metrics.record_response(416);
    Ok(())
}

pub(crate) fn new_multipart_boundary() -> io::Result<String> {
    let mut random = [0u8; 16];
    rustix::rand::getrandom(&mut random, rustix::rand::GetRandomFlags::empty())
        .map_err(|error| io::Error::from_raw_os_error(error.raw_os_error()))?;
    let mut boundary = String::with_capacity(32);
    for byte in random {
        use std::fmt::Write as _;
        write!(&mut boundary, "{byte:02x}").map_err(io::Error::other)?;
    }
    Ok(boundary)
}

pub(crate) fn multipart_content_length(
    ranges: &[ByteRange],
    total: u64,
    boundary: &str,
) -> io::Result<u64> {
    let mut length = 0u64;
    for range in ranges {
        let ByteRange::Closed { start, end } = range else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unresolved multipart range",
            ));
        };
        let part_header = format!(
            "--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Range: bytes {start}-{end}/{total}\r\n\r\n"
        );
        let part_length = end - start + 1;
        length = length
            .checked_add(part_header.len() as u64)
            .and_then(|value| value.checked_add(part_length))
            .and_then(|value| value.checked_add(2))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "multipart body length overflow")
            })?;
    }
    length
        .checked_add(format!("--{boundary}--\r\n").len() as u64)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "multipart body length overflow"))
}

#[allow(
    clippy::too_many_arguments,
    reason = "keeps response fields explicit at this call site"
)]
pub(crate) async fn write_multipart_headers(
    stream: &mut TcpStream,
    boundary: &str,
    length: u64,
    digest: &str,
    etag: &str,
    close: bool,
    progress_timeout: Duration,
    metrics: &Metrics,
) -> io::Result<()> {
    let connection = if close { "Connection: close\r\n" } else { "" };
    let date = date_header();
    let head = format!(
        "HTTP/1.1 206 Partial Content\r\n{date}Content-Length: {length}\r\nContent-Type: multipart/byteranges; boundary={boundary}\r\nAccept-Ranges: bytes\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n{connection}\r\n"
    );
    write_all_with_progress(stream, head.as_bytes(), progress_timeout).await?;
    metrics.record_response(206);
    Ok(())
}

pub(crate) async fn write_not_modified(
    stream: &mut TcpStream,
    etag: &str,
    close: bool,
    progress_timeout: Duration,
    metrics: &Metrics,
) -> io::Result<()> {
    let connection = if close { "Connection: close\r\n" } else { "" };
    let date = date_header();
    let head = format!("HTTP/1.1 304 Not Modified\r\n{date}ETag: {etag}\r\n{connection}\r\n");
    write_all_with_progress(stream, head.as_bytes(), progress_timeout).await?;
    metrics.record_response(304);
    Ok(())
}

pub(crate) async fn write_empty_response(
    stream: &mut TcpStream,
    status: Status,
    close: bool,
    progress_timeout: Duration,
    metrics: &Metrics,
) -> io::Result<()> {
    let (status_line, allow, code) = match status {
        Status::BadRequest => ("HTTP/1.1 400 Bad Request", "", 400),
        Status::PreconditionFailed => ("HTTP/1.1 412 Precondition Failed", "", 412),
        Status::Forbidden => ("HTTP/1.1 403 Forbidden", "", 403),
        Status::NotFound => ("HTTP/1.1 404 Not Found", "", 404),
        Status::MethodNotAllowed => (
            "HTTP/1.1 405 Method Not Allowed",
            "Allow: GET, HEAD\r\n",
            405,
        ),
        Status::RequestTimeout => ("HTTP/1.1 408 Request Timeout", "", 408),
        Status::InternalServerError => ("HTTP/1.1 500 Internal Server Error", "", 500),
    };
    let connection = if close { "Connection: close\r\n" } else { "" };
    let date = date_header();
    let head = format!("{status_line}\r\n{date}Content-Length: 0\r\n{allow}{connection}\r\n");
    write_all_with_progress(stream, head.as_bytes(), progress_timeout).await?;
    metrics.record_response(code);
    Ok(())
}

fn invalid_request(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub(crate) fn parse_request(bytes: &[u8]) -> io::Result<Option<(Request, usize)>> {
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut parsed = httparse::Request::new(&mut headers);
    let header_end = match parsed.parse(bytes) {
        Ok(httparse::Status::Partial) => return Ok(None),
        Ok(httparse::Status::Complete(header_end)) => header_end,
        Err(_) => return Err(invalid_request("malformed HTTP request")),
    };

    let raw_headers = &bytes[..header_end];
    if raw_headers
        .iter()
        .enumerate()
        .any(|(index, byte)| *byte == b'\n' && (index == 0 || raw_headers[index - 1] != b'\r'))
    {
        return Err(invalid_request("HTTP headers require CRLF line endings"));
    }
    if parsed.version != Some(1) {
        return Err(invalid_request("HTTP/1.1 is required"));
    }

    let mut host_count = 0;
    let mut content_length_count = 0;
    for header in parsed.headers.iter() {
        if header.name.eq_ignore_ascii_case("Host") {
            host_count += 1;
            if header.value.iter().any(|byte| !byte.is_ascii_graphic()) {
                return Err(invalid_request("invalid Host header"));
            }
        }
        if header.name.eq_ignore_ascii_case("Transfer-Encoding") {
            return Err(invalid_request("request transfer encoding is unsupported"));
        }
        if header.name.eq_ignore_ascii_case("Content-Length") {
            content_length_count += 1;
            let length = std::str::from_utf8(header.value)
                .ok()
                .filter(|value| {
                    !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
                })
                .and_then(|value| value.parse::<u64>().ok());
            if length != Some(0) {
                return Err(invalid_request("request body is unsupported"));
            }
        }
    }
    if host_count != 1 || content_length_count > 1 {
        return Err(invalid_request("ambiguous HTTP request headers"));
    }

    let method = parsed
        .method
        .ok_or_else(|| invalid_request("missing HTTP method"))?
        .to_owned();
    let target = parsed
        .path
        .ok_or_else(|| invalid_request("missing request target"))?
        .to_owned();
    let headers = parsed
        .headers
        .iter()
        .map(|header| (header.name.to_owned(), header.value.to_vec()))
        .collect();

    Ok(Some((
        Request {
            method,
            target,
            headers,
        },
        header_end,
    )))
}

pub(crate) struct RequestReader {
    buffer: [u8; MAX_HEADER_BYTES],
    used: usize,
    header_timeout: Duration,
}

impl RequestReader {
    pub(crate) fn new(header_timeout: Duration) -> Self {
        Self {
            buffer: [0; MAX_HEADER_BYTES],
            used: 0,
            header_timeout,
        }
    }

    pub(crate) async fn read_request(
        &mut self,
        stream: &mut TcpStream,
    ) -> io::Result<Option<Request>> {
        let deadline = Instant::now() + self.header_timeout;
        loop {
            if let Some((request, header_end)) = parse_request(&self.buffer[..self.used])? {
                self.buffer.copy_within(header_end..self.used, 0);
                self.used -= header_end;
                return Ok(Some(request));
            }
            if self.used == self.buffer.len() {
                return Err(invalid_request("HTTP headers exceed 8 KiB"));
            }

            let count = timeout_at(deadline, stream.read(&mut self.buffer[self.used..]))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "request header timed out")
                })??;
            if count == 0 {
                return if self.used == 0 {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "connection closed during HTTP headers",
                    ))
                };
            }
            self.used += count;
        }
    }
}
