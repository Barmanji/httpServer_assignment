use std::io;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const MAX_HEADER_BYTES: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;

#[derive(Debug)]
pub(crate) struct Request {
    pub(crate) method: String,
    pub(crate) target: String,
    headers: Vec<(String, Vec<u8>)>,
}

impl Request {
    pub(crate) fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers
            .iter()
            .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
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

pub(crate) enum Status {
    BadRequest,
    NotFound,
    MethodNotAllowed,
}

pub(crate) async fn write_file_headers(
    stream: &mut TcpStream,
    length: u64,
    close: bool,
) -> io::Result<()> {
    let connection = if close { "Connection: close\r\n" } else { "" };
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\n{connection}\r\n"
    );
    stream.write_all(head.as_bytes()).await
}

pub(crate) async fn write_range_headers(
    stream: &mut TcpStream,
    start: u64,
    end: u64,
    total: u64,
    close: bool,
) -> io::Result<()> {
    let length = end - start + 1;
    let connection = if close { "Connection: close\r\n" } else { "" };
    let head = format!(
        "HTTP/1.1 206 Partial Content\r\nContent-Length: {length}\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\n{connection}\r\n"
    );
    stream.write_all(head.as_bytes()).await
}

pub(crate) async fn write_unsatisfiable_range(
    stream: &mut TcpStream,
    total: u64,
    close: bool,
) -> io::Result<()> {
    let connection = if close { "Connection: close\r\n" } else { "" };
    let head = format!(
        "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nContent-Range: bytes */{total}\r\n{connection}\r\n"
    );
    stream.write_all(head.as_bytes()).await
}

pub(crate) async fn write_empty_response(
    stream: &mut TcpStream,
    status: Status,
    close: bool,
) -> io::Result<()> {
    let (status_line, allow) = match status {
        Status::BadRequest => ("HTTP/1.1 400 Bad Request", ""),
        Status::NotFound => ("HTTP/1.1 404 Not Found", ""),
        Status::MethodNotAllowed => ("HTTP/1.1 405 Method Not Allowed", "Allow: GET, HEAD\r\n"),
    };
    let connection = if close { "Connection: close\r\n" } else { "" };
    let head = format!("{status_line}\r\nContent-Length: 0\r\n{allow}{connection}\r\n");
    stream.write_all(head.as_bytes()).await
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
}

impl RequestReader {
    pub(crate) fn new() -> Self {
        Self {
            buffer: [0; MAX_HEADER_BYTES],
            used: 0,
        }
    }

    pub(crate) async fn read_request(
        &mut self,
        stream: &mut TcpStream,
    ) -> io::Result<Option<Request>> {
        loop {
            if let Some((request, header_end)) = parse_request(&self.buffer[..self.used])? {
                self.buffer.copy_within(header_end..self.used, 0);
                self.used -= header_end;
                return Ok(Some(request));
            }
            if self.used == self.buffer.len() {
                return Err(invalid_request("HTTP headers exceed 8 KiB"));
            }

            let count = stream.read(&mut self.buffer[self.used..]).await?;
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
