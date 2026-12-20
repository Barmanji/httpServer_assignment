use std::{fs, io, net::SocketAddr, path::PathBuf};

use clap::Parser;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

#[derive(Debug, Parser)]
#[command(version, about = "Serve immutable software artifacts over HTTP")]
struct Cli {
    /// Directory containing artifacts that may be downloaded.
    #[arg(long)]
    root: PathBuf,

    /// TCP port on which the server will listen.
    #[arg(long, default_value_t = 8080)]
    port: u16,
}

fn validate_root(root: &std::path::Path) -> Result<(), String> {
    let metadata = fs::metadata(root)
        .map_err(|error| format!("cannot access artifact root {}: {error}", root.display()))?;

    if !metadata.is_dir() {
        return Err(format!(
            "artifact root {} is not a directory",
            root.display()
        ));
    }

    Ok(())
}

async fn bind_listener(port: u16) -> io::Result<TcpListener> {
    TcpListener::bind(("0.0.0.0", port)).await
}

async fn accept_connection(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    listener.accept().await
}

const MAX_HEADER_BYTES: usize = 8 * 1024;
const MAX_HEADERS: usize = 64;

#[derive(Debug)]
struct Request {
    method: String,
    target: String,
    headers: Vec<(String, Vec<u8>)>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&[u8]> {
        self.headers
            .iter()
            .find(|(header_name, _)| header_name.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_slice())
    }
}

fn invalid_request(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn parse_request(bytes: &[u8]) -> io::Result<Option<(Request, usize)>> {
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

struct RequestReader {
    buffer: [u8; MAX_HEADER_BYTES],
    used: usize,
}

impl RequestReader {
    fn new() -> Self {
        Self {
            buffer: [0; MAX_HEADER_BYTES],
            used: 0,
        }
    }

    async fn read_request(&mut self, stream: &mut TcpStream) -> io::Result<Option<Request>> {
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

fn spawn_connection(stream: TcpStream) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(error) = handle_connection(stream).await {
            eprintln!("Connection error: {error}");
        }
    })
}

async fn handle_connection(mut stream: TcpStream) -> io::Result<()> {
    let mut reader = RequestReader::new();
    if let Some(request) = reader.read_request(&mut stream).await? {
        let host = request
            .header("Host")
            .and_then(|value| std::str::from_utf8(value).ok())
            .unwrap_or("<invalid>");
        println!("Parsed {} {} for {host}", request.method, request.target);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    validate_root(&cli.root)?;

    let listener = bind_listener(cli.port).await?;
    println!("Listening on {}", listener.local_addr()?);

    loop {
        let (stream, peer) = accept_connection(&listener).await?;
        println!("Accepted TCP connection from {peer}");
        spawn_connection(stream);
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{
        Cli, RequestReader, accept_connection, bind_listener, parse_request, spawn_connection,
        validate_root,
    };
    use clap::Parser;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;

    // TEST:(unit): Parses explicit CLI root and port.
    #[test]
    fn parses_root_and_port_from_command_line() {
        let cli =
            Cli::try_parse_from(["artifact-server", "--root", "./artifacts", "--port", "8080"])
                .expect("valid CLI arguments should parse");

        assert_eq!(cli.root, PathBuf::from("./artifacts"));
        assert_eq!(cli.port, 8080);
    }

    // TEST:(unit): Rejects a missing artifact directory.
    #[test]
    fn rejects_a_missing_artifact_directory() {
        let missing = std::env::temp_dir().join(format!(
            "artifact-server-missing-root-{}",
            std::process::id()
        ));

        let error = validate_root(&missing).expect_err("missing root should be rejected");

        assert!(error.to_string().contains("artifact root"));
    }

    // TEST:(Integration): Accepts a real local TCP connection.
    #[tokio::test]
    async fn listener_accepts_a_local_tcp_connection() {
        let listener = bind_listener(0).await.expect("listener should bind");
        let port = listener
            .local_addr()
            .expect("bound listener should have a local address")
            .port();
        let client = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("client should connect");

        let (_server_stream, peer) = accept_connection(&listener)
            .await
            .expect("server should accept the connection");

        assert_eq!(peer.ip().to_string(), "127.0.0.1");
        drop(client);
    }

    // TEST:(Integration): Keeps concurrent client tasks independent.
    #[tokio::test]
    async fn connection_tasks_finish_independently() {
        use std::time::Duration;

        use tokio::time::timeout;

        let listener = bind_listener(0).await.expect("listener should bind");
        let port = listener
            .local_addr()
            .expect("bound listener should have a local address")
            .port();

        let first_client = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("first client should connect");
        let (first_stream, _) = accept_connection(&listener)
            .await
            .expect("server should accept first client");
        let first_task = spawn_connection(first_stream);

        let second_client = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("second client should connect");
        let (second_stream, _) = accept_connection(&listener)
            .await
            .expect("server should accept second client");
        let second_task = spawn_connection(second_stream);

        drop(second_client);
        timeout(Duration::from_secs(1), second_task)
            .await
            .expect("second task should finish without waiting for first client")
            .expect("second task should not panic");
        assert!(!first_task.is_finished());

        drop(first_client);
        timeout(Duration::from_secs(1), first_task)
            .await
            .expect("first task should finish after its client disconnects")
            .expect("first task should not panic");
    }

    // TEST:(Integration): Parses headers split across TCP writes.
    #[tokio::test]
    async fn reads_a_fragmented_http_request() {
        let listener = bind_listener(0).await.expect("listener should bind");
        let port = listener.local_addr().expect("listener address").port();
        let mut client = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("client should connect");
        let (mut server_stream, _) = accept_connection(&listener)
            .await
            .expect("server should accept client");

        client
            .write_all(b"GET /update.bin HTTP/1.1\r\nHost: local")
            .await
            .expect("first fragment should be sent");
        let read_task = tokio::spawn(async move {
            let mut reader = RequestReader::new();
            reader.read_request(&mut server_stream).await
        });
        tokio::task::yield_now().await;
        assert!(!read_task.is_finished());

        client
            .write_all(b"host\r\nRange: bytes=0-99\r\n\r\n")
            .await
            .expect("second fragment should be sent");
        let request = read_task
            .await
            .expect("reader task should finish")
            .expect("request should parse")
            .expect("request should exist");
        assert_eq!(request.method, "GET");
        assert_eq!(request.target, "/update.bin");
        assert_eq!(request.header("range"), Some(&b"bytes=0-99"[..]));
    }

    // TEST:(unit): Rejects ambiguous and unsupported request framing.
    #[test]
    fn rejects_invalid_request_headers() {
        let cases: [&[u8]; 4] = [
            b"GET / HTTP/1.1\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
        ];

        for bytes in cases {
            assert!(parse_request(bytes).is_err(), "accepted {bytes:?}");
        }
    }

    // TEST:(unit): Accepts valid zero length and empty Host fields.
    #[test]
    fn accepts_valid_zero_length_and_empty_host() {
        let cases: [&[u8]; 2] = [
            b"GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 000\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost:\r\n\r\n",
        ];

        for bytes in cases {
            assert!(parse_request(bytes).is_ok(), "rejected {bytes:?}");
        }
    }

    // TEST:(unit): Rejects requests exceeding the fixed header limit.
    #[test]
    fn rejects_too_many_headers() {
        let mut request = b"GET / HTTP/1.1\r\nHost: a\r\n".to_vec();
        for _ in 0..65 {
            request.extend_from_slice(b"X-Repeat: value\r\n");
        }
        request.extend_from_slice(b"\r\n");

        assert!(parse_request(&request).is_err());
    }
}
