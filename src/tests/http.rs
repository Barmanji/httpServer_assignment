use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use tokio::{net::TcpStream, sync::Semaphore};

use crate::http::{RequestReader, parse_request};
use crate::{
    accept_connection, bind_listener, handle_connection, metrics::Metrics, spawn_connection,
    tests::empty_root,
};

async fn connected_server_task() -> (TcpStream, tokio::task::JoinHandle<()>) {
    let root = empty_root();
    let listener = bind_listener(0).await.expect("listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    let client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("client should connect");
    let (server_stream, _) = accept_connection(&listener)
        .await
        .expect("server should accept client");
    let permit = std::sync::Arc::new(Semaphore::new(1))
        .acquire_owned()
        .await
        .expect("connection slot should be available");
    (
        client,
        spawn_connection(
            server_stream,
            root.root.clone(),
            permit,
            Duration::from_secs(5),
            Duration::from_secs(5),
            None,
            std::sync::Arc::new(Metrics::new()),
        ),
    )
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
        let mut reader = RequestReader::new(Duration::from_secs(5));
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

// TEST:(Integration): Absolute header deadline stops slow clients.
#[tokio::test]
async fn request_header_deadline_expires_despite_partial_input() {
    let listener = bind_listener(0).await.expect("listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    let mut client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("client should connect");
    let (mut server, _) = accept_connection(&listener)
        .await
        .expect("server should accept client");
    client
        .write_all(b"GET / HTTP/1.1\r\nHost:")
        .await
        .expect("partial request should be sent");

    let mut reader = RequestReader::new(Duration::from_millis(30));
    let error = reader
        .read_request(&mut server)
        .await
        .expect_err("incomplete headers should expire");

    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
}

// TEST:(Integration): Expired header deadline returns 408.
#[tokio::test]
async fn server_returns_request_timeout_for_slow_headers() {
    let root = empty_root();
    let listener = bind_listener(0).await.expect("listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    let mut client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("client should connect");
    let (server, _) = accept_connection(&listener)
        .await
        .expect("server should accept client");
    let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(handle_connection(
        server,
        root.root.clone(),
        Duration::from_millis(20),
        Duration::from_secs(1),
        None,
        std::sync::Arc::new(Metrics::new()),
        shutdown_rx,
    ));
    client
        .write_all(b"GET / HTTP/1.1\r\nHost:")
        .await
        .expect("partial request should be sent");

    let mut response = Vec::new();
    client
        .read_to_end(&mut response)
        .await
        .expect("timeout response should be received");
    task.await
        .expect("server task should finish")
        .expect("timeout should be handled with an HTTP response");

    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 408 Request Timeout\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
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

// TEST:(Integration): Responds to successive requests on one connection.
#[tokio::test]
async fn serves_two_requests_on_a_persistent_connection() {
    use std::time::Duration;

    use tokio::time::timeout;

    let (mut client, task) = connected_server_task().await;
    client
        .write_all(b"GET /first HTTP/1.1\r\nHost: local\r\n\r\n")
        .await
        .expect("first request should be sent");

    let expected = b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
    let mut first = Vec::new();
    let mut byte = [0; 1];
    while !first.ends_with(b"\r\n\r\n") {
        timeout(Duration::from_secs(1), client.read_exact(&mut byte))
            .await
            .expect("first response should arrive")
            .expect("first response should be complete");
        first.push(byte[0]);
    }
    assert_eq!(crate::tests::without_date(&first), expected);

    client
        .write_all(b"HEAD /second HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
        .await
        .expect("second request should be sent");
    let mut second = Vec::new();
    timeout(Duration::from_secs(1), client.read_to_end(&mut second))
        .await
        .expect("server should close after second response")
        .expect("second response should be read");
    assert_eq!(
        crate::tests::without_date(&second),
        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    task.await.expect("server task should finish");
}

// TEST:(Integration): Returns framed 400 and closes malformed requests.
#[tokio::test]
async fn malformed_request_gets_bad_request_response() {
    let (mut client, task) = connected_server_task().await;
    client
        .write_all(b"GET / HTTP/1.1\r\n\r\n")
        .await
        .expect("request should be sent");

    let mut response = Vec::new();
    client
        .read_to_end(&mut response)
        .await
        .expect("response should be read");
    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    task.await.expect("server task should finish");
}

// TEST:(Integration): Returns 405 with allowed methods for POST.
#[tokio::test]
async fn unsupported_method_gets_method_not_allowed() {
    let (mut client, task) = connected_server_task().await;
    client
        .write_all(
            b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        )
        .await
        .expect("request should be sent");

    let mut response = Vec::new();
    client
        .read_to_end(&mut response)
        .await
        .expect("response should be read");
    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nAllow: GET, HEAD\r\nConnection: close\r\n\r\n"
    );
    task.await.expect("server task should finish");
}
