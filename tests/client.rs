#[path = "../src/client.rs"]
mod client;

use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

struct Fixture(PathBuf);
static NEXT_FIXTURE_ID: AtomicUsize = AtomicUsize::new(0);

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "artifact-client-test-{}-{stamp}-{}",
            std::process::id(),
            NEXT_FIXTURE_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

fn validators(body: &[u8]) -> (String, String) {
    let digest: [u8; 32] = Sha256::digest(body).into();
    let etag = format!(
        "\"sha256-{}\"",
        digest
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    );
    let repr_digest = format!("sha-256=:{}:", STANDARD.encode(digest));
    (etag, repr_digest)
}

async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
    let mut request = Vec::new();
    let mut byte = [0; 1];
    while !request.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).await.unwrap();
        request.push(byte[0]);
    }
    String::from_utf8(request).unwrap()
}

fn header_value<'a>(request: &'a str, name: &str) -> Option<&'a str> {
    request.lines().find_map(|line| {
        let (header, value) = line.split_once(':')?;
        header.eq_ignore_ascii_case(name).then_some(value.trim())
    })
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

async fn serve_response(response: impl Into<Vec<u8>>) -> (u16, tokio::task::JoinHandle<Vec<u8>>) {
    let response = response.into();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut byte = [0; 1];
        while !request.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).await.unwrap();
            request.push(byte[0]);
        }
        stream.write_all(&response).await.unwrap();
        request
    });
    (port, task)
}

// TEST:(Integration): Publishes exact bytes from a length-framed response.
#[tokio::test]
async fn downloads_content_length_body_to_output() {
    let fixture = Fixture::new();
    let (etag, digest) = validators(b"hello world");
    let (port, server) = serve_response(format!("HTTP/1.1 200 OK\r\nContent-Length: 11\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\nConnection: close\r\n\r\nhello world").into_bytes()).await;
    let output = fixture.0.join("update.bin");
    let url = format!("http://127.0.0.1:{port}/nested/update.bin?channel=stable");

    client::download_resumable(&url, &output)
        .await
        .expect("download should succeed");

    let request = server.await.expect("mock server should finish");
    let request = String::from_utf8(request).expect("request should be ASCII");
    assert!(request.starts_with("GET /nested/update.bin?channel=stable HTTP/1.1\r\n"));
    assert!(
        header_value(&request, "Host")
            .unwrap()
            .starts_with("127.0.0.1:")
    );
    assert_eq!(fs::read(&output).unwrap(), b"hello world");
    assert!(!output.with_extension("bin.part").exists());
}

// TEST:(Integration): Retries an interrupted download using Range and If-Range.
#[tokio::test]
async fn resumes_interrupted_download_with_version_validator() {
    let fixture = Fixture::new();
    let output = fixture.0.join("update.bin");
    let body = b"hello world";
    let (etag, digest) = validators(body);
    let sidecar = PathBuf::from(format!("{}.part.meta", output.display()));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let first_request = read_request(&mut first).await;
        assert!(header_value(&first_request, "Range").is_none());
        first.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: 11\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n\r\nhello").as_bytes()).await.unwrap();
        drop(first);

        let (mut second, _) = listener.accept().await.unwrap();
        let resumed = read_request(&mut second).await;
        assert!(fs::read_to_string(&sidecar).unwrap().contains(&etag));
        assert_eq!(header_value(&resumed, "Range"), Some("bytes=5-"));
        assert_eq!(header_value(&resumed, "If-Range"), Some(etag.as_str()));
        second.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: 6\r\nContent-Range: bytes 5-10/11\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n\r\n world").as_bytes()).await.unwrap();
    });

    client::download_resumable(&format!("http://127.0.0.1:{port}/update.bin"), &output)
        .await
        .expect("resume should complete");
    server.await.unwrap();
    assert_eq!(fs::read(&output).unwrap(), body);
    assert!(!output.with_extension("bin.part").exists());
}

// TEST:(Integration): Rejects a mismatched Content-Range before appending.
#[tokio::test]
async fn rejects_incorrect_resume_offset_without_appending() {
    let fixture = Fixture::new();
    let output = fixture.0.join("update.bin");
    let (etag, digest) = validators(b"hello world");
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        read_request(&mut first).await;
        first.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: 11\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n\r\nhello").as_bytes()).await.unwrap();
        drop(first);

        let (mut second, _) = listener.accept().await.unwrap();
        let request = read_request(&mut second).await;
        assert_eq!(header_value(&request, "Range"), Some("bytes=5-"));
        second.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: 7\r\nContent-Range: bytes 4-10/11\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n\r\no world").as_bytes()).await.unwrap();
    });

    let error = client::download_resumable(&format!("http://127.0.0.1:{port}/update.bin"), &output)
        .await
        .expect_err("incorrect range start must fail");
    server.await.unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(
        fs::read(format!("{}.part", output.display())).unwrap(),
        b"hello"
    );
    assert!(!output.exists());
}

// TEST:(Integration): Replaced artifacts restart instead of mixing versions.
#[tokio::test]
async fn restarts_when_if_range_returns_a_new_version() {
    let fixture = Fixture::new();
    let output = fixture.0.join("update.bin");
    let (old_etag, old_digest) = validators(b"old artifact");
    let new_body = b"new image";
    let (new_etag, new_digest) = validators(new_body);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        read_request(&mut first).await;
        first.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: 12\r\nETag: {old_etag}\r\nRepr-Digest: {old_digest}\r\n\r\nold ").as_bytes()).await.unwrap();
        drop(first);

        let (mut second, _) = listener.accept().await.unwrap();
        let resumed = read_request(&mut second).await;
        assert_eq!(header_value(&resumed, "Range"), Some("bytes=4-"));
        assert_eq!(header_value(&resumed, "If-Range"), Some(old_etag.as_str()));
        second.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: 9\r\nETag: {new_etag}\r\nRepr-Digest: {new_digest}\r\n\r\nnew image").as_bytes()).await.unwrap();
    });

    client::download_resumable(&format!("http://127.0.0.1:{port}/update.bin"), &output)
        .await
        .expect("new version should replace the partial file");
    server.await.unwrap();
    assert_eq!(fs::read(&output).unwrap(), new_body);
}

// TEST:(Integration): Invalid SHA-256 prevents publishing the artifact.
#[tokio::test]
async fn rejects_wrong_digest_without_publishing() {
    let fixture = Fixture::new();
    let output = fixture.0.join("update.bin");
    let (etag, digest) = validators(b"good");
    let (port, server) = serve_response(format!("HTTP/1.1 200 OK\r\nContent-Length: 3\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n\r\nbad").into_bytes()).await;

    let error = client::download_resumable(&format!("http://127.0.0.1:{port}/update.bin"), &output)
        .await
        .expect_err("wrong digest should fail");
    server.await.unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(!output.exists());
}

// TEST:(Integration): Different source URLs cannot reuse saved partial bytes.
#[tokio::test]
async fn ignores_partial_file_from_another_source_url() {
    let fixture = Fixture::new();
    let output = fixture.0.join("update.bin");
    let old_body = b"old artifact";
    let (old_etag, old_digest) = validators(old_body);
    let new_body = b"new artifact";
    let (new_etag, new_digest) = validators(new_body);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let old_url = format!("http://127.0.0.1:{port}/old.bin");
    let new_url = format!("http://127.0.0.1:{port}/new.bin");
    fs::write(format!("{}.part", output.display()), b"old ").unwrap();
    fs::write(
        format!("{}.part.meta", output.display()),
        format!("v2\n{old_url}\n{old_etag}\n12\n{old_digest}\n"),
    )
    .unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let request = read_request(&mut stream).await;
        assert!(request.starts_with("GET /new.bin HTTP/1.1\r\n"));
        stream
            .write_all(
                format!("HTTP/1.1 200 OK\r\nContent-Length: 12\r\nETag: {new_etag}\r\nRepr-Digest: {new_digest}\r\n\r\nnew artifact").as_bytes(),
            )
            .await
            .unwrap();
        assert!(header_value(&request, "Range").is_none());
    });

    client::download_resumable(&new_url, &output)
        .await
        .expect("different source must start fresh");
    server.await.unwrap();
    assert_eq!(fs::read(&output).unwrap(), new_body);
}

// TEST:(Integration): Encoded artifact bodies cannot alter ranged bytes.
#[tokio::test]
async fn rejects_encoded_artifact_response() {
    let fixture = Fixture::new();
    let output = fixture.0.join("update.bin");
    let (etag, digest) = validators(b"hello");
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Encoding: gzip\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n\r\nhello"
    );
    let (port, server) = serve_response(response.into_bytes()).await;

    let error = client::download_resumable(&format!("http://127.0.0.1:{port}/update.bin"), &output)
        .await
        .expect_err("encoded response must be rejected");
    server.await.unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(!output.exists());
}

// TEST:(Integration): Rejects malformed HTTP response without publishing.
#[tokio::test]
async fn rejects_malformed_response_headers() {
    let fixture = Fixture::new();
    let output = fixture.0.join("update.bin");
    let (etag, digest) = validators(b"hello");
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: invalid\r\nETag: {etag}\r\nRepr-Digest: {digest}\r\n\r\nhello"
    );
    let (port, server) = serve_response(response.into_bytes()).await;

    let error = client::download_resumable(&format!("http://127.0.0.1:{port}/update.bin"), &output)
        .await
        .expect_err("malformed HTTP response must be rejected");
    server.await.expect("mock server should finish");
    assert!(matches!(
        error.kind(),
        std::io::ErrorKind::InvalidData | std::io::ErrorKind::ConnectionAborted
    ));
    assert!(!output.exists());
}
