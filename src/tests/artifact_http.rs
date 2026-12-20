use std::{
    fs,
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::{accept_connection, artifact::ArtifactRoot, bind_listener, handle_connection};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("artifact-http-{}-{stamp}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

async fn request(root: Arc<ArtifactRoot>, method: &str) -> Vec<u8> {
    request_with_range(root, method, None).await
}

async fn request_with_range(root: Arc<ArtifactRoot>, method: &str, range: Option<&str>) -> Vec<u8> {
    let listener = bind_listener(0).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (server, _) = accept_connection(&listener).await.unwrap();
    let task = tokio::spawn(handle_connection(server, root));
    let range_header = range
        .map(|value| format!("Range: {value}\r\n"))
        .unwrap_or_default();
    client
        .write_all(format!("{method} /update.bin HTTP/1.1\r\nHost: local\r\n{range_header}Connection: close\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    task.await.unwrap().unwrap();
    response
}

// TEST:(Integration): GET returns requested inclusive byte interval.
#[tokio::test]
async fn get_returns_a_closed_byte_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=2-5")).await;

    assert_eq!(
        response,
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nContent-Range: bytes 2-5/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n2345"
    );
}

// TEST:(Integration): Unsatisfiable range reports artifact size.
#[tokio::test]
async fn get_returns_416_for_out_of_bounds_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=10-12")).await;

    assert_eq!(
        response,
        b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nContent-Range: bytes */10\r\nConnection: close\r\n\r\n"
    );
}

// TEST:(Integration): Open-ended range returns remaining artifact bytes.
#[tokio::test]
async fn get_returns_open_ended_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=5-")).await;

    assert_eq!(
        response,
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 5\r\nContent-Range: bytes 5-9/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n56789"
    );
}

// TEST:(Integration): Suffix range returns final artifact bytes.
#[tokio::test]
async fn get_returns_suffix_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=-3")).await;

    assert_eq!(
        response,
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\nContent-Range: bytes 7-9/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n789"
    );
}

// TEST:(Integration): Empty artifact rejects byte ranges cleanly.
#[tokio::test]
async fn empty_artifact_returns_unsatisfied_range() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=0-")).await;

    assert_eq!(
        response,
        b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nContent-Range: bytes */0\r\nConnection: close\r\n\r\n"
    );
}

// TEST:(Integration): End beyond EOF clamps to final byte.
#[tokio::test]
async fn get_clamps_closed_range_end_to_file_size() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=8-50")).await;

    assert_eq!(
        response,
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 8-9/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n89"
    );
}

// TEST:(Integration): Multiple byte ranges stream as multipart content.
#[tokio::test]
async fn get_returns_multipart_ranges() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=0-1,5-7")).await;
    let response_text = String::from_utf8(response.clone()).unwrap();
    let content_type = response_text
        .lines()
        .find(|line| line.starts_with("Content-Type: multipart/byteranges; boundary="))
        .expect("multipart Content-Type should provide a boundary");
    let boundary = content_type.split("boundary=").nth(1).unwrap();
    let body = format!(
        "--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Range: bytes 0-1/10\r\n\r\n01\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Range: bytes 5-7/10\r\n\r\n567\r\n--{boundary}--\r\n"
    );
    assert!(response_text.starts_with("HTTP/1.1 206 Partial Content\r\n"));
    assert!(response_text.contains(&format!("Content-Length: {}\r\n", body.len())));
    assert!(response.ends_with(body.as_bytes()));
}

// TEST:(Integration): Partially satisfiable sets preserve valid ranges.
#[tokio::test]
async fn get_ignores_unsatisfiable_member_when_another_matches() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"0123456789").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request_with_range(root, "GET", Some("bytes=20-30,2-4")).await;

    assert_eq!(
        response,
        b"HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\nContent-Range: bytes 2-4/10\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nRepr-Digest: sha-256=:hNiYd/DUBB77a/kaFvAkjy/Vc+avBcGflr7bn4gveII=:\r\nConnection: close\r\n\r\n234"
    );
}

// TEST:(Integration): GET returns file bytes and download headers.
#[tokio::test]
async fn get_returns_artifact_bytes_and_headers() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request(root, "GET").await;

    assert_eq!(
        response,
        b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nRepr-Digest: sha-256=:owlCsVrAle8q/8hsEmFbzHxPV1ytQ/ewNraP0tcwF7U=:\r\nConnection: close\r\n\r\nrobot update"
    );
}

// TEST:(Integration): Full representation digest accompanies download.
#[tokio::test]
async fn get_includes_standard_representation_digest() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request(root, "GET").await;
    let response_text = String::from_utf8(response).unwrap();

    assert!(
        response_text
            .contains("Repr-Digest: sha-256=:owlCsVrAle8q/8hsEmFbzHxPV1ytQ/ewNraP0tcwF7U=:\r\n")
    );
}

// TEST:(Integration): HEAD returns GET metadata without an artifact body.
#[tokio::test]
async fn head_returns_headers_without_body() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("update.bin"), b"robot update").unwrap();
    let root = Arc::new(ArtifactRoot::open(&fixture.0).unwrap());

    let response = request(root, "HEAD").await;

    assert_eq!(
        response,
        b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nRepr-Digest: sha-256=:owlCsVrAle8q/8hsEmFbzHxPV1ytQ/ewNraP0tcwF7U=:\r\nConnection: close\r\n\r\n"
    );
}
