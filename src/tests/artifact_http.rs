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
    let listener = bind_listener(0).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (server, _) = accept_connection(&listener).await.unwrap();
    let task = tokio::spawn(handle_connection(server, root));
    client
        .write_all(
            format!("{method} /update.bin HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).await.unwrap();
    task.await.unwrap().unwrap();
    response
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
        b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\nrobot update"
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
        b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nContent-Type: application/octet-stream\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n"
    );
}
