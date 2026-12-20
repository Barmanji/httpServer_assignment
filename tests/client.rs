#[path = "../src/client.rs"]
mod client;

use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "artifact-client-test-{}-{stamp}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

async fn serve_response(response: &'static [u8]) -> (u16, tokio::task::JoinHandle<Vec<u8>>) {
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
        stream.write_all(response).await.unwrap();
        request
    });
    (port, task)
}

// TEST:(Integration): Streams a length-framed response into a part file.
#[tokio::test]
async fn downloads_content_length_body_to_part_file() {
    let fixture = Fixture::new();
    let (port, server) = serve_response(
        b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\nhello world",
    )
    .await;
    let output = fixture.0.join("update.bin");
    let url = format!("http://127.0.0.1:{port}/nested/update.bin?channel=stable");

    client::download_once(&url, &output)
        .await
        .expect("download should succeed");

    let request = server.await.expect("mock server should finish");
    let request = String::from_utf8(request).expect("request should be ASCII");
    assert!(request.starts_with("GET /nested/update.bin?channel=stable HTTP/1.1\r\n"));
    assert!(request.contains("Host: 127.0.0.1:"));
    assert_eq!(
        fs::read(format!("{}.part", output.display())).unwrap(),
        b"hello world"
    );
}

// TEST:(Integration): Retains partial bytes when the response truncates.
#[tokio::test]
async fn keeps_incomplete_part_file_after_early_disconnect() {
    let fixture = Fixture::new();
    let (port, server) =
        serve_response(b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\nConnection: close\r\n\r\nshort")
            .await;
    let output = fixture.0.join("update.bin");

    let error = client::download_once(&format!("http://127.0.0.1:{port}/update.bin"), &output)
        .await
        .expect_err("truncated body should fail");

    server.await.expect("mock server should finish");
    assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    assert_eq!(
        fs::read(format!("{}.part", output.display())).unwrap(),
        b"short"
    );
}
