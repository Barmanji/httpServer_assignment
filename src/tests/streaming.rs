use std::{
    fs,
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::io::{AsyncReadExt, duplex};
use tokio::net::TcpStream;

use crate::{
    accept_connection, bind_listener, http::write_all_with_progress, metrics::Metrics,
    streaming::stream_file,
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("artifact-stream-{}-{stamp}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

// TEST:(Integration): Streams exact file bytes over TCP.
#[tokio::test]
async fn streams_exact_file_body_without_changing_bytes() {
    let fixture = Fixture::new();
    let expected: Vec<u8> = (0..40_000).map(|index| (index % 251) as u8).collect();
    let path = fixture.0.join("payload.bin");
    fs::write(&path, &expected).unwrap();
    let file = std::fs::File::open(path).unwrap();
    let expected_length = expected.len() as u64;
    let metrics = std::sync::Arc::new(Metrics::new());
    let send_metrics = std::sync::Arc::clone(&metrics);

    let listener = bind_listener(0).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let mut client = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (mut server, _) = accept_connection(&listener).await.unwrap();
    let send = tokio::spawn(async move {
        let mut limiter = None;
        stream_file(
            file,
            &mut server,
            expected_length,
            Duration::from_secs(5),
            &mut limiter,
            &send_metrics,
        )
        .await
    });

    let mut received = Vec::new();
    client.read_to_end(&mut received).await.unwrap();
    send.await.unwrap().unwrap();
    assert_eq!(received, expected);
    assert!(
        metrics
            .render()
            .contains("artifact_server_artifact_bytes_sent_total 40000\n")
    );
}

// TEST:(unit): Stalled writers hit their progress deadline.
#[tokio::test]
async fn stalled_writer_returns_timed_out_error() {
    let (mut writer, _reader) = duplex(1);

    let error = write_all_with_progress(&mut writer, b"too much", Duration::from_millis(20))
        .await
        .expect_err("full duplex buffer should stall the write");

    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
}
