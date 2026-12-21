use std::sync::Arc;

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

use crate::{
    accept_connection, bind_listener, handle_connection, metrics::Metrics, tests::empty_root,
};

// TEST:(unit): Connection and response counters render consistently.
#[test]
fn metrics_track_connections_statuses_and_artifact_bytes() {
    let metrics = Arc::new(Metrics::new());
    let connection = metrics.connection_started();
    metrics.record_response(206);
    metrics.add_artifact_bytes(17);

    let report = metrics.render();
    assert!(report.contains("artifact_server_active_connections 1\n"));
    assert!(report.contains("artifact_server_artifact_bytes_sent_total 17\n"));
    assert!(report.contains("artifact_server_http_requests_total{status=\"206\"} 1\n"));

    drop(connection);
    assert!(
        metrics
            .render()
            .contains("artifact_server_active_connections 0\n")
    );
}

// TEST:(Integration): Metrics endpoint reports its active request.
#[tokio::test]
async fn metrics_endpoint_returns_prometheus_text() {
    let root = empty_root();
    let metrics = Arc::new(Metrics::new());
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
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(1),
        None,
        Arc::clone(&metrics),
        shutdown_rx,
    ));
    client
        .write_all(
            b"GET /metrics?test=1&empty= HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
        )
        .await
        .expect("metrics request should be sent");
    let mut response = Vec::new();
    client
        .read_to_end(&mut response)
        .await
        .expect("metrics response should be read");
    task.await
        .expect("server task should finish")
        .expect("metrics request should succeed");

    let response = String::from_utf8(response).expect("metrics response should be text");
    assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(response.contains("Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"));
    assert!(response.contains("artifact_server_active_connections 1\n"));
    assert!(response.contains("artifact_server_http_requests_total{status=\"200\"} 1\n"));
}
