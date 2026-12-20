use tokio::net::TcpStream;

use crate::{accept_connection, bind_listener, spawn_connection, tests::empty_root};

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
    let root = empty_root();

    let first_client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("first client should connect");
    let (first_stream, _) = accept_connection(&listener)
        .await
        .expect("server should accept first client");
    let first_task = spawn_connection(first_stream, root.root.clone());

    let second_client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("second client should connect");
    let (second_stream, _) = accept_connection(&listener)
        .await
        .expect("server should accept second client");
    let second_task = spawn_connection(second_stream, root.root.clone());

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
