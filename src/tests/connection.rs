use std::{sync::Arc, time::Duration};

use tokio::{net::TcpStream, sync::Semaphore, time::timeout};

use crate::{
    accept_connection, accept_limited, bind_listener, spawn_connection, tests::empty_root,
};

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

// TEST:(Integration): Connection cap pauses accepting excess clients.
#[tokio::test]
async fn accept_waits_until_connection_slot_is_released() {
    let listener = bind_listener(0).await.expect("listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    let slots = Arc::new(Semaphore::new(1));
    let _first_client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("first client should connect");
    let (_first_stream, _peer, first_slot) = accept_limited(&listener, Arc::clone(&slots))
        .await
        .expect("first connection should acquire the only slot");

    let _second_client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("second client should connect");
    let second_accept = accept_limited(&listener, slots);
    tokio::pin!(second_accept);
    assert!(
        timeout(Duration::from_millis(30), &mut second_accept)
            .await
            .is_err()
    );

    drop(first_slot);
    let (_second_stream, _second_peer, _second_slot) =
        timeout(Duration::from_secs(1), second_accept)
            .await
            .expect("second connection should be accepted after release")
            .expect("second connection should be accepted successfully");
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
    let first_task = spawn_connection(
        first_stream,
        root.root.clone(),
        Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap(),
        Duration::from_secs(5),
        Duration::from_secs(5),
        None,
        Arc::new(crate::metrics::Metrics::new()),
    );

    let second_client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("second client should connect");
    let (second_stream, _) = accept_connection(&listener)
        .await
        .expect("server should accept second client");
    let second_task = spawn_connection(
        second_stream,
        root.root.clone(),
        Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap(),
        Duration::from_secs(5),
        Duration::from_secs(5),
        None,
        Arc::new(crate::metrics::Metrics::new()),
    );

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
