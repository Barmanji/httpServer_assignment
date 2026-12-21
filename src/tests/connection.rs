use std::{
    fs,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Semaphore, watch},
    time::timeout,
};

use crate::{
    accept_connection, accept_limited, bind_listener, handle_connection, spawn_connection,
    tests::empty_root,
};

// TEST:(Integration): Shutdown closes idle persistent connections.
#[tokio::test]
async fn shutdown_stops_idle_keep_alive_connection() {
    let root = empty_root();
    let listener = bind_listener(0).await.expect("listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    let mut client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("client should connect");
    let (server, _) = accept_connection(&listener)
        .await
        .expect("server should accept client");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(handle_connection(
        server,
        root.root.clone(),
        Duration::from_secs(5),
        Duration::from_secs(5),
        None,
        Arc::new(crate::metrics::Metrics::new()),
        shutdown_rx,
    ));

    client
        .write_all(b"HEAD /missing HTTP/1.1\r\nHost: local\r\n\r\n")
        .await
        .expect("request should send");
    let mut response = Vec::new();
    let mut byte = [0; 1];
    while !response.ends_with(b"\r\n\r\n") {
        client
            .read_exact(&mut byte)
            .await
            .expect("first response should arrive");
        response.push(byte[0]);
    }
    shutdown_tx
        .send(true)
        .expect("shutdown receiver should exist");

    timeout(Duration::from_millis(100), task)
        .await
        .expect("idle connection should stop promptly")
        .expect("connection task should not panic")
        .expect("connection should drain cleanly");
}

// TEST:(Integration): Shutdown drains an active artifact response.
#[tokio::test]
async fn shutdown_waits_for_active_artifact_download() {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let path = std::env::temp_dir().join(format!("artifact-drain-{}-{stamp}", std::process::id()));
    fs::create_dir(&path).unwrap();
    let expected = vec![b'u'; 1_500];
    fs::write(path.join("update.bin"), &expected).unwrap();
    let root = Arc::new(crate::artifact::ArtifactRoot::open(&path).unwrap());
    let listener = bind_listener(0).await.expect("listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    let mut client = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("client should connect");
    let (server, _) = accept_connection(&listener)
        .await
        .expect("server should accept client");
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(crate::handle_connection(
        server,
        root,
        Duration::from_secs(5),
        Duration::from_secs(5),
        Some(1_000),
        Arc::new(crate::metrics::Metrics::new()),
        shutdown_rx,
    ));

    client
        .write_all(b"GET /update.bin HTTP/1.1\r\nHost: local\r\n\r\n")
        .await
        .expect("request should send");
    let mut reader = tokio::io::BufReader::new(client);
    let mut header = Vec::new();
    loop {
        let mut line = Vec::new();
        reader
            .read_until(b'\n', &mut line)
            .await
            .expect("response header should arrive");
        header.extend_from_slice(&line);
        if line == b"\r\n" {
            break;
        }
    }
    shutdown_tx
        .send(true)
        .expect("shutdown receiver should exist");
    let mut body = Vec::new();
    reader
        .read_to_end(&mut body)
        .await
        .expect("active body should drain");
    task.await
        .expect("connection task should finish")
        .expect("download should complete");
    fs::remove_dir_all(path).unwrap();

    assert!(header.starts_with(b"HTTP/1.1 200 OK\r\n"));
    assert_eq!(body, expected);
}

// TEST:(Integration): Listener closes before active tasks finish draining.
#[tokio::test]
async fn shutdown_closes_listener_before_draining_tasks() {
    let listener = bind_listener(0).await.expect("listener should bind");
    let address = listener.local_addr().expect("listener address");
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(async move {
        shutdown_rx.changed().await.expect("shutdown should arrive");
        ready_tx.send(()).expect("test should observe draining");
        release_rx.await.expect("task should be released");
    });

    let draining = tokio::spawn(crate::drain_connections(listener, shutdown_tx, tasks));
    ready_rx.await.expect("active task should see shutdown");
    assert!(TcpStream::connect(address).await.is_err());
    assert!(!draining.is_finished());
    release_tx.send(()).expect("active task should still run");
    draining.await.expect("drain task should finish");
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

// TEST:(Integration): Incomplete headers cannot delay another client.
#[tokio::test]
async fn slow_header_client_does_not_block_normal_request() {
    let root = empty_root();
    let listener = bind_listener(0).await.expect("listener should bind");
    let port = listener.local_addr().unwrap().port();
    let mut slow = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (slow_stream, _) = accept_connection(&listener).await.unwrap();
    let (_slow_shutdown_tx, slow_shutdown_rx) = watch::channel(false);
    let slow_task = tokio::spawn(handle_connection(
        slow_stream,
        Arc::clone(&root.root),
        Duration::from_secs(3),
        Duration::from_secs(3),
        None,
        Arc::new(crate::metrics::Metrics::new()),
        slow_shutdown_rx,
    ));
    slow.write_all(b"GET /missing HTTP/1.1\r\nHost:")
        .await
        .unwrap();

    let mut normal = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    let (normal_stream, _) = accept_connection(&listener).await.unwrap();
    let (_normal_shutdown_tx, normal_shutdown_rx) = watch::channel(false);
    let normal_task = tokio::spawn(handle_connection(
        normal_stream,
        Arc::clone(&root.root),
        Duration::from_secs(3),
        Duration::from_secs(3),
        None,
        Arc::new(crate::metrics::Metrics::new()),
        normal_shutdown_rx,
    ));
    normal
        .write_all(b"GET /missing HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(1), normal.read_to_end(&mut response))
        .await
        .expect("normal request should finish while slow headers remain open")
        .unwrap();
    assert_eq!(
        crate::tests::without_date(&response),
        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    assert!(!slow_task.is_finished());
    normal_task.await.unwrap().unwrap();
    drop(slow);
    let _ = slow_task.await.unwrap();
}
