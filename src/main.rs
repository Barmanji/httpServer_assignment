use std::{fs, io, net::SocketAddr, path::PathBuf};

use clap::Parser;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

#[derive(Debug, Parser)]
#[command(version, about = "Serve immutable software artifacts over HTTP")]
struct Cli {
    /// Directory containing artifacts that may be downloaded.
    #[arg(long)]
    root: PathBuf,

    /// TCP port on which the server will listen.
    #[arg(long, default_value_t = 8080)]
    port: u16,
}

fn validate_root(root: &std::path::Path) -> Result<(), String> {
    let metadata = fs::metadata(root)
        .map_err(|error| format!("cannot access artifact root {}: {error}", root.display()))?;

    if !metadata.is_dir() {
        return Err(format!(
            "artifact root {} is not a directory",
            root.display()
        ));
    }

    Ok(())
}

async fn bind_listener(port: u16) -> io::Result<TcpListener> {
    TcpListener::bind(("0.0.0.0", port)).await
}

async fn accept_connection(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    listener.accept().await
}

fn spawn_connection(stream: TcpStream) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(error) = handle_connection(stream).await {
            eprintln!("Connection error: {error}");
        }
    })
}

async fn handle_connection(mut stream: TcpStream) -> io::Result<()> {
    let mut buffer = [0; 1024];
    loop {
        if stream.read(&mut buffer).await? == 0 {
            return Ok(());
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    validate_root(&cli.root)?;

    let listener = bind_listener(cli.port).await?;
    println!("Listening on {}", listener.local_addr()?);

    loop {
        let (stream, peer) = accept_connection(&listener).await?;
        println!("Accepted TCP connection from {peer}");
        spawn_connection(stream);
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{Cli, accept_connection, bind_listener, spawn_connection, validate_root};
    use clap::Parser;
    use tokio::net::TcpStream;

    // TEST:(unit): Parse Root from CLI
    // TEST:(unit): Parses explicit CLI root and port.
    #[test]
    fn parses_root_and_port_from_command_line() {
        let cli =
            Cli::try_parse_from(["artifact-server", "--root", "./artifacts", "--port", "8080"])
                .expect("valid CLI arguments should parse");

        assert_eq!(cli.root, PathBuf::from("./artifacts"));
        assert_eq!(cli.port, 8080);
    }

    // TEST:(unit): Reject missing artifact
    // TEST:(unit): Rejects a missing artifact directory.
    #[test]
    fn rejects_a_missing_artifact_directory() {
        let missing = std::env::temp_dir().join(format!(
            "artifact-server-missing-root-{}",
            std::process::id()
        ));

        let error = validate_root(&missing).expect_err("missing root should be rejected");

        assert!(error.to_string().contains("artifact root"));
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

        let first_client = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("first client should connect");
        let (first_stream, _) = accept_connection(&listener)
            .await
            .expect("server should accept first client");
        let first_task = spawn_connection(first_stream);

        let second_client = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("second client should connect");
        let (second_stream, _) = accept_connection(&listener)
            .await
            .expect("server should accept second client");
        let second_task = spawn_connection(second_stream);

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
}
