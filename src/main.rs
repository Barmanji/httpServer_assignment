use std::{fs, io, net::SocketAddr, path::PathBuf};

use clap::Parser;
use tokio::net::{TcpListener, TcpStream};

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    validate_root(&cli.root)?;

    let listener = bind_listener(cli.port).await?;
    println!("Listening on {}", listener.local_addr()?);

    loop {
        let (_stream, peer) = accept_connection(&listener).await?;
        println!("Accepted TCP connection from {peer}");
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{Cli, accept_connection, bind_listener, validate_root};
    use clap::Parser;
    use tokio::net::TcpStream;

    #[test]
    fn parses_root_and_port_from_command_line() {
        let cli =
            Cli::try_parse_from(["artifact-server", "--root", "./artifacts", "--port", "8080"])
                .expect("valid CLI arguments should parse");

        assert_eq!(cli.root, PathBuf::from("./artifacts"));
        assert_eq!(cli.port, 8080);
    }

    #[test]
    fn rejects_a_missing_artifact_directory() {
        let missing = std::env::temp_dir().join(format!(
            "artifact-server-missing-root-{}",
            std::process::id()
        ));

        let error = validate_root(&missing).expect_err("missing root should be rejected");

        assert!(error.to_string().contains("artifact root"));
    }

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
}
