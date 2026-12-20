use std::{fs, io, net::SocketAddr, path::PathBuf};

use clap::Parser;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

mod http;
#[cfg(test)]
mod tests;

use http::{RequestReader, Status, write_empty_response};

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
    let mut reader = RequestReader::new();
    loop {
        match reader.read_request(&mut stream).await {
            Ok(Some(request)) => {
                let host = request
                    .header("Host")
                    .and_then(|value| std::str::from_utf8(value).ok())
                    .unwrap_or("");
                println!(
                    "Request {:?} {:?} for {host:?}",
                    request.method, request.target
                );
                let close = request.connection_close();
                let status = match request.method.as_str() {
                    "GET" | "HEAD" => Status::NotFound,
                    _ => Status::MethodNotAllowed,
                };
                write_empty_response(&mut stream, status, close).await?;
                if close {
                    return Ok(());
                }
            }
            Ok(None) => return Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
                ) =>
            {
                write_empty_response(&mut stream, Status::BadRequest, true).await?;
                return Ok(());
            }
            Err(error) => return Err(error),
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
