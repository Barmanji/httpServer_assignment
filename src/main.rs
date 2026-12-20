use std::{io, net::SocketAddr, path::PathBuf, sync::Arc};

use clap::Parser;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

mod artifact;
mod checksum;
mod http;
mod range;
mod streaming;
#[cfg(test)]
mod tests;

use artifact::ArtifactRoot;
use checksum::{repr_digest, strong_etag};
use http::{
    RequestReader, Status, multipart_content_length, new_multipart_boundary, write_empty_response,
    write_file_headers, write_multipart_headers, write_not_modified, write_range_headers,
    write_unsatisfiable_range,
};
use range::{ByteRange, parse_ranges, resolve_range};
use streaming::{stream_file, stream_file_range, stream_multipart_ranges};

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
    ArtifactRoot::open(root)
        .map(|_| ())
        .map_err(|error| format!("cannot access artifact root {}: {error}", root.display()))
}

async fn bind_listener(port: u16) -> io::Result<TcpListener> {
    TcpListener::bind(("0.0.0.0", port)).await
}

async fn accept_connection(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    listener.accept().await
}

fn spawn_connection(stream: TcpStream, root: Arc<ArtifactRoot>) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(error) = handle_connection(stream, root).await {
            eprintln!("Connection error: {error}");
        }
    })
}

async fn handle_connection(mut stream: TcpStream, root: Arc<ArtifactRoot>) -> io::Result<()> {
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
                match request.method.as_str() {
                    "GET" | "HEAD" => match root.open_artifact(&request.target) {
                        Ok(file) => {
                            let length = file.metadata()?.len();
                            let digest_bytes = root.sha256(&file).await?;
                            let digest = repr_digest(&digest_bytes);
                            let etag = strong_etag(&digest_bytes);
                            if request
                                .header("If-None-Match")
                                .is_some_and(|value| if_none_match_matches(value, etag.as_bytes()))
                            {
                                write_not_modified(&mut stream, &etag, close).await?;
                                if close {
                                    return Ok(());
                                }
                                continue;
                            }
                            let byte_range = if request.method == "GET" {
                                request.header("Range").and_then(|range| {
                                    let validator_matches = request
                                        .header("If-Range")
                                        .is_none_or(|if_range| if_range == etag.as_bytes());
                                    validator_matches.then(|| parse_ranges(range)).flatten()
                                })
                            } else {
                                None
                            };
                            if let Some(byte_ranges) = byte_range {
                                let resolved: Vec<_> = byte_ranges
                                    .into_iter()
                                    .filter_map(|range| resolve_range(range, length))
                                    .collect();
                                match resolved.as_slice() {
                                    [] => {
                                        write_unsatisfiable_range(&mut stream, length, close)
                                            .await?;
                                    }
                                    [ByteRange::Closed { start, end }] => {
                                        write_range_headers(
                                            &mut stream,
                                            *start,
                                            *end,
                                            length,
                                            &digest,
                                            &etag,
                                            close,
                                        )
                                        .await?;
                                        stream_file_range(
                                            file,
                                            &mut stream,
                                            *start,
                                            end - start + 1,
                                        )
                                        .await?;
                                    }
                                    _ => {
                                        let boundary = new_multipart_boundary()?;
                                        let body_length =
                                            multipart_content_length(&resolved, length, &boundary)?;
                                        write_multipart_headers(
                                            &mut stream,
                                            &boundary,
                                            body_length,
                                            &digest,
                                            &etag,
                                            close,
                                        )
                                        .await?;
                                        stream_multipart_ranges(
                                            file,
                                            &mut stream,
                                            &resolved,
                                            length,
                                            &boundary,
                                        )
                                        .await?;
                                    }
                                }
                            } else {
                                write_file_headers(&mut stream, length, &digest, &etag, close)
                                    .await?;
                                if request.method == "GET" {
                                    stream_file(file, &mut stream, length).await?;
                                }
                            }
                        }
                        Err(_) => {
                            write_empty_response(&mut stream, Status::NotFound, close).await?
                        }
                    },
                    _ => write_empty_response(&mut stream, Status::MethodNotAllowed, close).await?,
                }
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

fn if_none_match_matches(header: &[u8], current_etag: &[u8]) -> bool {
    header.split(|byte| *byte == b',').any(|candidate| {
        let candidate = candidate.trim_ascii();
        candidate == b"*" || candidate.strip_prefix(b"W/").unwrap_or(candidate) == current_etag
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    validate_root(&cli.root)?;

    let listener = bind_listener(cli.port).await?;
    let root = Arc::new(ArtifactRoot::open(&cli.root)?);
    println!("Listening on {}", listener.local_addr()?);

    loop {
        let (stream, peer) = accept_connection(&listener).await?;
        println!("Accepted TCP connection from {peer}");
        spawn_connection(stream, Arc::clone(&root));
    }
}
