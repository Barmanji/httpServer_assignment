#[cfg(test)]
use std::net::Ipv4Addr;
use std::{
    io,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use clap::Parser;
use tokio::net::{TcpListener, TcpStream};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::JoinSet,
};

mod artifact;
mod checksum;
mod http;
mod metrics;
mod range;
mod rate_limit;
mod streaming;
#[cfg(test)]
mod tests;

use artifact::ArtifactRoot;
use checksum::{repr_digest, strong_etag};
use http::{
    RequestReader, Status, multipart_content_length, new_multipart_boundary, write_empty_response,
    write_file_headers, write_metrics_response, write_multipart_headers, write_not_modified,
    write_range_headers, write_unsatisfiable_range,
};
use metrics::Metrics;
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

    /// IP address to listen on; use 127.0.0.1 behind a local reverse proxy.
    #[arg(long, default_value = "0.0.0.0")]
    bind: IpAddr,

    /// Maximum accepted connections, including slow downloads.
    #[arg(long, default_value_t = 1032)]
    max_connections: usize,

    /// Absolute seconds allowed to receive each request header.
    #[arg(long, default_value_t = 10)]
    header_timeout_secs: u64,

    /// Seconds allowed without socket write progress.
    #[arg(long, default_value_t = 60)]
    write_timeout_secs: u64,

    /// Optional per-connection body rate in bytes per second.
    #[arg(long)]
    rate_limit: Option<u64>,
}

fn validate_root(root: &std::path::Path) -> Result<(), String> {
    ArtifactRoot::open(root)
        .map(|_| ())
        .map_err(|error| format!("cannot access artifact root {}: {error}", root.display()))
}

fn validate_limits(cli: &Cli) -> io::Result<()> {
    if cli.max_connections == 0
        || cli.max_connections > Semaphore::MAX_PERMITS
        || cli.header_timeout_secs == 0
        || cli.write_timeout_secs == 0
        || cli.rate_limit == Some(0)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "connection and timeout limits must be positive and within supported bounds",
        ));
    }
    Ok(())
}

async fn bind_listener_on(address: IpAddr, port: u16) -> io::Result<TcpListener> {
    TcpListener::bind((address, port)).await
}

#[cfg(test)]
async fn bind_listener(port: u16) -> io::Result<TcpListener> {
    bind_listener_on(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port).await
}

#[cfg(test)]
async fn accept_connection(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    listener.accept().await
}

async fn accept_limited(
    listener: &TcpListener,
    slots: Arc<Semaphore>,
) -> io::Result<(TcpStream, SocketAddr, OwnedSemaphorePermit)> {
    let permit = slots.acquire_owned().await.map_err(io::Error::other)?;
    let (stream, peer) = listener.accept().await?;
    Ok((stream, peer, permit))
}

#[cfg(test)]
fn spawn_connection(
    stream: TcpStream,
    root: Arc<ArtifactRoot>,
    _permit: OwnedSemaphorePermit,
    header_timeout: Duration,
    write_timeout: Duration,
    rate_limit: Option<u64>,
    metrics: Arc<Metrics>,
) -> tokio::task::JoinHandle<()> {
    let (shutdown_sender, shutdown) = watch::channel(false);
    tokio::spawn(async move {
        let _shutdown_sender = shutdown_sender;
        let _connection_slot = _permit;
        if let Err(error) = handle_connection(
            stream,
            root,
            header_timeout,
            write_timeout,
            rate_limit,
            metrics,
            shutdown,
        )
        .await
        {
            eprintln!("Connection error: {error}");
        }
    })
}

async fn handle_connection(
    mut stream: TcpStream,
    root: Arc<ArtifactRoot>,
    header_timeout: Duration,
    write_timeout: Duration,
    rate_limit: Option<u64>,
    metrics: Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let _connection = metrics.connection_started();
    let mut reader = RequestReader::new(header_timeout);
    let mut limiter = rate_limit
        .map(rate_limit::BandwidthLimiter::new)
        .transpose()?;
    loop {
        if *shutdown.borrow() {
            return Ok(());
        }
        let request_result = tokio::select! {
            result = reader.read_request(&mut stream) => result,
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
        };
        match request_result {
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
                if request.target == "/metrics" && matches!(request.method.as_str(), "GET" | "HEAD")
                {
                    metrics.record_response(200);
                    let body = metrics.render();
                    write_metrics_response(
                        &mut stream,
                        &body,
                        request.method == "HEAD",
                        close,
                        write_timeout,
                    )
                    .await?;
                    if close {
                        return Ok(());
                    }
                    continue;
                }
                match request.method.as_str() {
                    "GET" | "HEAD" => match root.open_artifact(&request.target) {
                        Ok(file) => {
                            let (length, digest_bytes) = match artifact_details(&root, &file).await
                            {
                                Ok(details) => details,
                                Err(error) => {
                                    eprintln!("Artifact metadata error: {error}");
                                    write_empty_response(
                                        &mut stream,
                                        Status::InternalServerError,
                                        close,
                                        write_timeout,
                                        &metrics,
                                    )
                                    .await?;
                                    if close {
                                        return Ok(());
                                    }
                                    continue;
                                }
                            };
                            let digest = repr_digest(&digest_bytes);
                            let etag = strong_etag(&digest_bytes);
                            if request.header_values("If-Match").next().is_some()
                                && !etag_condition_matches(
                                    &request,
                                    "If-Match",
                                    etag.as_bytes(),
                                    false,
                                )
                            {
                                write_empty_response(
                                    &mut stream,
                                    Status::PreconditionFailed,
                                    close,
                                    write_timeout,
                                    &metrics,
                                )
                                .await?;
                                if close {
                                    return Ok(());
                                }
                                continue;
                            }
                            if etag_condition_matches(
                                &request,
                                "If-None-Match",
                                etag.as_bytes(),
                                true,
                            ) {
                                write_not_modified(
                                    &mut stream,
                                    &etag,
                                    close,
                                    write_timeout,
                                    &metrics,
                                )
                                .await?;
                                if close {
                                    return Ok(());
                                }
                                continue;
                            }
                            let byte_range = if request.method == "GET" {
                                let mut ranges = request.header_values("Range");
                                let range = ranges.next();
                                range.filter(|_| ranges.next().is_none()).and_then(|range| {
                                    let mut validators = request.header_values("If-Range");
                                    let validator_matches =
                                        match (validators.next(), validators.next()) {
                                            (None, None) => true,
                                            (Some(value), None) => value == etag.as_bytes(),
                                            _ => false,
                                        };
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
                                        write_unsatisfiable_range(
                                            &mut stream,
                                            length,
                                            close,
                                            write_timeout,
                                            &metrics,
                                        )
                                        .await?;
                                    }
                                    [ByteRange::Closed { start, end }] => {
                                        write_range_headers(
                                            &mut stream,
                                            &ByteRange::Closed {
                                                start: *start,
                                                end: *end,
                                            },
                                            length,
                                            &digest,
                                            &etag,
                                            close,
                                            write_timeout,
                                            &metrics,
                                        )
                                        .await?;
                                        stream_file_range(
                                            file,
                                            &mut stream,
                                            *start,
                                            end - start + 1,
                                            write_timeout,
                                            &mut limiter,
                                            &metrics,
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
                                            write_timeout,
                                            &metrics,
                                        )
                                        .await?;
                                        stream_multipart_ranges(
                                            file,
                                            &mut stream,
                                            &resolved,
                                            length,
                                            &boundary,
                                            write_timeout,
                                            &mut limiter,
                                            &metrics,
                                        )
                                        .await?;
                                    }
                                }
                            } else {
                                write_file_headers(
                                    &mut stream,
                                    length,
                                    &digest,
                                    &etag,
                                    close,
                                    write_timeout,
                                    &metrics,
                                )
                                .await?;
                                if request.method == "GET" {
                                    stream_file(
                                        file,
                                        &mut stream,
                                        length,
                                        write_timeout,
                                        &mut limiter,
                                        &metrics,
                                    )
                                    .await?;
                                }
                            }
                        }
                        Err(error) => {
                            let status = artifact_error_status(&error);
                            if status == Status::InternalServerError {
                                eprintln!("Artifact open error: {error}");
                            }
                            write_empty_response(
                                &mut stream,
                                status,
                                close,
                                write_timeout,
                                &metrics,
                            )
                            .await?
                        }
                    },
                    _ => {
                        write_empty_response(
                            &mut stream,
                            Status::MethodNotAllowed,
                            close,
                            write_timeout,
                            &metrics,
                        )
                        .await?
                    }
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
                write_empty_response(
                    &mut stream,
                    Status::BadRequest,
                    true,
                    write_timeout,
                    &metrics,
                )
                .await?;
                return Ok(());
            }
            Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                write_empty_response(
                    &mut stream,
                    Status::RequestTimeout,
                    true,
                    write_timeout,
                    &metrics,
                )
                .await?;
                return Ok(());
            }
            Err(error) => return Err(error),
        }
    }
}

async fn artifact_details(
    root: &ArtifactRoot,
    file: &std::fs::File,
) -> io::Result<(u64, [u8; 32])> {
    let length = file.metadata()?.len();
    let digest = root.sha256(file).await?;
    Ok((length, digest))
}

fn artifact_error_status(error: &io::Error) -> Status {
    if matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::InvalidInput
    ) || matches!(
        error.raw_os_error(),
        Some(code) if [
            rustix::io::Errno::LOOP.raw_os_error(),
            rustix::io::Errno::XDEV.raw_os_error(),
            rustix::io::Errno::NOTDIR.raw_os_error(),
            rustix::io::Errno::NAMETOOLONG.raw_os_error(),
        ].contains(&code)
    ) {
        Status::NotFound
    } else if error.kind() == io::ErrorKind::PermissionDenied {
        Status::Forbidden
    } else {
        Status::InternalServerError
    }
}

async fn wait_for_shutdown() -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await
    }
}

fn etag_condition_matches(request: &http::Request, name: &str, current: &[u8], weak: bool) -> bool {
    let mut fields = request.header_values(name);
    if let Some(first) = fields.next()
        && first.trim_ascii() == b"*"
        && fields.next().is_none()
    {
        return true;
    }
    request.header_values(name).any(|field| {
        let mut quoted = false;
        let mut start = 0;
        for (index, byte) in field.iter().enumerate() {
            if *byte == b'"' {
                quoted = !quoted;
            } else if *byte == b',' && !quoted {
                if etag_candidate_matches(&field[start..index], current, weak) {
                    return true;
                }
                start = index + 1;
            }
        }
        etag_candidate_matches(&field[start..], current, weak)
    })
}

fn etag_candidate_matches(candidate: &[u8], current: &[u8], weak: bool) -> bool {
    let candidate = candidate.trim_ascii();
    (if weak {
        candidate.strip_prefix(b"W/").unwrap_or(candidate)
    } else {
        candidate
    }) == current
}

async fn drain_connections(
    listener: TcpListener,
    shutdown_tx: watch::Sender<bool>,
    mut connections: JoinSet<()>,
) {
    drop(listener);
    shutdown_tx.send_replace(true);
    while let Some(result) = connections.join_next().await {
        if let Err(error) = result {
            eprintln!("Connection task failed: {error}");
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    validate_root(&cli.root)?;
    validate_limits(&cli)?;

    let listener = bind_listener_on(cli.bind, cli.port).await?;
    let root = Arc::new(ArtifactRoot::open(&cli.root)?);
    let slots = Arc::new(Semaphore::new(cli.max_connections));
    let metrics = Arc::new(Metrics::new());
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut connections = JoinSet::new();
    let header_timeout = Duration::from_secs(cli.header_timeout_secs);
    let write_timeout = Duration::from_secs(cli.write_timeout_secs);
    println!("Listening on {}", listener.local_addr()?);
    let shutdown_signal = wait_for_shutdown();
    tokio::pin!(shutdown_signal);

    loop {
        tokio::select! {
            signal = &mut shutdown_signal => {
                signal?;
                println!("Shutdown requested; draining active connections");
                break;
            }
            accepted = accept_limited(&listener, Arc::clone(&slots)) => {
                let (stream, peer, permit) = accepted?;
                println!("Accepted TCP connection from {peer}");
                let task_root = Arc::clone(&root);
                let task_metrics = Arc::clone(&metrics);
                let task_shutdown = shutdown_rx.clone();
                connections.spawn(async move {
                    let _connection_slot = permit;
                    if let Err(error) = handle_connection(
                        stream, task_root, header_timeout, write_timeout, cli.rate_limit,
                        task_metrics, task_shutdown,
                    ).await {
                        eprintln!("Connection error: {error}");
                    }
                });
            }
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                if let Err(error) = result {
                    eprintln!("Connection task failed: {error}");
                }
            }
        }
    }

    drain_connections(listener, shutdown_tx, connections).await;
    Ok(())
}
