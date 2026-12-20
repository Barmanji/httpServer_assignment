use std::{
    io::{self, SeekFrom},
    time::Duration,
};

use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt},
    net::TcpStream,
};

use crate::{
    http::{write_all_with_progress, write_artifact_with_progress},
    metrics::Metrics,
    range::ByteRange,
    rate_limit::BandwidthLimiter,
};

const STREAM_BUFFER_BYTES: usize = 16 * 1024;

#[allow(
    dead_code,
    reason = "connected to successful GET responses in Stage 08"
)]
pub(crate) async fn stream_file(
    file: std::fs::File,
    output: &mut TcpStream,
    length: u64,
    progress_timeout: Duration,
    limiter: &mut Option<BandwidthLimiter>,
    metrics: &Metrics,
) -> io::Result<()> {
    stream_file_range(file, output, 0, length, progress_timeout, limiter, metrics).await
}

pub(crate) async fn stream_file_range(
    file: std::fs::File,
    output: &mut TcpStream,
    offset: u64,
    length: u64,
    progress_timeout: Duration,
    limiter: &mut Option<BandwidthLimiter>,
    metrics: &Metrics,
) -> io::Result<()> {
    let mut file = File::from_std(file);
    file.seek(SeekFrom::Start(offset)).await?;
    let mut remaining = length;
    let mut buffer = [0; STREAM_BUFFER_BYTES];

    while remaining > 0 {
        let buffer_length = usize::try_from(remaining.min(buffer.len() as u64))
            .map_err(|_| io::Error::other("stream chunk length overflow"))?;
        let read = file.read(&mut buffer[..buffer_length]).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "artifact became shorter while streaming",
            ));
        }
        write_body(
            output,
            &buffer[..read],
            progress_timeout,
            limiter,
            Some(metrics),
        )
        .await?;
        remaining -= read as u64;
    }

    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "keeps multipart streaming inputs explicit"
)]
pub(crate) async fn stream_multipart_ranges(
    file: std::fs::File,
    output: &mut TcpStream,
    ranges: &[ByteRange],
    total: u64,
    boundary: &str,
    progress_timeout: Duration,
    limiter: &mut Option<BandwidthLimiter>,
    metrics: &Metrics,
) -> io::Result<()> {
    for range in ranges {
        let ByteRange::Closed { start, end } = range else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "multipart range was not resolved",
            ));
        };
        let part_header = format!(
            "--{boundary}\r\nContent-Type: application/octet-stream\r\nContent-Range: bytes {start}-{end}/{total}\r\n\r\n"
        );
        write_body(
            output,
            part_header.as_bytes(),
            progress_timeout,
            limiter,
            None,
        )
        .await?;
        stream_file_range(
            file.try_clone()?,
            output,
            *start,
            end - start + 1,
            progress_timeout,
            limiter,
            metrics,
        )
        .await?;
        write_body(output, b"\r\n", progress_timeout, limiter, None).await?;
    }
    write_body(
        output,
        format!("--{boundary}--\r\n").as_bytes(),
        progress_timeout,
        limiter,
        None,
    )
    .await
}

async fn write_body(
    output: &mut TcpStream,
    bytes: &[u8],
    progress_timeout: Duration,
    limiter: &mut Option<BandwidthLimiter>,
    artifact_metrics: Option<&Metrics>,
) -> io::Result<()> {
    let Some(limiter) = limiter.as_mut() else {
        return match artifact_metrics {
            Some(metrics) => {
                write_artifact_with_progress(output, bytes, progress_timeout, metrics).await
            }
            None => write_all_with_progress(output, bytes, progress_timeout).await,
        };
    };
    let chunk_size = limiter.max_chunk_bytes(bytes.len());
    for chunk in bytes.chunks(chunk_size) {
        limiter.acquire(chunk.len()).await;
        match artifact_metrics {
            Some(metrics) => {
                write_artifact_with_progress(output, chunk, progress_timeout, metrics).await?
            }
            None => write_all_with_progress(output, chunk, progress_timeout).await?,
        }
    }
    Ok(())
}
