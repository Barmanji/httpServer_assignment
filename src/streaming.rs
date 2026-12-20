use std::{
    io::{self, SeekFrom},
    time::Duration,
};

use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt},
    net::TcpStream,
};

use crate::{http::write_all_with_progress, range::ByteRange, rate_limit::BandwidthLimiter};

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
) -> io::Result<()> {
    stream_file_range(file, output, 0, length, progress_timeout, limiter).await
}

pub(crate) async fn stream_file_range(
    file: std::fs::File,
    output: &mut TcpStream,
    offset: u64,
    length: u64,
    progress_timeout: Duration,
    limiter: &mut Option<BandwidthLimiter>,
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
        write_body(output, &buffer[..read], progress_timeout, limiter).await?;
        remaining -= read as u64;
    }

    Ok(())
}

pub(crate) async fn stream_multipart_ranges(
    file: std::fs::File,
    output: &mut TcpStream,
    ranges: &[ByteRange],
    total: u64,
    boundary: &str,
    progress_timeout: Duration,
    limiter: &mut Option<BandwidthLimiter>,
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
        write_body(output, part_header.as_bytes(), progress_timeout, limiter).await?;
        stream_file_range(
            file.try_clone()?,
            output,
            *start,
            end - start + 1,
            progress_timeout,
            limiter,
        )
        .await?;
        write_body(output, b"\r\n", progress_timeout, limiter).await?;
    }
    write_body(
        output,
        format!("--{boundary}--\r\n").as_bytes(),
        progress_timeout,
        limiter,
    )
    .await
}

async fn write_body(
    output: &mut TcpStream,
    bytes: &[u8],
    progress_timeout: Duration,
    limiter: &mut Option<BandwidthLimiter>,
) -> io::Result<()> {
    let Some(limiter) = limiter.as_mut() else {
        return write_all_with_progress(output, bytes, progress_timeout).await;
    };
    let chunk_size = limiter.max_chunk_bytes(bytes.len());
    for chunk in bytes.chunks(chunk_size) {
        limiter.acquire(chunk.len()).await;
        write_all_with_progress(output, chunk, progress_timeout).await?;
    }
    Ok(())
}
