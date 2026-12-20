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
    http::{write_all_with_progress, write_multipart_part_headers},
    range::ByteRange,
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
) -> io::Result<()> {
    stream_file_range(file, output, 0, length, progress_timeout).await
}

pub(crate) async fn stream_file_range(
    file: std::fs::File,
    output: &mut TcpStream,
    offset: u64,
    length: u64,
    progress_timeout: Duration,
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
        write_all_with_progress(output, &buffer[..read], progress_timeout).await?;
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
) -> io::Result<()> {
    for range in ranges {
        let ByteRange::Closed { start, end } = range else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "multipart range was not resolved",
            ));
        };
        write_multipart_part_headers(output, boundary, *start, *end, total, progress_timeout)
            .await?;
        stream_file_range(
            file.try_clone()?,
            output,
            *start,
            end - start + 1,
            progress_timeout,
        )
        .await?;
        write_all_with_progress(output, b"\r\n", progress_timeout).await?;
    }
    write_all_with_progress(
        output,
        format!("--{boundary}--\r\n").as_bytes(),
        progress_timeout,
    )
    .await
}
