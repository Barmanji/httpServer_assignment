use std::io;

use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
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
) -> io::Result<()> {
    let mut file = File::from_std(file);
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
        output.write_all(&buffer[..read]).await?;
        remaining -= read as u64;
    }

    Ok(())
}
