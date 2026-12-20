use std::{io, time::Duration};

use tokio::time::{Instant, sleep};

pub(crate) struct BandwidthLimiter {
    bytes_per_second: u64,
    tokens: f64,
    last_refill: Instant,
}

impl BandwidthLimiter {
    pub(crate) fn new(bytes_per_second: u64) -> io::Result<Self> {
        if bytes_per_second == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bandwidth limit must be greater than zero",
            ));
        }
        Ok(Self {
            bytes_per_second,
            tokens: bytes_per_second as f64,
            last_refill: Instant::now(),
        })
    }

    pub(crate) async fn acquire(&mut self, bytes: usize) {
        let rate = self.bytes_per_second as f64;
        let mut remaining = bytes as f64;
        while remaining > 0.0 {
            let now = Instant::now();
            let elapsed = now.duration_since(self.last_refill).as_secs_f64();
            self.tokens = (self.tokens + elapsed * rate).min(rate);
            self.last_refill = now;

            let available = self.tokens.min(remaining);
            self.tokens -= available;
            remaining -= available;
            if remaining > 0.0 {
                let next_burst = remaining.min(rate);
                sleep(Duration::from_secs_f64(next_burst / rate)).await;
            }
        }
    }

    pub(crate) fn max_chunk_bytes(&self, requested: usize) -> usize {
        usize::try_from(self.bytes_per_second)
            .unwrap_or(usize::MAX)
            .min(requested)
            .max(1)
    }
}
