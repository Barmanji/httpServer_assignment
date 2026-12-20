use std::time::{Duration, Instant};

use crate::rate_limit::BandwidthLimiter;

// TEST:(unit): Connection budget delays bytes beyond one second.
#[tokio::test]
async fn repeated_acquisitions_share_one_connection_budget() {
    let mut limiter = BandwidthLimiter::new(20).expect("positive rate should create a limiter");
    let started = Instant::now();

    assert_eq!(limiter.max_chunk_bytes(100), 20);
    limiter.acquire(20).await;
    limiter.acquire(1).await;

    assert!(started.elapsed() >= Duration::from_millis(30));
}
