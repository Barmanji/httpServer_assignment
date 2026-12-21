use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

const STATUSES: [u16; 11] = [200, 206, 304, 400, 403, 404, 405, 408, 412, 416, 500];

pub(crate) struct Metrics {
    active_connections: AtomicUsize,
    artifact_bytes_sent: AtomicU64,
    responses: [AtomicU64; STATUSES.len()],
}

impl Metrics {
    pub(crate) fn new() -> Self {
        Self {
            active_connections: AtomicUsize::new(0),
            artifact_bytes_sent: AtomicU64::new(0),
            responses: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    pub(crate) fn connection_started(&self) -> ConnectionGuard<'_> {
        self.active_connections.fetch_add(1, Ordering::Relaxed);
        ConnectionGuard(self)
    }

    pub(crate) fn record_response(&self, status: u16) {
        if let Some(index) = STATUSES.iter().position(|known| *known == status) {
            self.responses[index].fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn add_artifact_bytes(&self, bytes: u64) {
        self.artifact_bytes_sent.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn render(&self) -> String {
        let mut output = format!(
            "# HELP artifact_server_active_connections Current open client connections.\n# TYPE artifact_server_active_connections gauge\nartifact_server_active_connections {}\n# HELP artifact_server_artifact_bytes_sent_total Artifact payload bytes accepted by client sockets.\n# TYPE artifact_server_artifact_bytes_sent_total counter\nartifact_server_artifact_bytes_sent_total {}\n# HELP artifact_server_http_requests_total Responses written by status code.\n# TYPE artifact_server_http_requests_total counter\n",
            self.active_connections.load(Ordering::Relaxed),
            self.artifact_bytes_sent.load(Ordering::Relaxed),
        );
        for (status, count) in STATUSES.iter().zip(&self.responses) {
            use std::fmt::Write as _;
            let _ = writeln!(
                output,
                "artifact_server_http_requests_total{{status=\"{status}\"}} {}",
                count.load(Ordering::Relaxed)
            );
        }
        output
    }
}

pub(crate) struct ConnectionGuard<'a>(&'a Metrics);

impl Drop for ConnectionGuard<'_> {
    fn drop(&mut self) {
        self.0.active_connections.fetch_sub(1, Ordering::Relaxed);
    }
}
