use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use crate::artifact::ArtifactRoot;

pub(crate) struct EmptyRoot {
    pub(crate) root: Arc<ArtifactRoot>,
    path: PathBuf,
}

static NEXT_ROOT_ID: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn empty_root() -> EmptyRoot {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let sequence = NEXT_ROOT_ID.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "artifact-empty-{}-{stamp}-{sequence}",
        std::process::id()
    ));
    fs::create_dir(&path).unwrap();
    let root = Arc::new(ArtifactRoot::open(&path).unwrap());
    EmptyRoot { root, path }
}

pub(crate) fn without_date(response: &[u8]) -> Vec<u8> {
    let start = response
        .windows(b"Date: ".len())
        .position(|window| window == b"Date: ")
        .expect("response must include Date");
    let end = response[start..]
        .windows(2)
        .position(|window| window == b"\r\n")
        .expect("Date field must end with CRLF")
        + start
        + 2;
    [response[..start].to_vec(), response[end..].to_vec()].concat()
}

impl Drop for EmptyRoot {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.path).unwrap();
    }
}

mod artifact;
mod artifact_http;
mod checksum;
mod config;
mod connection;
mod http;
mod metrics;
mod range;
mod rate_limit;
mod streaming;
