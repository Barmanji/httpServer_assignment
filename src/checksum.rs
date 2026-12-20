use std::{
    collections::HashMap,
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    os::unix::fs::MetadataExt,
    sync::Arc,
};

use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, OnceCell, Semaphore};

const MAX_CACHED_VERSIONS: usize = 256;
const HASH_BUFFER_BYTES: usize = 64 * 1024;
const MAX_CONCURRENT_HASHES: usize = 2;

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
struct FileVersion {
    device: u64,
    inode: u64,
    size: u64,
    modified_seconds: i64,
    modified_nanoseconds: i64,
    changed_seconds: i64,
    changed_nanoseconds: i64,
}

impl FileVersion {
    fn from_file(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.len(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        })
    }
}

pub(crate) struct ChecksumCache {
    entries: Mutex<HashMap<FileVersion, Arc<OnceCell<[u8; 32]>>>>,
    hash_slots: Arc<Semaphore>,
}

impl ChecksumCache {
    pub(crate) fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            hash_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_HASHES)),
        }
    }

    pub(crate) async fn sha256(&self, file: &File) -> io::Result<[u8; 32]> {
        let version = FileVersion::from_file(file)?;
        let entry = {
            let mut entries = self.entries.lock().await;
            if !entries.contains_key(&version)
                && entries.len() >= MAX_CACHED_VERSIONS
                && let Some(evicted_key) = entries.keys().next().copied()
            {
                entries.remove(&evicted_key);
            }
            Arc::clone(
                entries
                    .entry(version)
                    .or_insert_with(|| Arc::new(OnceCell::new())),
            )
        };
        if let Some(digest) = entry.get() {
            return Ok(*digest);
        }

        let hash_input = file.try_clone()?;
        let hash_slots = Arc::clone(&self.hash_slots);
        let cached = entry
            .get_or_try_init(|| async move {
                let permit = hash_slots.acquire_owned().await.map_err(io::Error::other)?;
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    hash_file(hash_input)
                })
                .await
                .map_err(io::Error::other)?
            })
            .await?;
        Ok(*cached)
    }
}

fn hash_file(mut file: File) -> io::Result<[u8; 32]> {
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0; HASH_BUFFER_BYTES];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher.finalize().into())
}

pub(crate) fn repr_digest(digest: &[u8; 32]) -> String {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    format!("sha-256=:{}:", STANDARD.encode(digest))
}

pub(crate) fn strong_etag(digest: &[u8; 32]) -> String {
    let mut tag = String::with_capacity(7 + digest.len() * 2);
    tag.push_str("\"sha256-");
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut tag, "{byte:02x}");
    }
    tag.push('"');
    tag
}
