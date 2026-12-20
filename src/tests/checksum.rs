use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::checksum::ChecksumCache;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("artifact-hash-{}-{stamp}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

// TEST:(unit): Computes incremental SHA-256 for artifact bytes.
#[tokio::test]
async fn hashes_an_opened_artifact() {
    let fixture = Fixture::new();
    let path = fixture.0.join("artifact.bin");
    fs::write(&path, b"abc").unwrap();
    let file = fs::File::open(path).unwrap();
    let cache = ChecksumCache::new();

    let digest = cache.sha256(&file).await.unwrap();

    use base64::{Engine as _, engine::general_purpose::STANDARD};
    assert_eq!(
        STANDARD.encode(digest),
        "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0="
    );
}

// TEST:(unit): Replaced paths retain separate cached artifact versions.
#[tokio::test]
async fn cache_tracks_opened_inode_across_atomic_replacement() {
    let fixture = Fixture::new();
    let path = fixture.0.join("artifact.bin");
    fs::write(&path, b"first version").unwrap();
    let old_file = fs::File::open(&path).unwrap();
    let cache = ChecksumCache::new();
    let old_digest = cache.sha256(&old_file).await.unwrap();

    fs::write(fixture.0.join("replacement.bin"), b"second version").unwrap();
    fs::rename(fixture.0.join("replacement.bin"), &path).unwrap();
    let new_file = fs::File::open(path).unwrap();

    let new_digest = cache.sha256(&new_file).await.unwrap();
    let old_digest_again = cache.sha256(&old_file).await.unwrap();

    assert_ne!(old_digest, new_digest);
    assert_eq!(old_digest_again, old_digest);
}
