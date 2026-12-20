use std::{
    fs,
    os::unix::{fs::symlink, net::UnixListener},
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::artifact::ArtifactRoot;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("artifact-server-{}-{stamp}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

// TEST:(unit): Opens nested regular artifacts beneath root.
#[test]
fn opens_nested_regular_file() {
    let fixture = Fixture::new();
    fs::create_dir(fixture.0.join("releases")).unwrap();
    fs::write(fixture.0.join("releases/update.bin"), b"version one").unwrap();
    let root = ArtifactRoot::open(&fixture.0).unwrap();
    let mut file = root.open_artifact("/releases/update.bin").unwrap();
    let mut body = String::new();
    use std::io::Read;
    file.read_to_string(&mut body).unwrap();
    assert_eq!(body, "version one");
}

// TEST:(unit): Rejects traversal and ambiguous request paths.
#[test]
fn rejects_unsafe_targets() {
    let fixture = Fixture::new();
    let root = ArtifactRoot::open(&fixture.0).unwrap();
    for target in [
        "/../outside",
        "/%2e%2e/outside",
        "//etc/passwd",
        "/./update.bin",
        "/update.bin?x=1",
        "/a//b",
        "/a%2fb",
    ] {
        assert!(root.open_artifact(target).is_err(), "accepted {target}");
    }
}

// TEST:(unit): Rejects symlinks and special files.
#[test]
fn rejects_symlinks_and_special_files() {
    let fixture = Fixture::new();
    fs::write(fixture.0.join("file.bin"), b"safe").unwrap();
    symlink("file.bin", fixture.0.join("linked.bin")).unwrap();
    symlink("/etc/passwd", fixture.0.join("escape.bin")).unwrap();
    symlink("/etc", fixture.0.join("escape-dir")).unwrap();
    let _socket = UnixListener::bind(fixture.0.join("socket")).unwrap();
    let root = ArtifactRoot::open(&fixture.0).unwrap();
    for target in [
        "/linked.bin",
        "/escape.bin",
        "/escape-dir/passwd",
        "/socket",
        "/",
    ] {
        assert!(root.open_artifact(target).is_err(), "accepted {target}");
    }
}
