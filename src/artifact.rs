use std::{fs::File, io, path::Path};

use rustix::fs::{Mode, OFlags, ResolveFlags, open, openat2};

use crate::checksum::ChecksumCache;

pub struct ArtifactRoot {
    directory: File,
    checksums: ChecksumCache,
}

impl ArtifactRoot {
    pub fn open(path: &Path) -> io::Result<Self> {
        let fd = open(
            path,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|error| io::Error::from_raw_os_error(error.raw_os_error()))?;
        let directory = File::from(fd);
        Ok(Self {
            directory,
            checksums: ChecksumCache::new(),
        })
    }

    pub(crate) async fn sha256(&self, file: &File) -> io::Result<[u8; 32]> {
        self.checksums.sha256(file).await
    }

    #[allow(dead_code, reason = "used by file streaming in Stage 07")]
    pub fn open_artifact(&self, target: &str) -> io::Result<File> {
        let path = target.strip_prefix('/').ok_or_else(invalid_path)?;
        if path.is_empty()
            || path.split('/').any(|part| {
                part.is_empty()
                    || part == "."
                    || part == ".."
                    || !part.bytes().all(|byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')
                    })
            })
        {
            return Err(invalid_path());
        }

        let fd = openat2(
            &self.directory,
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
            ResolveFlags::BENEATH
                | ResolveFlags::NO_SYMLINKS
                | ResolveFlags::NO_MAGICLINKS
                | ResolveFlags::NO_XDEV,
        )
        .map_err(|error| io::Error::from_raw_os_error(error.raw_os_error()))?;
        let file = File::from(fd);
        if !file.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "artifact is not a regular file",
            ));
        }
        Ok(file)
    }
}

fn invalid_path() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid artifact path")
}
