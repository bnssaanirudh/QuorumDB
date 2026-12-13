use std::fs::{File, OpenOptions};
use std::path::Path;

use fs2::FileExt;

use crate::error::{EngineError, Result};

/// Advisory exclusive directory lock backed by `LOCK`.
///
/// Held for the lifetime of an open [`crate::Engine`] instance to prevent
/// concurrent process opens on the same database directory.
#[derive(Debug)]
pub struct DirLock {
    file: File,
}

impl DirLock {
    /// Acquire an exclusive non-blocking lock on `<dir>/LOCK`.
    pub fn acquire(dir: &Path) -> Result<Self> {
        Self::acquire_named(dir, "LOCK")
    }

    /// Acquire an exclusive non-blocking lock on `<dir>/<name>`.
    pub fn acquire_named(dir: &Path, name: &str) -> Result<Self> {
        let lock_path = dir.join(name);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|source| EngineError::Io {
                op: "open dir lock",
                source,
            })?;

        match file.try_lock_exclusive() {
            Ok(()) => Ok(Self { file }),
            Err(err) if is_lock_contention(&err) => Err(EngineError::BusyLock),
            Err(source) => Err(EngineError::Io {
                op: "try_lock_exclusive",
                source,
            }),
        }
    }
}

impl Drop for DirLock {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

fn is_lock_contention(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::WouldBlock
        || matches!(err.raw_os_error(), Some(11 | 32 | 33 | 35))
}
