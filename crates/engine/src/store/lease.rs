use super::{ensure_ordinary_directory, ordinary_parent_exists};
use anyhow::{Context, Result};
use std::{
    fs::{self, File, TryLockError},
    io::ErrorKind,
    path::Path,
};

/// Publish only a locked marker so a concurrent scan cannot claim a live workspace.
pub(crate) fn create(path: &Path) -> Result<File> {
    let parent = path.parent().context("Missing lease directory")?;
    ensure_ordinary_directory(parent)?;
    let lease = tempfile::NamedTempFile::new_in(parent)?;
    lease
        .as_file()
        .try_lock()
        .context("failed to lock workspace lease")?;
    lease
        .persist_noclobber(path)
        .map_err(|failure| failure.error)
        .with_context(|| format!("failed to publish workspace lease {path:?}"))
}

pub(crate) fn try_lock(path: &Path) -> Option<File> {
    if !ordinary_parent_exists(path).unwrap_or(false) {
        return None;
    }
    let lease = match crate::source_file::open_lease(path) {
        Ok(file) => file,
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::InvalidInput) => {
            return None
        }
        Err(error) => {
            eprintln!("[workspace] failed to open lease {path:?}: {error}");
            return None;
        }
    };
    match lease.try_lock() {
        Ok(()) => Some(lease),
        Err(TryLockError::WouldBlock) => None,
        Err(TryLockError::Error(error)) => {
            eprintln!("[workspace] failed to lock lease {path:?}: {error}");
            None
        }
    }
}

pub(crate) fn remove(path: &Path) {
    if !ordinary_parent_exists(path).unwrap_or(false) {
        return;
    }
    if let Err(error) = fs::remove_file(path) {
        if error.kind() != ErrorKind::NotFound {
            eprintln!("[workspace] failed to remove lease {path:?}: {error}");
        }
    }
}
