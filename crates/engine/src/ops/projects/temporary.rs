use std::{
    fs::{self, TryLockError},
    io::Read,
    path::{Path, PathBuf},
};

use anyhow::Context;
use uuid::Uuid;

use crate::{
    error::AppError,
    store::{ProjectsStore, TemporaryLease},
};

use super::{delete_project, ProjectRequest};

const MARKER: &str = ".trivium-extract-result";
const CONTENT: &[u8; 26] = b"trivium-extract-result-v1\n";

fn source_name(format: &str) -> &'static str {
    if format == "jsonl" {
        "source.jsonl"
    } else {
        "source.csv"
    }
}

/// Check an owned marker, not a user-editable name/description or filename.
/// Ordinary case discovery and addressing remain unchanged.
pub fn is_temporary_project(store: &ProjectsStore, id: &Uuid) -> bool {
    let Ok(mut marker) = crate::source_file::open_regular(&store.project_dir(id).join(MARKER))
    else {
        return false;
    };
    if marker
        .metadata()
        .ok()
        .is_none_or(|meta| meta.len() != CONTENT.len() as u64)
    {
        return false;
    }
    let mut contents = [0; CONTENT.len()];
    marker.read_exact(&mut contents).is_ok() && contents == *CONTENT
}

pub(super) fn source_path(
    store: &ProjectsStore,
    id: &Uuid,
    format: &str,
) -> Result<PathBuf, AppError> {
    let case = store.project_dir(id);
    let projects = case.parent().expect("a project directory has a parent");
    Ok(fs::canonicalize(projects)
        .context("failed to resolve extraction directory")?
        .join(id.to_string())
        .join(source_name(format)))
}

pub(super) fn retain_source(staging: &Path, copied: &Path, format: &str) -> Result<(), AppError> {
    fs::rename(copied, staging.join(source_name(format)))
        .context("failed to retain result source")?;
    fs::write(staging.join(MARKER), CONTENT).context("failed to mark temporary extraction")?;
    Ok(())
}

fn lease_path(store: &ProjectsStore, id: &Uuid) -> PathBuf {
    store.temporary_leases_dir().join(id.to_string())
}

/// Lock a sidecar before publishing the case. It lives outside the case so
/// Windows can rename or delete the case directory while the lock is held.
pub(super) fn publish(
    store: &ProjectsStore,
    id: Uuid,
    staging: &Path,
    project_dir: &Path,
) -> anyhow::Result<()> {
    let directory = store.temporary_leases_dir();
    crate::store::ensure_ordinary_directory(&directory)
        .context("failed to create temporary result leases")?;
    let lease_path = lease_path(store, &id);
    let lease = tempfile::NamedTempFile::new_in(&directory)?;
    lease
        .as_file()
        .try_lock()
        .context("failed to lock temporary result lease")?;
    let lease = lease.persist_noclobber(&lease_path)?;
    if let Err(error) = fs::rename(staging, project_dir) {
        drop(lease);
        remove_lease(&lease_path);
        return Err(error.into());
    }
    store.temporary_leases.lock().insert(
        id,
        TemporaryLease {
            _file: lease,
            origins: None,
        },
    );
    Ok(())
}

fn remove_lease(path: &Path) {
    if let Err(error) = fs::remove_file(path) {
        if error.kind() != std::io::ErrorKind::NotFound {
            eprintln!("[projects] failed to remove temporary result lease {path:?}: {error}");
        }
    }
}

pub(super) fn release(store: &ProjectsStore, id: &Uuid) {
    if let Some(lease) = store.temporary_leases.lock().remove(id) {
        drop(lease);
        remove_lease(&lease_path(store, id));
    }
}

/// Called on final exit. Unreleased leases are reclaimed on the next project scan.
pub fn discard_owned_results(store: &ProjectsStore) {
    let ids: Vec<_> = store.temporary_leases.lock().keys().copied().collect();
    for project_id in ids {
        if is_temporary_project(store, &project_id) {
            if let Err(error) = delete_project(store, ProjectRequest { project_id }) {
                eprintln!("[projects] could not clean up temporary result {project_id}: {error:#}");
            }
        }
    }
}

/// Called only for verified temporary results. Older versions did not
/// record a lease, so their cases cannot be distinguished from live tabs.
pub(super) fn reap_abandoned(store: &ProjectsStore, id: Uuid) -> anyhow::Result<()> {
    let path = lease_path(store, &id);
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.file_type().is_file() => {}
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    if !fs::symlink_metadata(store.temporary_leases_dir())?
        .file_type()
        .is_dir()
    {
        return Ok(());
    }
    // Exclusive flock on NFS requires a writable handle. Never create a
    // lease here: only the publisher can establish ownership.
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let lease = options.open(&path)?;
    if !lease.metadata()?.is_file() {
        return Ok(());
    }
    match lease.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(()),
        Err(TryLockError::Error(error)) => return Err(error.into()),
    }
    delete_project(store, ProjectRequest { project_id: id })?;
    drop(lease);
    remove_lease(&path);
    Ok(())
}
