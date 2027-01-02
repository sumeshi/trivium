use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
};

use anyhow::Context;
use uuid::Uuid;

use crate::{
    error::AppError,
    store::{lease, ProjectsStore, TemporaryLease},
};

use super::{delete_project, ProjectRequest};

const MARKER: &str = ".trivium-extract-result";
const CONTENT: &[u8; 26] = b"trivium-extract-result-v1\n";

pub(super) fn source_name(format: &str) -> &'static str {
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

pub(super) fn mark(staging: &Path) -> Result<(), AppError> {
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
    let lease_path = lease_path(store, &id);
    let lease = lease::create(&lease_path).context("failed to create temporary result lease")?;
    if let Err(error) = fs::rename(staging, project_dir) {
        drop(lease);
        lease::remove(&lease_path);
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

pub(super) fn release(store: &ProjectsStore, id: &Uuid) {
    if let Some(lease) = store.temporary_leases.lock().remove(id) {
        drop(lease);
        lease::remove(&lease_path(store, id));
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

/// An unmarked result has no provable owner and may still be in use.
pub(super) fn reap_abandoned(store: &ProjectsStore, id: Uuid) -> anyhow::Result<()> {
    let path = lease_path(store, &id);
    let Some(lease) = lease::try_lock(&path) else {
        return Ok(());
    };
    delete_project(store, ProjectRequest { project_id: id })?;
    drop(lease);
    lease::remove(&path);
    Ok(())
}
