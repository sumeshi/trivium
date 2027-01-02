use super::{ensure_ordinary_directory, ordinary_directory_exists, ProjectsStore};
use anyhow::{Context, Result};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
};
use uuid::Uuid;

const STAGING_LEASES_DIR: &str = ".staging-leases";
const RESULT_PREFIX: &str = "derived-result-";

/// A locked sidecar outside the workspace lets cleanup distinguish an active
/// process from a crashed one, and keeps Windows publication able to rename
/// the workspace directory while the lease is held.
pub(crate) struct StagingDir {
    pub(crate) id: Uuid,
    path: PathBuf,
    lease_path: PathBuf,
    lease: Option<File>,
    published: bool,
}

impl StagingDir {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Called only after the completed project has been renamed into place.
    pub(crate) fn mark_published(mut self) {
        self.published = true;
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        if !self.published && !remove_workspace_directory(&self.path, "staging workspace") {
            // Leave an unlocked marker so the next sweep can retry.
            return;
        }
        self.lease.take();
        remove_lease(&self.lease_path);
    }
}

fn remove_lease(path: &Path) {
    if let Err(error) = fs::remove_file(path) {
        if error.kind() != std::io::ErrorKind::NotFound {
            eprintln!("[workspace] failed to remove lease {path:?}: {error}");
        }
    }
}

#[cfg(feature = "test-support")]
static WORKSPACE_REMOVE_FAULTS: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashSet<PathBuf>>,
> = std::sync::OnceLock::new();

#[cfg(feature = "test-support")]
pub struct WorkspaceRemoveFault {
    path: PathBuf,
}

#[cfg(feature = "test-support")]
impl Drop for WorkspaceRemoveFault {
    fn drop(&mut self) {
        if let Ok(mut paths) = WORKSPACE_REMOVE_FAULTS
            .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
            .lock()
        {
            paths.remove(&self.path);
        }
    }
}

#[cfg(feature = "test-support")]
pub fn fail_workspace_removal_for(path: &Path) -> WorkspaceRemoveFault {
    WORKSPACE_REMOVE_FAULTS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
        .lock()
        .expect("workspace fault state")
        .insert(path.to_path_buf());
    WorkspaceRemoveFault {
        path: path.to_path_buf(),
    }
}

#[cfg(feature = "test-support")]
fn workspace_removal_armed(path: &Path) -> bool {
    WORKSPACE_REMOVE_FAULTS
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()))
        .lock()
        .is_ok_and(|paths| paths.contains(path))
}

/// Retry an owned workspace removal once and leave a visible log record if it
/// still cannot be removed, so callers can preserve the path for sweeping.
pub(crate) fn remove_workspace_directory(path: &Path, label: &str) -> bool {
    #[cfg(feature = "test-support")]
    if workspace_removal_armed(path) {
        return false;
    }
    match fs::remove_dir_all(path) {
        Ok(()) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
        Err(error) => {
            eprintln!("[workspace] failed to remove {label} {path:?}: {error}; retrying once");
            match fs::remove_dir_all(path) {
                Ok(()) => true,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
                Err(error) => {
                    eprintln!(
                        "[workspace] failed to remove {label} {path:?}: {error}; files retained for cleanup"
                    );
                    false
                }
            }
        }
    }
}

fn lease_id(name: &str) -> Option<Uuid> {
    Uuid::parse_str(name)
        .ok()
        .filter(|id| id.to_string() == name)
}

fn visit_leases(directory: &Path, visit: impl Fn(&str, &Path)) {
    if !ordinary_directory_exists(directory).unwrap_or(false) {
        return;
    }
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            eprintln!("[workspace] failed to list leases at {directory:?}: {error}");
            return;
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                eprintln!("[workspace] failed to read a lease entry: {error}");
                continue;
            }
        };
        if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
            continue;
        }
        if let Some(name) = entry.file_name().to_str() {
            visit(name, &entry.path());
        }
    }
}

impl ProjectsStore {
    pub(super) fn staging_leases_dir(&self) -> PathBuf {
        self.root_dir.join(STAGING_LEASES_DIR)
    }

    pub(crate) fn stage_project(&self) -> Result<StagingDir> {
        let id = Uuid::new_v4();
        self.create_staging_dir(
            id,
            self.staging_dir(&id),
            "failed to create import workspace",
        )
    }

    pub(crate) fn stage_result(&self) -> Result<StagingDir> {
        let id = Uuid::new_v4();
        let path = self.staging_root().join(format!("{RESULT_PREFIX}{id}"));
        self.create_staging_dir(id, path, "failed to create result workspace")
    }

    fn create_staging_dir(
        &self,
        id: Uuid,
        path: PathBuf,
        context: &'static str,
    ) -> Result<StagingDir> {
        ensure_ordinary_directory(&self.staging_root()).context(context)?;
        let directory = self.staging_leases_dir();
        ensure_ordinary_directory(&directory)
            .with_context(|| format!("failed to create staging lease directory {directory:?}"))?;
        let lease_path = directory.join(path.file_name().context("Invalid staging lease name.")?);
        let lease = tempfile::NamedTempFile::new_in(&directory)
            .context("failed to create staging lease")?;
        lease
            .as_file()
            .try_lock()
            .context("failed to lock staging lease")?;
        let file = lease
            .persist_noclobber(&lease_path)
            .map_err(|failure| failure.error)
            .with_context(|| format!("failed to publish staging lease {lease_path:?}"))?;
        if let Err(error) = crate::storage::create_private_dir(&path).context(context) {
            drop(file);
            remove_lease(&lease_path);
            return Err(error);
        }
        Ok(StagingDir {
            id,
            path,
            lease_path,
            lease: Some(file),
            published: false,
        })
    }

    /// Remove abandoned staging and generated-result workspaces. Active
    /// processes hold an exclusive lease, so their directories are skipped.
    pub(crate) fn cleanup_staging_workspaces(&self) {
        let staging = self.staging_root();
        if let Err(error) = ordinary_directory_exists(&staging) {
            eprintln!("[workspace] skipped staging cleanup for {staging:?}: {error}");
            return;
        }
        visit_leases(&self.staging_leases_dir(), |name, lease_path| {
            if lease_id(name.strip_prefix(RESULT_PREFIX).unwrap_or(name)).is_some() {
                self.cleanup_leased_staging_workspace(&staging.join(name), lease_path);
            }
        });
    }

    pub(crate) fn cleanup_temporary_leases(&self) {
        visit_leases(&self.temporary_leases_dir(), |name, lease_path| {
            let Some(id) = lease_id(name) else {
                return;
            };
            let project = self.project_dir(&id);
            let absent = || matches!(fs::symlink_metadata(&project), Err(e) if e.kind() == std::io::ErrorKind::NotFound);
            if !absent() {
                return;
            }
            let Some(lease) = try_lock_lease(lease_path) else {
                return;
            };
            // A publisher may have renamed its project into place before we locked the marker.
            if absent() {
                drop(lease);
                remove_lease(lease_path);
            }
        });
    }

    fn cleanup_leased_staging_workspace(&self, path: &Path, lease_path: &Path) {
        let Some(lease) = try_lock_lease(lease_path) else {
            return;
        };
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_dir() => {
                if remove_workspace_directory(path, "abandoned staging workspace") {
                    drop(lease);
                    remove_lease(lease_path);
                }
                // A failed cleanup leaves the unlocked lease marker so the
                // next sweep can retry.
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                drop(lease);
                remove_lease(lease_path);
            }
            Err(error) => {
                eprintln!("[workspace] failed to inspect staging workspace {path:?}: {error}");
            }
        }
    }
}

fn try_lock_lease(lease_path: &Path) -> Option<File> {
    let mut options = fs::OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let lease = match options.open(lease_path) {
        Ok(lease) => lease,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => {
            eprintln!("[workspace] failed to open lease {lease_path:?}: {error}");
            return None;
        }
    };
    if !lease.metadata().is_ok_and(|metadata| metadata.is_file()) {
        return None;
    }
    match lease.try_lock() {
        Ok(()) => Some(lease),
        Err(fs::TryLockError::WouldBlock) => None,
        Err(fs::TryLockError::Error(error)) => {
            eprintln!("[workspace] failed to lock lease {lease_path:?}: {error}");
            None
        }
    }
}

#[cfg(all(test, feature = "test-support"))]
#[test]
fn failed_workspace_drop_leaves_a_retryable_lease_for_both_kinds_of_staging() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    for workspace in [
        store.stage_project().unwrap(),
        store.stage_result().unwrap(),
    ] {
        let path = workspace.path().to_owned();
        let marker = workspace.lease_path.clone();
        store.cleanup_staging_workspaces();
        assert!(path.is_dir());
        assert!(marker.is_file());

        let fault = fail_workspace_removal_for(&path);
        drop(workspace);
        assert!(path.is_dir());
        assert!(marker.is_file());
        drop(fault);
        store.cleanup_staging_workspaces();
        assert!(!path.exists());
        assert!(!marker.exists());
    }
}
