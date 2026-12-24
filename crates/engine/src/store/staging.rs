use super::{ensure_ordinary_directory, ordinary_directory_exists, ProjectsStore};
use anyhow::{bail, Context, Result};
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use uuid::Uuid;

const STAGING_LEASES_DIR: &str = ".staging-leases";
const STALE_STAGING_WORKSPACE_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// A locked sidecar outside the workspace lets cleanup distinguish an active
/// process from a crashed one, and keeps Windows publication able to rename
/// the workspace directory while the lease is held.
pub(crate) struct StagingLease {
    path: PathBuf,
    file: Option<File>,
    retain_marker: bool,
}

impl StagingLease {
    fn acquire(directory: &Path, name: &str) -> Result<Self> {
        if name.is_empty() || name.contains(['/', '\\']) || name == "." || name == ".." {
            bail!("Invalid staging lease name.");
        }
        ensure_ordinary_directory(directory)
            .with_context(|| format!("failed to create staging lease directory {directory:?}"))?;
        let path = directory.join(name);
        let lease =
            tempfile::NamedTempFile::new_in(directory).context("failed to create staging lease")?;
        lease
            .as_file()
            .try_lock()
            .context("failed to lock staging lease")?;
        let file = lease
            .persist_noclobber(&path)
            .map_err(|failure| failure.error)
            .with_context(|| format!("failed to publish staging lease {path:?}"))?;
        Ok(Self {
            path,
            file: Some(file),
            retain_marker: true,
        })
    }

    /// Remove the sidecar once the workspace is gone. Leaving it unlocked marks
    /// a failed cleanup for retry on the next sweep.
    pub(crate) fn release(&mut self) {
        self.retain_marker = false;
    }
}

impl Drop for StagingLease {
    fn drop(&mut self) {
        self.file.take();
        if !self.retain_marker {
            remove_staging_lease(&self.path);
        }
    }
}

fn remove_staging_lease(path: &Path) {
    if let Err(error) = fs::remove_file(path) {
        if error.kind() != std::io::ErrorKind::NotFound {
            eprintln!("[workspace] failed to remove staging lease {path:?}: {error}");
        }
    }
}

/// Retry an owned workspace removal once and leave a visible log record if it
/// still cannot be removed, so callers can preserve the path for sweeping.
pub(crate) fn remove_workspace_directory(path: &Path, label: &str) -> bool {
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

fn is_owned_staging_workspace_name(name: &str) -> bool {
    Uuid::parse_str(name).is_ok()
        || name
            .strip_prefix("derived-result-")
            .is_some_and(|id| Uuid::parse_str(id).is_ok())
}

fn is_older_than(metadata: &fs::Metadata, age: Duration) -> bool {
    metadata
        .modified()
        .ok()
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|elapsed| elapsed >= age)
}

impl ProjectsStore {
    pub(super) fn staging_leases_dir(&self) -> PathBuf {
        self.root_dir.join(STAGING_LEASES_DIR)
    }

    pub(crate) fn acquire_staging_lease(&self, name: &str) -> Result<StagingLease> {
        StagingLease::acquire(&self.staging_leases_dir(), name)
    }

    /// Remove abandoned staging and generated-result workspaces. Active
    /// processes hold an exclusive lease, so their directories are skipped.
    /// Legacy workspaces without a lease are only removed after an age gate.
    pub(crate) fn cleanup_staging_workspaces(&self) {
        let staging = self.staging_root();
        match ordinary_directory_exists(&staging) {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                eprintln!("[workspace] skipped staging cleanup for {staging:?}: {error}");
                return;
            }
        }
        let lease_directory = self.staging_leases_dir();
        let leases_exist = match ordinary_directory_exists(&lease_directory) {
            Ok(exists) => exists,
            Err(error) => {
                eprintln!("[workspace] skipped staging cleanup for {staging:?}: {error}");
                return;
            }
        };
        let entries = match fs::read_dir(&staging) {
            Ok(entries) => entries,
            Err(error) => {
                eprintln!("[workspace] failed to list staging workspaces at {staging:?}: {error}");
                return;
            }
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    eprintln!("[workspace] failed to read a staging workspace entry: {error}");
                    continue;
                }
            };
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if !is_owned_staging_workspace_name(name) {
                continue;
            }
            let path = entry.path();
            let metadata = match fs::symlink_metadata(&path) {
                Ok(metadata) if metadata.file_type().is_dir() => metadata,
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    eprintln!("[workspace] failed to inspect staging workspace {path:?}: {error}");
                    continue;
                }
            };
            if leases_exist {
                let lease_path = lease_directory.join(name);
                match fs::symlink_metadata(&lease_path) {
                    Ok(metadata) if metadata.file_type().is_file() => {
                        self.cleanup_leased_staging_workspace(&path, &lease_path);
                        continue;
                    }
                    Ok(_) => {
                        eprintln!(
                            "[workspace] skipped cleanup of staging workspace {path:?}: lease is not a regular file"
                        );
                        continue;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        eprintln!(
                            "[workspace] failed to inspect staging lease {lease_path:?}: {error}"
                        );
                        continue;
                    }
                }
            }
            if is_older_than(&metadata, STALE_STAGING_WORKSPACE_AGE) {
                remove_workspace_directory(&path, "stale staging workspace");
            }
        }
    }

    fn cleanup_leased_staging_workspace(&self, path: &Path, lease_path: &Path) {
        let mut options = fs::OpenOptions::new();
        options.read(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let lease = match options.open(lease_path) {
            Ok(lease) => lease,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(error) => {
                eprintln!("[workspace] failed to open staging lease {lease_path:?}: {error}");
                return;
            }
        };
        if !lease.metadata().is_ok_and(|metadata| metadata.is_file()) {
            return;
        }
        match lease.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return,
            Err(fs::TryLockError::Error(error)) => {
                eprintln!("[workspace] failed to lock staging lease {lease_path:?}: {error}");
                return;
            }
        }
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_dir() => {
                if remove_workspace_directory(path, "abandoned staging workspace") {
                    drop(lease);
                    remove_staging_lease(lease_path);
                }
                // A failed cleanup leaves the unlocked lease marker so the
                // next sweep retries instead of treating it as legacy.
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                drop(lease);
                remove_staging_lease(lease_path);
            }
            Err(error) => {
                eprintln!("[workspace] failed to inspect staging workspace {path:?}: {error}");
            }
        }
    }
}
