use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::{anyhow, bail, Context, Result};
use parking_lot::Mutex;
use rusqlite::Connection;
use uuid::Uuid;

use crate::{
    models::{ProjectMeta, ProjectWarning, RowTarget},
    project_io::project_data_schema,
    storage::{self, PROJECT_DATABASE},
};

pub(crate) struct TemporaryLease {
    pub _file: File,
    pub origins: Option<Arc<RowOrigins>>,
}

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

/// Index by import order, independent of displayed columns, sorting and tab names.
pub(crate) struct RowOrigins {
    pub names: HashMap<Uuid, String>,
    rows: OriginRows,
}

enum OriginRows {
    Selection(Uuid, Arc<Vec<usize>>),
    Mapped(Vec<RowTarget>),
}

impl RowOrigins {
    pub fn selection(source: &ProjectMeta, rows: Arc<Vec<usize>>) -> Self {
        let name = source.source_file_name.as_ref().unwrap_or(&source.name);
        Self {
            names: HashMap::from([(source.id, name.clone())]),
            rows: OriginRows::Selection(source.id, rows),
        }
    }

    pub fn mapped(rows: Vec<RowTarget>, names: HashMap<Uuid, String>) -> Self {
        Self {
            rows: OriginRows::Mapped(rows),
            names,
        }
    }

    pub fn get(&self, index: usize) -> Result<RowTarget> {
        match &self.rows {
            OriginRows::Selection(project_id, rows) => {
                rows.get(index).map(|&row_index| RowTarget {
                    project_id: *project_id,
                    row_index,
                })
            }
            OriginRows::Mapped(rows) => rows.get(index).copied(),
        }
        .ok_or_else(|| anyhow!("Source row unavailable."))
    }
}

/// Reject links and non-directories without following the managed entry.
pub fn ordinary_directory_exists(path: &Path) -> std::io::Result<bool> {
    use std::io::{Error, ErrorKind};
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_dir() => Ok(true),
        Ok(_) => Err(Error::new(
            ErrorKind::InvalidInput,
            format!("Managed path is not an ordinary directory: {path:?}"),
        )),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub fn ensure_ordinary_directory(path: &Path) -> std::io::Result<()> {
    if !ordinary_directory_exists(path)? {
        // Managed directories are created private from the start rather than
        // inheriting the process umask.
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(path)?;
        if !ordinary_directory_exists(path)? {
            return Err(std::io::ErrorKind::NotFound.into());
        }
    }
    Ok(())
}

/// Restrict a managed file to its owner on Unix. Atomic replacement writes the
/// temporary file with the process default mode before publication.
pub fn set_private_file_permissions(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

const DESKTOP_PREFERENCE_ENTRIES: [&str; 5] = [
    "theme.json",
    "appearance.json",
    "table-text-size.json",
    "themes",
    "appearance",
];

/// The desktop app stores its workspace at `<app local data>/trivium` and its
/// preferences next to it. Detect that layout from the workspace name and the
/// app-data parent without guessing a preferences root for ordinary CLI stores.
fn desktop_preferences_root(root_dir: &Path) -> Option<PathBuf> {
    if root_dir.file_name()?.to_str()? != "trivium" {
        return None;
    }
    let parent = root_dir
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())?;
    let is_app_data_name = |path: &Path| {
        path.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| matches!(name, "com.trivium.app" | "com.trivium.native-tests"))
    };
    let has_preferences = DESKTOP_PREFERENCE_ENTRIES
        .iter()
        .any(|name| fs::symlink_metadata(parent.join(name)).is_ok());
    let resolved_name = fs::canonicalize(parent)
        .ok()
        .is_some_and(|resolved| is_app_data_name(&resolved));
    (is_app_data_name(parent) || resolved_name || has_preferences).then(|| parent.to_path_buf())
}

/// A workspace contains portable project directories. The SQLite metadata in
/// each directory is authoritative; there is no second mutable registry or
/// process-wide collection of open annotation DBs.
#[derive(Clone)]
pub struct ProjectsStore {
    root_dir: PathBuf,
    preferences_root: Option<PathBuf>,
    pub(crate) selected_output: Option<Arc<crate::export::SelectedOutput>>,
    pub(crate) temporary_leases: Arc<Mutex<HashMap<Uuid, TemporaryLease>>>,
}

impl ProjectsStore {
    pub(crate) fn row_origins(&self, id: &Uuid) -> Option<Arc<RowOrigins>> {
        self.temporary_leases.lock().get(id)?.origins.clone()
    }

    pub(crate) fn attach_origins(&self, id: &Uuid, origins: RowOrigins) -> Result<()> {
        let mut leases = self.temporary_leases.lock();
        let lease = leases
            .get_mut(id)
            .ok_or_else(|| anyhow!("Generated result is unavailable."))?;
        lease.origins = Some(Arc::new(origins));
        Ok(())
    }

    pub fn new(root_dir: PathBuf) -> Result<Self> {
        ensure_ordinary_directory(&root_dir.join("projects"))?;
        let preferences_root = desktop_preferences_root(&root_dir);
        let store = Self {
            root_dir,
            preferences_root,
            selected_output: None,
            temporary_leases: Default::default(),
        };
        // Checked listing validates saved cases when requested. The desktop
        // runs that scan off its window thread; do not repeat it during setup.
        crate::ops::query::clear_result_cache();
        store.cleanup_staging_workspaces();
        Ok(store)
    }

    /// Desktop preferences have a separate root. Desktop workspaces are also
    /// detected automatically; explicit configuration covers custom layouts.
    pub fn with_preferences_root(mut self, root: PathBuf) -> Self {
        self.preferences_root = Some(root);
        self
    }

    /// Restrict this operation's outputs to the selection made before queuing it.
    pub fn with_selected_output(mut self, selection: crate::export::SelectedOutput) -> Self {
        self.selected_output = Some(Arc::new(selection));
        self
    }

    /// Exact managed trees and files that every export must preserve.
    pub(crate) fn managed_output_paths(&self) -> (Vec<PathBuf>, Vec<PathBuf>) {
        let mut directories = vec![
            self.root_dir.join("projects"),
            self.staging_root(),
            self.staging_leases_dir(),
            self.trash_root(),
            self.temporary_leases_dir(),
            self.formats_dir(),
        ];
        let mut files = Vec::new();
        if let Some(root) = &self.preferences_root {
            directories.extend([root.join("themes"), root.join("appearance")]);
            files.extend([
                root.join("theme.json"),
                root.join("appearance.json"),
                root.join("table-text-size.json"),
            ]);
        }
        (directories, files)
    }

    pub(crate) fn checked_projects_root(&self) -> Result<PathBuf> {
        let path = self.root_dir.join("projects");
        if !ordinary_directory_exists(&path)? {
            bail!("Project directory is missing: {path:?}");
        }
        Ok(path)
    }

    /// Original evidence files recorded by readable saved cases, including
    /// temporary results. Damaged case metadata is skipped so it cannot block
    /// unrelated exports.
    pub(crate) fn original_source_paths(&self) -> Result<impl Iterator<Item = PathBuf>> {
        Ok(fs::read_dir(self.checked_projects_root()?)?
            .flatten()
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
            .filter_map(|entry| {
                let (id, path) = storage::read_project_source(&entry.path()).ok()??;
                saved_id_matches(&entry, id).then(|| PathBuf::from(path))
            }))
    }

    pub fn try_all(&self) -> Result<Vec<ProjectMeta>> {
        let (projects, warnings) = self.scan_projects()?;
        if let Some(warning) = warnings.first() {
            bail!("{}", warning.message);
        }
        Ok(projects)
    }

    pub(crate) fn scan_projects(&self) -> Result<(Vec<ProjectMeta>, Vec<ProjectWarning>)> {
        self.cleanup_staging_workspaces();
        let mut projects = Vec::new();
        let mut warnings = Vec::new();
        for entry in fs::read_dir(self.checked_projects_root()?)? {
            let entry = entry?;
            match read_saved_case(&entry) {
                Ok(Some(meta)) => projects.push(meta),
                Ok(None) => (),
                // A concurrent delete moves the whole directory out of projects.
                Err(_) if matches!(entry.path().try_exists(), Ok(false)) => continue,
                Err(error) => warnings.push(ProjectWarning {
                    project_id: entry
                        .file_name()
                        .to_str()
                        .and_then(|name| name.parse().ok()),
                    message: format!(
                        "Cannot read saved case {}: {error:#}. Its files were preserved.",
                        entry.path().display()
                    ),
                }),
            }
        }
        Ok((projects, warnings))
    }

    pub fn try_find(&self, id: &Uuid) -> Result<Option<ProjectMeta>> {
        Ok(self.open_project(id)?.map(|(meta, _)| meta))
    }

    pub(crate) fn project_data(&self, id: &Uuid) -> Result<(ProjectMeta, Arc<[String]>)> {
        let (meta, schema, _) = self.open_project_data(id)?;
        Ok((meta, schema))
    }

    pub(crate) fn open_project_data(
        &self,
        id: &Uuid,
    ) -> Result<(ProjectMeta, Arc<[String]>, Connection)> {
        let (meta, db) = self
            .open_project(id)?
            .ok_or_else(|| anyhow!("Project not found."))?;
        let schema = project_data_schema(&self.project_dir(id).join("data.parquet"), &meta)?;
        Ok((meta, schema, db))
    }

    fn open_project(&self, id: &Uuid) -> Result<Option<(ProjectMeta, Connection)>> {
        let directory = self.project_dir(id);
        if ordinary_directory_exists(&directory)? && !directory.join(PROJECT_DATABASE).exists() {
            bail!("Unsupported saved case {directory:?}: project.sqlite is required; files were preserved");
        }
        let project = storage::open_project_meta(&directory)?;
        if project.as_ref().is_some_and(|(meta, _)| meta.id != *id) {
            bail!("Saved case metadata ID does not match project {id}; files were preserved");
        }
        Ok(project)
    }

    pub fn insert(&self, meta: ProjectMeta) -> Result<()> {
        storage::insert_project_meta(&self.project_dir(&meta.id), &meta)
    }

    pub fn remove(&self, id: &Uuid) -> Result<()> {
        storage::remove_project_meta(&self.project_dir(id))
    }

    pub fn project_dir(&self, id: &Uuid) -> PathBuf {
        self.root_dir.join("projects").join(id.to_string())
    }
    /// Global named pattern definitions owned by this application workspace.
    pub fn formats_dir(&self) -> PathBuf {
        self.root_dir.join("formats")
    }
    pub fn database_path(&self, id: &Uuid) -> PathBuf {
        storage::project_database_path(&self.project_dir(id))
    }
    pub fn staging_root(&self) -> PathBuf {
        self.root_dir.join(".staging")
    }
    /// Owned deletion workspace, excluded from saved-case discovery.
    pub fn trash_root(&self) -> PathBuf {
        self.root_dir.join(".trash")
    }
    pub fn staging_dir(&self, id: &Uuid) -> PathBuf {
        self.staging_root().join(id.to_string())
    }

    pub(crate) fn temporary_leases_dir(&self) -> PathBuf {
        self.root_dir.join(".temporary-leases")
    }

    fn staging_leases_dir(&self) -> PathBuf {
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

fn saved_id_matches(entry: &fs::DirEntry, id: Uuid) -> bool {
    entry.file_name().to_str() == Some(id.to_string().as_str())
}

fn read_saved_case(entry: &fs::DirEntry) -> Result<Option<ProjectMeta>> {
    if !entry.file_type()?.is_dir() {
        return Ok(None);
    }
    let directory = entry.path();
    if !directory.join(PROJECT_DATABASE).try_exists()? {
        bail!("project.sqlite is required");
    }
    let metadata = storage::read_project_meta(&directory)?;
    if let Some(meta) = &metadata {
        if !saved_id_matches(entry, meta.id) {
            bail!("metadata ID does not match its directory");
        }
    } else if directory.try_exists()? && !storage::project_was_registered(&directory)? {
        bail!("project.sqlite contains no registered metadata");
    }
    Ok(metadata)
}
