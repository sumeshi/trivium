use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{anyhow, bail, Result};
use parking_lot::Mutex;
use rusqlite::Connection;
use uuid::Uuid;

use crate::{
    error::AppError,
    models::{ProjectMeta, ProjectWarning, RowTarget},
    project_io::project_data_schema,
    storage::{self, PROJECT_DATABASE},
};

mod staging;
pub(crate) use staging::{remove_workspace_directory, StagingLease};

pub(crate) struct TemporaryLease {
    pub _file: File,
    pub origins: Option<Arc<RowOrigins>>,
}

/// Index by import order, independent of displayed columns, sorting and tab names.
pub(crate) struct RowOrigins {
    pub names: HashMap<Uuid, String>,
    labels: Option<Vec<String>>,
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
            labels: None,
            rows: OriginRows::Selection(source.id, rows),
        }
    }

    pub fn mapped_labeled(
        rows: Vec<RowTarget>,
        names: HashMap<Uuid, String>,
        labels: Vec<String>,
    ) -> Self {
        debug_assert_eq!(rows.len(), labels.len());
        Self {
            rows: OriginRows::Mapped(rows),
            names,
            labels: Some(labels),
        }
    }

    pub fn source_name(&self, index: usize) -> Result<String> {
        let target = self.get(index)?;
        if let Some(label) = self.labels.as_ref().and_then(|labels| labels.get(index)) {
            return Ok(label.clone());
        }
        Ok(self
            .names
            .get(&target.project_id)
            .cloned()
            .unwrap_or_else(|| target.project_id.to_string()))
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

    pub(crate) fn project_data(&self, id: &Uuid) -> Result<(ProjectMeta, Arc<[String]>), AppError> {
        let (meta, schema, _) = self.open_project_data(id)?;
        Ok((meta, schema))
    }

    pub(crate) fn open_project_data(
        &self,
        id: &Uuid,
    ) -> Result<(ProjectMeta, Arc<[String]>, Connection), AppError> {
        let (meta, db) = self
            .open_project(id)
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::NotFound("Project not found.".into()))?;
        let schema = project_data_schema(&self.project_dir(id).join("data.parquet"), &meta)
            .map_err(AppError::from)?;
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
