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
    models::{ProjectMeta, ProjectWarning, RowTarget},
    project_io::project_data_schema,
    storage::{self, PROJECT_DATABASE},
};

pub(crate) struct TemporaryLease {
    pub _file: File,
    pub origins: Option<Arc<RowOrigins>>,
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

fn not_ordinary_directory(path: &Path) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!("Managed path is not an ordinary directory: {path:?}"),
    )
}

/// Ensure a managed path is an ordinary directory, creating it when missing.
/// Symlinks and non-directories are rejected instead of followed.
pub fn ensure_ordinary_directory(path: &Path) -> std::io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_dir() => Ok(()),
        Ok(_) => Err(not_ordinary_directory(path)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent)?;
                }
            }
            match fs::create_dir(path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    match fs::symlink_metadata(path) {
                        Ok(metadata) if metadata.file_type().is_dir() => Ok(()),
                        Ok(_) => Err(not_ordinary_directory(path)),
                        Err(error) => Err(error),
                    }
                }
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(error),
    }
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
        let store = Self {
            root_dir,
            preferences_root: None,
            selected_output: None,
            temporary_leases: Default::default(),
        };
        // Checked listing validates saved cases when requested. The desktop
        // runs that scan off its window thread; do not repeat it during setup.
        crate::ops::query::clear_result_cache();
        Ok(store)
    }

    /// Desktop preferences have a separate root. CLI stores do not infer one
    /// from their parent, which can also be an ordinary user output directory.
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

    /// Original evidence files recorded by readable saved cases, including
    /// temporary results. Damaged case metadata is skipped so it cannot block
    /// unrelated exports.
    pub(crate) fn original_source_paths(&self) -> Vec<PathBuf> {
        let Ok(entries) = fs::read_dir(self.root_dir.join("projects")) else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter_map(|entry| read_saved_case(&entry).ok().flatten())
            .filter_map(|meta| meta.source_path)
            .map(PathBuf::from)
            .collect()
    }

    pub fn try_all(&self) -> Result<Vec<ProjectMeta>> {
        let (projects, warnings) = self.scan_projects()?;
        if let Some(warning) = warnings.first() {
            bail!("{}", warning.message);
        }
        Ok(projects)
    }

    pub(crate) fn scan_projects(&self) -> Result<(Vec<ProjectMeta>, Vec<ProjectWarning>)> {
        let mut projects = Vec::new();
        let mut warnings = Vec::new();
        for entry in fs::read_dir(self.root_dir.join("projects"))? {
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
        if directory.exists() && !directory.join(PROJECT_DATABASE).exists() {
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
        if entry.file_name().to_str() != Some(meta.id.to_string().as_str()) {
            bail!("metadata ID does not match its directory");
        }
    } else if directory.try_exists()? && !storage::project_was_registered(&directory)? {
        bail!("project.sqlite contains no registered metadata");
    }
    Ok(metadata)
}
