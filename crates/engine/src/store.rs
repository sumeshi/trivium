use std::{
    collections::HashMap,
    fs::{self, File},
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{anyhow, bail, Result};
use parking_lot::Mutex;
use uuid::Uuid;

use crate::{
    error::AppError,
    models::{ProjectMeta, ProjectWarning},
    ops::row_set::RowSet,
    project_io::project_data_schema,
    source_identity::DataRevision,
    storage::{self, PROJECT_DATABASE},
};

pub(crate) mod lease;
mod staging;
#[cfg(feature = "test-support")]
pub use staging::{fail_workspace_removal_for, WorkspaceRemoveFault};
pub(crate) use staging::{remove_managed_workspace, remove_workspace_directory, StagingDir};

pub(crate) struct TemporaryLease {
    pub _file: File,
    pub origins: Option<Arc<RowOrigins>>,
}

pub(crate) struct ProjectData {
    pub meta: ProjectMeta,
    pub schema: Arc<[String]>,
    pub revision: DataRevision,
    pub db: storage::ProjectDatabase,
}

/// Index by import order, independent of displayed columns, sorting and tab names.
pub(crate) struct RowOrigins {
    sources: Arc<[OriginSource]>,
    rows: OriginRows,
}

/// Preserve the original evidence revision across nested results.
#[derive(Clone)]
pub(crate) struct OriginSource {
    pub project_id: Uuid,
    pub name: String,
    pub revision: DataRevision,
}

#[derive(Clone, Copy)]
pub(crate) struct RowOrigin {
    pub source: u32,
    pub row_index: usize,
}

enum OriginRows {
    Selection(RowSet),
    Mapped(Vec<RowOrigin>),
}

impl RowOrigins {
    pub fn selection(source: &ProjectMeta, revision: &DataRevision, rows: RowSet) -> Self {
        let name = source.source_file_name.as_ref().unwrap_or(&source.name);
        Self {
            sources: Arc::from([OriginSource {
                project_id: source.id,
                name: name.clone(),
                revision: revision.clone(),
            }]),
            rows: OriginRows::Selection(rows),
        }
    }

    pub fn mapped(sources: Vec<OriginSource>, rows: Vec<RowOrigin>) -> Self {
        Self {
            sources: sources.into(),
            rows: OriginRows::Mapped(rows),
        }
    }

    pub fn remap(&self, rows: Vec<RowOrigin>) -> Self {
        Self {
            sources: self.sources.clone(),
            rows: OriginRows::Mapped(rows),
        }
    }

    pub fn row(&self, index: usize) -> Result<RowOrigin> {
        match &self.rows {
            OriginRows::Selection(rows) => (index < rows.len()).then(|| RowOrigin {
                source: 0,
                row_index: rows.at(index),
            }),
            OriginRows::Mapped(rows) => rows.get(index).copied(),
        }
        .ok_or_else(|| anyhow!("Source row unavailable."))
    }

    pub fn resolve(&self, index: usize) -> Result<(RowOrigin, &OriginSource)> {
        let row = self.row(index)?;
        let source = self
            .sources
            .get(row.source as usize)
            .ok_or_else(|| anyhow!("Source log unavailable."))?;
        Ok((row, source))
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

fn ordinary_parent_exists(path: &Path) -> std::io::Result<bool> {
    ordinary_directory_exists(path.parent().expect("managed paths have a parent"))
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

fn desktop_preferences_root(root_dir: &Path) -> Option<PathBuf> {
    let absolute = if root_dir.is_absolute() {
        root_dir.to_path_buf()
    } else {
        std::env::current_dir().ok()?.join(root_dir)
    };
    fn detect(root: &Path) -> Option<PathBuf> {
        let parent = root.parent()?;
        if root.file_name()? == "trivium"
            && matches!(
                parent.file_name()?.to_str()?,
                "com.trivium.app" | "com.trivium.native-tests"
            )
        {
            return Some(parent.to_path_buf());
        }
        None
    }
    detect(&absolute).or_else(|| detect(&fs::canonicalize(&absolute).ok()?))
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
        store.cleanup_staging_workspaces();
        store.cleanup_temporary_leases();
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

    pub fn checked_projects_root(&self) -> Result<PathBuf> {
        let path = self.root_dir.join("projects");
        if !ordinary_directory_exists(&path)? {
            bail!("Project directory is missing: {path:?}");
        }
        Ok(path)
    }

    pub fn try_all(&self) -> Result<Vec<ProjectMeta>> {
        let mut projects = Vec::new();
        let warnings = self.scan_projects(|meta| projects.push(meta))?;
        if let Some(warning) = warnings.first() {
            bail!("{}", warning.message);
        }
        Ok(projects)
    }

    pub(crate) fn scan_projects(
        &self,
        mut visit: impl FnMut(ProjectMeta),
    ) -> Result<Vec<ProjectWarning>> {
        let root = self.checked_projects_root()?;
        self.cleanup_staging_workspaces();
        self.cleanup_temporary_leases();
        let mut warnings = Vec::new();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            match read_saved_case(&entry) {
                Ok(Some(meta)) => visit(meta),
                Ok(None) => (),
                // A concurrent delete moves the whole directory out of projects.
                Err(_) if matches!(entry.path().try_exists(), Ok(false)) => continue,
                Err(error) => warnings.push(ProjectWarning {
                    project_id: entry
                        .file_name()
                        .to_str()
                        .and_then(|name| name.parse().ok()),
                    message: format!(
                        "Cannot read saved case {}. Its files were preserved. {error:#}",
                        entry.path().display()
                    ),
                }),
            }
        }
        Ok(warnings)
    }

    pub fn try_find(&self, id: &Uuid) -> Result<Option<ProjectMeta>> {
        Ok(self.open_project(id)?.map(|(meta, _)| meta))
    }

    pub(crate) fn project_data(&self, id: &Uuid) -> Result<(ProjectMeta, Arc<[String]>), AppError> {
        let data = self.open_project_data(id)?;
        Ok((data.meta, data.schema))
    }

    pub(crate) fn open_table_data(
        &self,
        id: &Uuid,
        expected_formats: Option<&std::collections::BTreeMap<String, String>>,
    ) -> Result<ProjectData, AppError> {
        let data = self.open_project_data(id)?;
        if let Some(expected) = expected_formats {
            if !data.meta.datetime_formats.iter().flatten().eq(expected) {
                return Err(AppError::Conflict(
                    crate::error::messages::DATETIME_FORMATS_CHANGED.into(),
                ));
            }
        }
        Ok(data)
    }

    pub(crate) fn open_project_data(&self, id: &Uuid) -> Result<ProjectData, AppError> {
        let (meta, db) = self
            .open_project(id)
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::NotFound("Project not found.".into()))?;
        let (schema, revision) =
            project_data_schema(&self.project_dir(id).join("data.parquet"), &meta)
                .map_err(AppError::from)?;
        Ok(ProjectData {
            meta,
            schema,
            revision,
            db,
        })
    }

    fn open_project(&self, id: &Uuid) -> Result<Option<(ProjectMeta, storage::ProjectDatabase)>> {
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
