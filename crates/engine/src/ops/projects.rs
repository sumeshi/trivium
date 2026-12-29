use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

use anyhow::Context;
use chrono::Utc;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    error::AppError,
    jobs::JobContext,
    models::{ProjectListing, ProjectMeta, ProjectSummary, ProjectWarning, RecentMeta},
    project_io::project_data_schema,
    store::{ProjectsStore, StagingLease},
};

use super::{derived_csv::GeneratedColumns, query::cache_remove_project};
pub mod datetime_format;
mod load;
mod parse;
mod profile;
mod source;
mod temporary;
#[cfg(feature = "test-support")]
mod test_support;

pub use load::{load_log_schema_with_job, load_project, load_project_with_job};
pub(super) use profile::cached_column_kind;
use profile::save_import_profile;
pub use temporary::{discard_owned_results, is_temporary_project};
#[cfg(feature = "test-support")]
pub use test_support::{arm_delete_fault, DeleteFault, DeleteFaultGuard};

pub(super) fn release_temporary_lease(store: &ProjectsStore, id: &Uuid) {
    temporary::release(store, id);
}

/// Removes an in-progress staging directory on every exit path, including a
/// panic. It is disarmed only after the completed directory has been renamed
/// into place.
struct StagingDir {
    id: Uuid,
    path: PathBuf,
    keep: bool,
    lease: StagingLease,
}

impl StagingDir {
    fn create(store: &ProjectsStore) -> Result<Self, AppError> {
        crate::store::ensure_ordinary_directory(&store.staging_root())
            .context("failed to create import workspace")?;
        let id = Uuid::new_v4();
        let name = id.to_string();
        let path = store.staging_dir(&id);
        let mut lease = store.acquire_staging_lease(&name)?;
        if let Err(error) = crate::storage::create_private_dir(&path)
            .with_context(|| format!("failed to create staging dir {:?}", path))
        {
            lease.release();
            return Err(error.into());
        }
        Ok(Self {
            id,
            path,
            keep: true,
            lease,
        })
    }

    fn path(&self) -> &Path {
        &self.path
    }

    fn disarm(&mut self) {
        self.keep = false;
    }
}

impl Drop for StagingDir {
    fn drop(&mut self) {
        if !self.keep || crate::store::remove_workspace_directory(&self.path, "staging workspace") {
            self.lease.release();
        }
    }
}

#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct CreateProjectPayload {
    pub path: String,
    pub description: Option<String>,
    #[serde(default)]
    pub delimiter: Option<String>,
    /// Only an explicit Trivium export re-import lifts `trivium-*` columns into
    /// annotations. The columns themselves stay in the data either way.
    #[serde(default)]
    pub restore_annotations: Option<bool>,
    #[serde(default, rename = "importOptions")]
    pub import_options: Option<crate::import::options::ImportOptions>,
    /// Optional snapshot token from `preview_import`; when supplied, a file
    /// changed since that preview is rejected before import.
    #[serde(default, rename = "previewToken")]
    pub preview_token: Option<String>,
}

/// Column selection confirmed from `preview_import`.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub schema: String,
    #[serde(default)]
    #[ts(as = "Option<Vec<usize>>", optional)]
    pub exclude: Vec<usize>,
}

/// CLI import request combining source settings with an optional previewed column selection.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct ImportRequest {
    #[serde(flatten)]
    pub payload: CreateProjectPayload,
    #[serde(default, rename = "columnSelection")]
    pub column_selection: Option<Selection>,
}

/// Lists saved projects ordered by creation time (newest first).
pub fn list_projects(store: &ProjectsStore) -> Result<ProjectListing, AppError> {
    list_with(store)
}

pub fn list_recent_projects(store: &ProjectsStore) -> Result<ProjectListing<RecentMeta>, AppError> {
    list_with(store)
}

fn list_with<M: From<ProjectMeta>>(store: &ProjectsStore) -> Result<ProjectListing<M>, AppError> {
    let mut projects = Vec::new();
    let mut invalid = Vec::new();
    let mut warnings = store.scan_projects(|meta| {
        if is_temporary_project(store, &meta.id) {
            if let Err(error) = temporary::reap_abandoned(store, meta.id) {
                eprintln!(
                    "[projects] could not clean up temporary result {}: {error:#}",
                    meta.id
                );
            }
            return;
        }
        let directory = store.project_dir(&meta.id);
        match project_data_schema(&directory.join("data.parquet"), &meta) {
            Ok(_) => projects.push((meta.created_at, M::from(meta))),
            Err(_) if matches!(directory.try_exists(), Ok(false)) => (),
            Err(error) => invalid.push(ProjectWarning {
                project_id: Some(meta.id),
                message: format!(
                    "Cannot verify saved case {}.{} Its files were preserved. {error:#}",
                    directory.display(),
                    meta.creator_hint()
                ),
            }),
        }
    })?;
    warnings.extend(invalid);
    projects.sort_by_key(|(created_at, _)| std::cmp::Reverse(*created_at));
    Ok(ProjectListing {
        projects: projects
            .into_iter()
            .map(|(_, meta)| ProjectSummary { meta })
            .collect(),
        warnings,
    })
}

/// Creates a new project from a CSV, JSON, JSONL, or NDJSON file and persists
/// metadata plus optional flags.
pub fn create_project(
    store: &ProjectsStore,
    payload: CreateProjectPayload,
) -> Result<ProjectSummary, AppError> {
    create_project_with_job(store, payload, &JobContext::none())
}

/// [`create_project`] with cancellation checkpoints and progress reporting.
///
/// CSV import checks cancellation at every batch boundary. JSON/JSONL uses two
/// passes: pass 1 collects the column set and pass 2 writes bounded batches,
/// both observing cancellation.
pub fn create_project_with_job(
    store: &ProjectsStore,
    payload: CreateProjectPayload,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    create_project_from_path_with_job(store, &payload, Path::new(&payload.path), job)
}

/// Read the approved source while retaining the selected filename for parser selection and display.
pub fn create_project_from_path_with_job(
    store: &ProjectsStore,
    payload: &CreateProjectPayload,
    source: &Path,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    job.check_cancelled()?;
    if !source.exists() {
        return Err(AppError::InvalidImportSource(
            "Selected file no longer exists.".into(),
        ));
    }
    let staging = StagingDir::create(store)?;
    job.report_progress(0, Some(4), Some("Copying source".into()));
    let staged = source::stage(
        staging.path().join("source"),
        source::Origin::Selected {
            path: source,
            preview_token: payload.preview_token.as_deref(),
        },
        job,
    )?;
    import_staged(store, payload, job, staging, staged, None)
}

/// Write directly to the private case. The display name never selects a filesystem path.
pub(super) fn create_temporary_project_with_job<'a>(
    store: &ProjectsStore,
    payload: CreateProjectPayload,
    job: &JobContext,
    write: impl FnOnce(&mut BufWriter<File>) -> Result<GeneratedColumns<'a>, AppError>,
) -> Result<ProjectSummary, AppError> {
    job.check_cancelled()?;
    let staging = StagingDir::create(store)?;
    let format = crate::import::source_format(Path::new(&payload.path));
    let path = staging.path().join(temporary::source_name(format));
    let mut file =
        BufWriter::new(File::create_new(&path).context("failed to create result source")?);
    let columns = write(&mut file)?;
    file.flush().context("failed to flush result source")?;
    drop(file);
    let staged = source::stage(path, source::Origin::Generated, job)?;
    import_staged(store, &payload, job, staging, staged, Some(columns))
}

fn import_staged(
    store: &ProjectsStore,
    payload: &CreateProjectPayload,
    job: &JobContext,
    mut staging: StagingDir,
    staged: source::StagedSource,
    columns: Option<GeneratedColumns<'_>>,
) -> Result<ProjectSummary, AppError> {
    job.check_cancelled()?;
    let temporary = columns.is_some();
    let project_id = staging.id;
    let source_path = Path::new(&payload.path);
    let restore_annotations = payload.restore_annotations.unwrap_or(false);
    let source_format = crate::import::source_format(source_path);
    job.report_progress(1, Some(4), Some("Importing data".into()));
    let parquet_path = staging.path().join("data.parquet");
    let options = payload.import_options.clone().unwrap_or_default();
    if source_format == "csv" && restore_annotations && !options.has_headers {
        return Err(AppError::InvalidImportSource(
            "Restoring Trivium annotations requires a header row.".into(),
        ));
    }
    // The JSONL reader decodes original physical lines in both modes so
    // record limits apply before and after decoding.
    let prepared = if matches!(source_format, "jsonl" | "ndjson") {
        crate::import::text_encoding::inspect_source(&staged.path, options.encoding, job)?
    } else {
        crate::import::text_encoding::prepare_source(
            &staged.path,
            &staging.path().join("decoded-source"),
            options.encoding,
            job,
        )?
    };
    let diagnostics = crate::import::diagnostics::IssueSink::create(
        &staging.path().join(crate::import::diagnostics::ISSUES_FILE),
        project_id,
    )?
    .with_previews(options.excluded_columns.is_empty());
    let imported = parse::import_batches(
        &prepared.path,
        &parquet_path,
        parse::ParseOptions {
            project_id,
            format: source_format,
            delimiter: payload.delimiter.as_deref(),
            restore_annotations,
            options: &options,
            diagnostics: Some(diagnostics.clone()),
            columns,
        },
        job,
    );
    // CSV and JSON parsers may wrap a cancelled reader as a parse error.
    job.check_cancelled()?;
    let mut imported = imported?;
    let import_issues_sha256 = diagnostics.finish(imported.report.issue_count)?;
    imported.report.delimiter = if source_format == "csv" {
        Some(
            char::from(
                crate::import::csv::build_delimiter(payload.delimiter.as_deref())?.unwrap_or(b','),
            )
            .to_string(),
        )
    } else {
        None
    };
    imported.report.recover = options.recover;
    imported.report.restore_annotations = source_format == "csv" && restore_annotations;
    imported.report.excluded_column_count =
        (!options.excluded_columns.is_empty()).then_some(options.excluded_columns.len());
    imported.report.encoding = prepared.encoding;
    imported.report.bom = prepared.bom;
    if prepared.decoded {
        fs::remove_file(&prepared.path)
            .map_err(|e| AppError::Message(format!("Failed to remove decoded import file: {e}")))?;
    }
    job.check_cancelled()?;

    let mut metadata = ProjectMeta {
        id: project_id,
        name: source_path
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "Imported Project".to_string()),
        description: payload.description.clone(),
        created_at: Utc::now(),
        total_records: imported.total_records,
        flagged_records: imported.flagged_records,
        source_sha256: Some(staged.sha256),
        source_file_name: source_path
            .file_name()
            .map(|name| name.to_string_lossy().to_string()),
        source_format: Some(source_format.to_string()),
        source_size: Some(staged.size),
        source_path: Some(if temporary {
            source::stored_path(temporary::source_path(store, &project_id, source_format)?)?
        } else {
            staged.snapshot.canonical_path.clone()
        }),
        source_identity: (!temporary).then(|| staged.snapshot.stamp.evidence_id()),
        import_issues_sha256,
        import_report: Some(imported.report),
        created_with_version: crate::version::CURRENT.into(),
        has_json_types: imported.has_json_types,
        columns: imported.columns,
        json_parents: None,
        datetime_formats: imported.datetime_formats,
    };
    metadata.resolve_json_parents();

    crate::storage::insert_project_meta(staging.path(), &metadata).map_err(AppError::from)?;

    let (schema, revision) =
        project_data_schema(&parquet_path, &metadata).map_err(AppError::from)?;
    save_import_profile(
        staging.path(),
        revision.identity,
        metadata.total_records,
        &schema,
        imported.column_kinds,
        imported.column_max_chars,
    )?;

    // Ordinary imports discard the copied source. Temporary result cases
    // keep their generated source and marker inside the atomic publication.
    if temporary {
        temporary::mark(staging.path())?;
    } else {
        fs::remove_file(&staged.path).map_err(|e| {
            AppError::Message(format!("Failed to remove temporary import file: {}", e))
        })?;
    }

    // Last cancellation point before the project becomes visible. A cancel
    // after this line is not observed; the import completes and is registered.
    job.report_progress(3, Some(4), Some("Creating project".into()));
    job.check_cancelled()?;
    staged.snapshot.verify()?;
    drop(staged.snapshot);

    store.checked_projects_root()?;
    let project_dir = store.project_dir(&project_id);
    if project_dir.exists() {
        return Err(AppError::Conflict(format!(
            "Project directory already exists: {:?}",
            project_dir
        )));
    }
    let published = if temporary {
        temporary::publish(store, project_id, staging.path(), &project_dir)
    } else {
        fs::rename(staging.path(), &project_dir).map_err(anyhow::Error::from)
    };
    published
        .with_context(|| format!("failed to move staged project to {:?}", project_dir))
        .map_err(AppError::from)?;
    staging.disarm();

    Ok(ProjectSummary { meta: metadata })
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct ProjectRequest {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
}

pub fn save_project_description(
    store: &ProjectsStore,
    project_id: Uuid,
    expected: Option<&str>,
    description: Option<&str>,
) -> Result<(), AppError> {
    if is_temporary_project(store, &project_id) {
        return Err(AppError::InvalidInput(
            "Temporary descriptions are read-only.".into(),
        ));
    }
    crate::storage::update_description(
        &store.project_dir(&project_id),
        project_id,
        expected,
        description,
    )?;
    Ok(())
}

/// Removes a project directory and clears related caches.
pub fn delete_project(store: &ProjectsStore, request: ProjectRequest) -> Result<(), AppError> {
    store.checked_projects_root()?;
    let Some(meta) = store
        .try_find(&request.project_id)
        .map_err(AppError::from)?
    else {
        return Ok(());
    };
    let project_dir = store.project_dir(&meta.id);
    // The scanned case index follows this atomic directory publication. A
    // failed rename leaves the entire case visible and unchanged. Connections
    // used by try_find have already closed; no database tombstone is written.
    let trash_root = store.trash_root();
    crate::store::ensure_ordinary_directory(&trash_root)
        .with_context(|| {
            format!("failed to create deletion workspace {trash_root:?}; saved case was preserved")
        })
        .map_err(AppError::from)?;
    let trash_path = trash_root.join(format!("{}-{}", meta.id, Uuid::new_v4()));
    #[cfg(feature = "test-support")]
    let renamed = if test_support::take_delete_fault(&trash_root, test_support::DeleteFault::Rename)
    {
        Err(std::io::Error::other("injected deletion rename failure"))
    } else {
        fs::rename(&project_dir, &trash_path)
    };
    #[cfg(not(feature = "test-support"))]
    let renamed = fs::rename(&project_dir, &trash_path);
    renamed
        .with_context(|| format!("failed to move case to deletion workspace {trash_path:?}; saved case was preserved"))
        .map_err(AppError::from)?;
    cache_remove_project(&meta.id);
    super::tags::remove_cached_tags(&store.database_path(&meta.id));
    temporary::release(store, &meta.id);

    // Logical deletion committed at the rename. Cleanup errors must not
    // report that a still-visible case exists or restore a partially removed
    // directory. Keep the exact owned trash path for explicit manual cleanup.
    #[cfg(feature = "test-support")]
    let cleaned =
        if test_support::take_delete_fault(&trash_root, test_support::DeleteFault::Cleanup) {
            Err(std::io::Error::other("injected deletion cleanup failure"))
        } else {
            fs::remove_dir_all(&trash_path)
        };
    #[cfg(not(feature = "test-support"))]
    let cleaned = fs::remove_dir_all(&trash_path);
    if let Err(error) = cleaned {
        eprintln!("[projects] case {} was deleted, but cleanup failed at {trash_path:?}: {error}. Remaining files are retained there for manual cleanup.", meta.id);
    }
    Ok(())
}
