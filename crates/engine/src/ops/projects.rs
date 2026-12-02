use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use anyhow::Context;
use chrono::Utc;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    error::AppError,
    jobs::JobContext,
    models::{ProjectMeta, ProjectSummary},
    project_io::read_project_schema_columns,
    storage::{save_column_metrics, save_flags},
    store::ProjectsStore,
};

use sha2::{Digest, Sha256};

use super::query::cache_remove_project;
mod load;
mod parse;
mod profile;
mod temporary;

pub use load::{load_column_kinds_with_job, load_project, load_project_with_job};
use profile::save_import_profile;
pub use temporary::is_temporary_project;

/// Fixed-size streaming buffer. The whole source is never held in memory just
/// to compute the hash.
const HASH_BUFFER_SIZE: usize = 64 * 1024;
/// Name of the copied source inside the staging directory. The parsers read
/// these bytes, so the hash and the parsed content are the same snapshot.
const STAGED_SOURCE_FILE: &str = "source";

/// Removes an in-progress staging directory on every exit path, including a
/// panic. It is disarmed only after the completed directory has been renamed
/// into place.
struct StagingDir {
    path: PathBuf,
    keep: bool,
}

impl StagingDir {
    fn create(path: PathBuf) -> Result<Self, AppError> {
        crate::storage::create_private_dir(&path)
            .with_context(|| format!("failed to create staging dir {:?}", path))?;
        Ok(Self { path, keep: true })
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
        if self.keep {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

struct CopiedSource {
    path: PathBuf,
    sha256: String,
    size: u64,
}

/// Copies the source into the staging directory while hashing the same bytes
/// with a fixed-size buffer. The source itself is opened read-only and is
/// never modified or moved.
fn copy_source_and_hash(
    source: &Path,
    destination: &Path,
    job: &JobContext,
) -> Result<CopiedSource, AppError> {
    job.check_cancelled()?;
    let mut input = crate::source_file::open_regular(source)
        .map_err(|e| AppError::Message(format!("Failed to open file: {}", e)))?;
    let before = input
        .metadata()
        .map_err(|e| AppError::Message(format!("Failed to read file metadata: {}", e)))?;

    let mut output = File::create(destination)
        .map_err(|e| AppError::Message(format!("Failed to create temporary import file: {}", e)))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; HASH_BUFFER_SIZE];
    let mut size = 0u64;
    loop {
        job.check_cancelled()?;
        let read = input
            .read(&mut buffer)
            .map_err(|e| AppError::Message(format!("Failed to read file: {}", e)))?;
        if read == 0 {
            break;
        }
        output.write_all(&buffer[..read]).map_err(|e| {
            AppError::Message(format!("Failed to write temporary import file: {}", e))
        })?;
        hasher.update(&buffer[..read]);
        size += read as u64;
        job.report_progress(size, Some(before.len()), Some("Copying source".into()));
    }
    job.check_cancelled()?;
    drop(output);

    // Detect a source that changed between the copy start and end. The parser
    // reads the copied bytes, so a changed source must not be recorded as the
    // imported snapshot.
    let after = fs::metadata(source)
        .map_err(|e| AppError::Message(format!("Failed to read file metadata: {}", e)))?;
    let modified_changed = match (before.modified(), after.modified()) {
        (Ok(before), Ok(after)) => before != after,
        _ => false,
    };
    if before.len() != after.len() || size != before.len() || modified_changed {
        return Err(AppError::Message(
            "Source file changed during import. Try again.".into(),
        ));
    }

    Ok(CopiedSource {
        path: destination.to_path_buf(),
        sha256: format!("{:x}", hasher.finalize()),
        size,
    })
}

#[derive(Debug, Deserialize)]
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
}

/// Lists saved projects ordered by creation time (newest first).
pub fn list_projects(store: &ProjectsStore) -> Result<Vec<ProjectSummary>, AppError> {
    let metas = store.try_all().map_err(AppError::from)?;
    let mut result = Vec::with_capacity(metas.len());
    for meta in metas {
        if is_temporary_project(store, &meta.id) {
            continue;
        }
        result.push(ProjectSummary { meta: meta.clone() });
    }
    result.sort_by_key(|summary| std::cmp::Reverse(summary.meta.created_at));
    Ok(result)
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
    create_project_impl(store, payload, source, job, false)
}

/// Extraction results use the ordinary import/storage/query path. Their owned
/// marker is published with the case, so they never enter the Recent list.
pub(crate) fn create_temporary_project_with_job(
    store: &ProjectsStore,
    payload: CreateProjectPayload,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    create_project_impl(store, &payload, Path::new(&payload.path), job, true)
}

fn create_project_impl(
    store: &ProjectsStore,
    payload: &CreateProjectPayload,
    source: &Path,
    job: &JobContext,
    temporary: bool,
) -> Result<ProjectSummary, AppError> {
    job.check_cancelled()?;
    let source_path = PathBuf::from(&payload.path);
    if !source.exists() {
        return Err(AppError::Message("Selected file no longer exists.".into()));
    }

    let restore_annotations = payload.restore_annotations.unwrap_or(false);
    // The extension decides the parser; a malformed JSON/JSONL file must fail
    // instead of falling back to the CSV reader.
    let extension = source_path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase());
    let source_format = match extension.as_deref() {
        Some("json") => "json",
        Some("jsonl") => "jsonl",
        Some("ndjson") => "ndjson",
        _ => "csv",
    };

    let project_id = Uuid::new_v4();
    fs::create_dir_all(store.staging_root()).context("failed to create import workspace")?;
    let mut staging = StagingDir::create(store.staging_dir(&project_id))?;
    job.report_progress(0, Some(4), Some("Copying source".into()));
    let copied = copy_source_and_hash(source, &staging.path().join(STAGED_SOURCE_FILE), job)?;
    job.check_cancelled()?;

    // Parse the copied snapshot, not the source path, so the hash recorded in
    // metadata always covers the bytes that were actually imported.
    job.report_progress(1, Some(4), Some("Importing data".into()));
    let parquet_path = staging.path().join("data.parquet");
    let options = payload.import_options.clone().unwrap_or_default();
    if source_format == "csv" && restore_annotations && !options.has_headers {
        return Err(AppError::Message(
            "Restoring Trivium annotations requires a header row.".into(),
        ));
    }
    let prepared = if options.recover && matches!(source_format, "jsonl" | "ndjson") {
        crate::import::text_encoding::inspect_source(&copied.path, options.encoding, job)?
    } else {
        crate::import::text_encoding::prepare_source(
            &copied.path,
            &staging.path().join("decoded-source"),
            options.encoding,
            job,
        )?
    };
    // A transcoded copy is UTF-8 regardless of the source selection. Raw
    // recoverable JSONL is instead decoded independently at each safe line.
    let mut parser_options = options.clone();
    if prepared.decoded {
        parser_options.encoding = crate::import::options::TextEncoding::Utf8;
    }
    let diagnostics = crate::import::diagnostics::IssueSink::create(
        &staging.path().join(crate::import::diagnostics::ISSUES_FILE),
    )?;
    let mut imported = parse::import_batches(
        &prepared.path,
        &parquet_path,
        parse::ParseOptions {
            format: source_format,
            delimiter: payload.delimiter.as_deref(),
            restore_annotations,
            options: &parser_options,
            diagnostics: Some(diagnostics.clone()),
        },
        job,
    )?;
    diagnostics.finish(imported.report.issue_count)?;
    imported.report.full_diagnostics = Some(true);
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
    imported.report.recover = Some(options.recover);
    imported.report.restore_annotations = Some(source_format == "csv" && restore_annotations);
    imported.report.encoding = prepared.encoding;
    imported.report.bom = prepared.bom;
    if prepared.decoded {
        fs::remove_file(&prepared.path)
            .map_err(|e| AppError::Message(format!("Failed to remove decoded import file: {e}")))?;
    }
    job.check_cancelled()?;

    let metadata = ProjectMeta {
        id: project_id,
        name: source_path
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "Imported Project".to_string()),
        description: payload.description.clone(),
        created_at: Utc::now(),
        total_records: imported.total_records,
        flagged_records: imported
            .flags
            .values()
            .filter(|entry| entry.is_flagged())
            .count(),
        source_sha256: Some(copied.sha256),
        source_file_name: source_path
            .file_name()
            .map(|name| name.to_string_lossy().to_string()),
        source_format: Some(source_format.to_string()),
        source_size: Some(copied.size),
        source_path: Some(
            if temporary {
                temporary::source_path(store, &project_id)?
            } else {
                fs::canonicalize(source).unwrap_or_else(|_| source.to_owned())
            }
            .to_string_lossy()
            .to_string(),
        ),
        import_report: Some(imported.report),
        hidden_columns: Vec::new(),
        storage_version: crate::project_io::PROJECT_STORAGE_VERSION,
        columns: imported.columns,
    };

    // Registration creates the staged database. Subsequent settings and
    // annotation operations require it to exist, including before publication.
    crate::storage::insert_project_meta(staging.path(), &metadata).map_err(AppError::from)?;

    if let Some(column_max_chars) = &imported.column_max_chars {
        save_column_metrics(staging.path(), column_max_chars).map_err(AppError::from)?;
    }

    let schema = read_project_schema_columns(&parquet_path).map_err(AppError::from)?;
    save_import_profile(
        staging.path(),
        metadata.total_records,
        &schema,
        imported.column_kinds,
        imported.column_max_chars.unwrap_or_default(),
    )?;

    let database_path = crate::storage::project_database_path(staging.path());
    if !imported.flags.is_empty() {
        save_flags(&database_path, &imported.flags).map_err(AppError::from)?;
    }

    // Ordinary imports discard the copied source. Temporary extraction cases
    // keep their generated CSV and marker inside the atomic publication.
    if temporary {
        temporary::retain_source(staging.path(), &copied.path)?;
    } else {
        fs::remove_file(&copied.path).map_err(|e| {
            AppError::Message(format!("Failed to remove temporary import file: {}", e))
        })?;
    }

    // Last cancellation point before the project becomes visible. A cancel
    // after this line is not observed; the import completes and is registered.
    job.report_progress(3, Some(4), Some("Creating project".into()));
    job.check_cancelled()?;

    let project_dir = store.project_dir(&project_id);
    if project_dir.exists() {
        return Err(AppError::Message(format!(
            "Project directory already exists: {:?}",
            project_dir
        )));
    }
    fs::rename(staging.path(), &project_dir)
        .with_context(|| format!("failed to move staged project to {:?}", project_dir))
        .map_err(AppError::from)?;
    staging.disarm();

    Ok(ProjectSummary { meta: metadata })
}

#[derive(Debug, Deserialize)]
pub struct ProjectRequest {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
}

/// Removes a project directory and clears related caches.
pub fn delete_project(store: &ProjectsStore, request: ProjectRequest) -> Result<(), AppError> {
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
    fs::create_dir_all(&trash_root)
        .with_context(|| {
            format!("failed to create deletion workspace {trash_root:?}; saved case was preserved")
        })
        .map_err(AppError::from)?;
    let trash_path = trash_root.join(format!("{}-{}", meta.id, Uuid::new_v4()));
    fs::rename(&project_dir, &trash_path)
        .with_context(|| format!("failed to move case to deletion workspace {trash_path:?}; saved case was preserved"))
        .map_err(AppError::from)?;
    cache_remove_project(&meta.id);

    // Logical deletion committed at the rename. Cleanup errors must not
    // report that a still-visible case exists or restore a partially removed
    // directory. Keep the exact owned trash path for explicit manual cleanup.
    if let Err(error) = fs::remove_dir_all(&trash_path) {
        eprintln!("[projects] case {} was deleted, but cleanup failed at {trash_path:?}: {error}. Remaining files are retained there for manual cleanup.", meta.id);
    }
    Ok(())
}
