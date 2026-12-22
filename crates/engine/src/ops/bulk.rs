use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub use crate::models::BulkApplied;
use crate::{
    annotation::AnnotationPatch,
    error::{AppError, BulkUndoRejection},
    jobs::JobContext,
    storage::{annotation_state, apply_bulk_patch, undo_bulk_patch, AnnotationVersion},
    store::ProjectsStore,
};

use super::analysis_data::AnalysisSource;
use super::query::{hash_row_ids, scope_rows, QuerySpec, ResultRequest, SelectionMode};

#[derive(Debug, Clone, Deserialize)]
pub struct BulkAnnotatePayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    /// "selection" | "filtered" | "filteredExcept" | "all"
    pub target: String,
    /// Included source IDs for "selection" or exclusions for "filteredExcept".
    #[serde(default, rename = "rowIndices")]
    pub row_indices: Option<Vec<usize>>,
    #[serde(flatten)]
    pub spec: QuerySpec,
    #[serde(flatten)]
    pub patch: AnnotationPatch,
    /// Required by bulk_update.
    #[serde(default, rename = "previewToken")]
    pub preview_token: Option<String>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct BulkCount {
    pub count: usize,
    /// Binds the edit, reviewed result, row set, and annotation version.
    #[serde(rename = "previewToken")]
    pub preview_token: String,
}

#[derive(Debug, Deserialize)]
pub struct BulkUndoPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
}

struct BulkTarget {
    ids: Arc<Vec<usize>>,
    version: AnnotationVersion,
    token: String,
}

fn resolve_bulk_target(
    store: &ProjectsStore,
    request: &mut ResultRequest<BulkAnnotatePayload>,
    require_selection_in_result: bool,
    job: &JobContext,
) -> Result<BulkTarget, AppError> {
    job.check_cancelled()?;
    let payload = &mut request.action;
    payload.patch.validate()?;
    let expected = request.expected_result_token.as_deref();
    let mut ids = scope_rows(&payload.target, payload.row_indices.take(), expected)?;
    let (ids, version) = match payload.target.as_str() {
        "filtered" | "filteredExcept" => {
            let mut resolved = AnalysisSource::open_matching(
                store,
                payload.project_id,
                &mut payload.spec,
                "",
                None,
                job,
            )?;
            resolved.check_result(expected)?;
            if payload.target == "filteredExcept" {
                resolved.select_rows(&ids, SelectionMode::Exclude, job)?;
            }
            (resolved.ids, resolved.annotation_version)
        }
        "all" | "selection" => {
            let selection = if payload.target == "selection"
                && (require_selection_in_result || expected.is_some())
            {
                AnalysisSource::validate_selection(
                    store,
                    payload.project_id,
                    payload.spec.clone(),
                    &ids,
                    expected,
                    job,
                )?
            } else {
                None
            };
            let (total, version) = if let Some(source) = selection {
                (source.meta.total_records, source.annotation_version)
            } else {
                payload.spec.validate_filter()?;
                let (meta, _, db) = store.open_project_data(&payload.project_id)?;
                (meta.total_records, annotation_state(&db)?.version)
            };
            if payload.target == "all" {
                ids = (0..total).collect();
            } else {
                ids.sort_unstable();
                ids.dedup();
                if let Some(index) = ids.last().filter(|&&index| index >= total) {
                    return Err(AppError::Message(format!(
                        "Row index out of range: {index}."
                    )));
                }
            }
            (Arc::new(ids), version)
        }
        _ => return Err(AppError::Message("Unknown bulk target.".into())),
    };
    let mut hash = Sha256::new();
    hash.update(payload.project_id.as_bytes());
    serde_json::to_writer(
        &mut hash,
        &(&payload.target, &payload.spec, expected, &payload.patch),
    )
    .map_err(anyhow::Error::from)?;
    hash.update(version.to_bytes());
    let token = hash_row_ids(hash, &ids, job)?;
    Ok(BulkTarget {
        ids,
        version,
        token,
    })
}

pub fn bulk_preview(
    store: &ProjectsStore,
    payload: BulkAnnotatePayload,
) -> Result<BulkCount, AppError> {
    bulk_preview_with_job(store, payload, &JobContext::none())
}

pub fn bulk_preview_with_job(
    store: &ProjectsStore,
    payload: impl Into<ResultRequest<BulkAnnotatePayload>>,
    job: &JobContext,
) -> Result<BulkCount, AppError> {
    preview(store, payload.into(), false, job)
}

/// Preview a GUI selection against its current filtered result.
pub fn bulk_preview_in_result(
    store: &ProjectsStore,
    payload: impl Into<ResultRequest<BulkAnnotatePayload>>,
    job: &JobContext,
) -> Result<BulkCount, AppError> {
    preview(store, payload.into(), true, job)
}

fn preview(
    store: &ProjectsStore,
    mut request: ResultRequest<BulkAnnotatePayload>,
    require_selection_in_result: bool,
    job: &JobContext,
) -> Result<BulkCount, AppError> {
    let target = resolve_bulk_target(store, &mut request, require_selection_in_result, job)?;
    Ok(BulkCount {
        count: target.ids.len(),
        preview_token: target.token,
    })
}

pub fn bulk_update(
    store: &ProjectsStore,
    payload: BulkAnnotatePayload,
) -> Result<BulkApplied, AppError> {
    bulk_update_with_job(store, payload, &JobContext::none())
}

pub fn bulk_update_with_job(
    store: &ProjectsStore,
    payload: impl Into<ResultRequest<BulkAnnotatePayload>>,
    job: &JobContext,
) -> Result<BulkApplied, AppError> {
    update(store, payload.into(), false, job)
}

/// Require a GUI selection to belong to the same result at update time.
pub fn bulk_update_in_result(
    store: &ProjectsStore,
    payload: impl Into<ResultRequest<BulkAnnotatePayload>>,
    job: &JobContext,
) -> Result<BulkApplied, AppError> {
    update(store, payload.into(), true, job)
}

fn update(
    store: &ProjectsStore,
    mut request: ResultRequest<BulkAnnotatePayload>,
    require_selection_in_result: bool,
    job: &JobContext,
) -> Result<BulkApplied, AppError> {
    let target = resolve_bulk_target(store, &mut request, require_selection_in_result, job)?;
    let payload = request.action;
    if payload.preview_token.as_deref() != Some(target.token.as_str()) {
        return Err(AppError::Message("Target changed; preview again.".into()));
    }
    job.check_cancelled()?;
    apply_bulk_patch(
        &store.database_path(&payload.project_id),
        &target.ids,
        &payload.patch,
        target.version,
        job,
    )
    .map_err(AppError::from)
}

pub fn bulk_undo(store: &ProjectsStore, payload: BulkUndoPayload) -> Result<BulkApplied, AppError> {
    bulk_undo_with_job(store, payload, &JobContext::none())
}

pub fn bulk_undo_with_job(
    store: &ProjectsStore,
    payload: BulkUndoPayload,
    job: &JobContext,
) -> Result<BulkApplied, AppError> {
    job.check_cancelled()?;
    store.project_data(&payload.project_id)?;
    undo_bulk_patch(&store.database_path(&payload.project_id), job).map_err(|error| {
        match error.downcast::<BulkUndoRejection>() {
            Ok(rejection) => AppError::from(rejection),
            Err(error) => AppError::from(error),
        }
    })
}
