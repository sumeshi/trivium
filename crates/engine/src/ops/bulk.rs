use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub use crate::models::BulkApplied;
use crate::{
    annotation::AnnotationPatch,
    error::{AppError, BulkUndoRejection},
    jobs::JobContext,
    storage::{annotation_version, apply_bulk_patch, undo_bulk_patch, AnnotationVersion},
    store::ProjectsStore,
};

use super::analysis_data::AnalysisSource;
use super::query::{
    hash_row_ids, is_unconditional_page, select_result_rows, spec_token_json, QuerySpec,
    ResultRequest, SelectionMode,
};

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
    /// Binds a later `bulk_update` to the same spec, row set, and annotation version.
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
    request: &ResultRequest<BulkAnnotatePayload>,
    require_selection_in_result: bool,
    job: &JobContext,
) -> Result<BulkTarget, AppError> {
    job.check_cancelled()?;
    let payload = &request.action;
    payload.patch.validate()?;
    payload.spec.validate_filter()?;
    let mut spec = payload.spec.clone();
    let (ids, version) = match payload.target.as_str() {
        "filtered" | "filteredExcept" => {
            let mut resolved = AnalysisSource::open(store, payload.project_id, &payload.spec, job)?;
            resolved.check_result(request.expected_result_token.as_deref())?;
            if payload.target == "filteredExcept" {
                resolved.ids = Arc::new(select_result_rows(
                    payload.row_indices.as_deref().unwrap_or_default(),
                    &resolved.ids,
                    SelectionMode::Exclude,
                    job,
                )?);
            }
            spec.resolve_search_labels(&resolved.meta.columns)?;
            (resolved.ids, resolved.annotation_version)
        }
        "all" | "selection" => {
            let (meta, _) = store.project_data(&payload.project_id)?;
            let total = meta.total_records;
            let ids = if payload.target == "all" {
                (0..total).collect()
            } else {
                let mut ids = payload.row_indices.clone().unwrap_or_default();
                ids.sort_unstable();
                ids.dedup();
                if let Some(index) = ids.last().filter(|&&index| index >= total) {
                    return Err(AppError::Message(format!(
                        "Row index out of range: {index}."
                    )));
                }
                ids
            };
            // A table selection still has to belong to the investigation.
            // Its membership is independent of display order. The CLI's
            // explicit row IDs retain their separate source-row semantics.
            let mut membership = spec.clone();
            membership.sort_key = None;
            let version = if require_selection_in_result
                && payload.target == "selection"
                && !ids.is_empty()
                && !is_unconditional_page(&membership)
            {
                let resolved = AnalysisSource::open(store, payload.project_id, &membership, job)?;
                select_result_rows(&ids, &resolved.ids, SelectionMode::Include, job)?;
                resolved.annotation_version
            } else {
                annotation_version(&store.project_dir(&payload.project_id))
                    .map_err(AppError::from)?
            };
            (Arc::new(ids), version)
        }
        _ => return Err(AppError::Message("Unknown bulk target.".into())),
    };
    let mut hash = Sha256::new();
    hash.update(payload.project_id.as_bytes());
    hash.update(payload.target.as_bytes());
    hash.update(spec_token_json(&spec).as_bytes());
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
    request: ResultRequest<BulkAnnotatePayload>,
    require_selection_in_result: bool,
    job: &JobContext,
) -> Result<BulkCount, AppError> {
    let target = resolve_bulk_target(store, &request, require_selection_in_result, job)?;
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
    request: ResultRequest<BulkAnnotatePayload>,
    require_selection_in_result: bool,
    job: &JobContext,
) -> Result<BulkApplied, AppError> {
    let target = resolve_bulk_target(store, &request, require_selection_in_result, job)?;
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
