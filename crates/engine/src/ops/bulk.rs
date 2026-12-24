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
use super::query::{
    hash_row_ids, is_unconditional_page, scope_rows, source_rows, QuerySpec, ResultRequest,
    SelectionMode,
};

#[derive(Debug, Clone, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct BulkAnnotatePayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    /// "selection" | "filtered" | "filteredExcept" | "all"
    #[ts(type = "\"selection\" | \"filtered\" | \"filteredExcept\" | \"all\"")]
    pub target: String,
    /// Included source IDs for "selection" or exclusions for "filteredExcept".
    #[serde(default, rename = "rowIndices")]
    pub row_indices: Option<Vec<usize>>,
    #[serde(flatten)]
    pub spec: QuerySpec,
    #[serde(flatten)]
    pub patch: AnnotationPatch,
    /// Required by bulk_update. The CLI rejects a missing or empty value as
    /// invalid_params before calling the engine.
    #[serde(default, rename = "previewToken")]
    pub preview_token: Option<String>,
}

/// Bulk apply request requires the token returned by `bulk_preview`.
#[derive(Debug, Clone, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct BulkApplyPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    /// "selection" | "filtered" | "filteredExcept" | "all"
    #[ts(type = "\"selection\" | \"filtered\" | \"filteredExcept\" | \"all\"")]
    pub target: String,
    /// Included source IDs for "selection" or exclusions for "filteredExcept".
    #[serde(default, rename = "rowIndices")]
    pub row_indices: Option<Vec<usize>>,
    #[serde(flatten)]
    pub spec: QuerySpec,
    #[serde(flatten)]
    pub patch: AnnotationPatch,
    #[serde(rename = "previewToken", deserialize_with = "read_preview_token")]
    pub preview_token: String,
}

fn read_preview_token<'de, D: serde::Deserializer<'de>>(input: D) -> Result<String, D::Error> {
    String::deserialize(input)
        .ok()
        .filter(|token| !token.trim().is_empty())
        .ok_or_else(|| serde::de::Error::custom("previewToken must be a nonempty string"))
}

impl From<BulkApplyPayload> for BulkAnnotatePayload {
    fn from(payload: BulkApplyPayload) -> Self {
        Self {
            project_id: payload.project_id,
            target: payload.target,
            row_indices: payload.row_indices,
            spec: payload.spec,
            patch: payload.patch,
            preview_token: Some(payload.preview_token),
        }
    }
}

/// CLI bulk preview request with the optional stale-result token.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct BulkPreviewRequest {
    #[serde(flatten)]
    pub payload: BulkAnnotatePayload,
    #[serde(rename = "expectedResultToken")]
    pub expected_result_token: Option<String>,
}

impl From<BulkPreviewRequest> for ResultRequest<BulkAnnotatePayload> {
    fn from(request: BulkPreviewRequest) -> Self {
        Self {
            action: request.payload,
            expected_result_token: request.expected_result_token,
        }
    }
}

/// CLI bulk apply request with required preview token and optional stale-result token.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct BulkApplyRequest {
    #[serde(flatten)]
    pub payload: BulkApplyPayload,
    #[serde(rename = "expectedResultToken")]
    pub expected_result_token: Option<String>,
}

impl From<BulkApplyRequest> for ResultRequest<BulkAnnotatePayload> {
    fn from(request: BulkApplyRequest) -> Self {
        Self {
            action: request.payload.into(),
            expected_result_token: request.expected_result_token,
        }
    }
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct BulkCount {
    pub count: usize,
    /// Binds the edit, reviewed result, row set, and annotation version.
    #[serde(rename = "previewToken")]
    pub preview_token: String,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct BulkUndoPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
}

enum BulkRows {
    Range { total: usize, excluded: Vec<usize> },
    Ids(Arc<Vec<usize>>),
}

impl BulkRows {
    fn len(&self) -> usize {
        match self {
            Self::Range { total, excluded } => total - excluded.len(),
            Self::Ids(ids) => ids.len(),
        }
    }

    fn iter(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        let mut skipped = 0;
        (0..self.len()).map(move |index| match self {
            Self::Range { excluded, .. } => {
                while excluded.get(skipped) == Some(&(index + skipped)) {
                    skipped += 1;
                }
                index + skipped
            }
            Self::Ids(ids) => ids[index],
        })
    }
}

struct BulkTarget {
    rows: BulkRows,
    version: AnnotationVersion,
    token: String,
}

fn resolve_bulk_target(
    store: &ProjectsStore,
    request: &mut ResultRequest<BulkAnnotatePayload>,
    job: &JobContext,
) -> Result<BulkTarget, AppError> {
    job.check_cancelled()?;
    let payload = &mut request.action;
    payload.patch.validate()?;
    let expected = request.expected_result_token.as_deref();
    let ids = scope_rows(&payload.target, payload.row_indices.take(), expected)?;
    let scope = match payload.target.as_str() {
        "filtered" | "filteredExcept"
            if expected.is_none() && is_unconditional_page(&payload.spec) =>
        {
            "all"
        }
        other => other,
    };
    let mut hash = Sha256::new();
    hash.update(payload.project_id.as_bytes());
    serde_json::to_writer(
        &mut hash,
        &(&payload.target, &payload.spec, expected, &payload.patch),
    )
    .map_err(anyhow::Error::from)?;
    let (rows, version) = match scope {
        "all" => {
            payload.spec.validate_filter()?;
            let (meta, _, db) = store.open_project_data(&payload.project_id)?;
            let total = meta.total_records;
            (
                BulkRows::Range {
                    total,
                    excluded: source_rows(ids, total)?,
                },
                annotation_state(&db)?.version,
            )
        }
        "selection" => {
            let source = AnalysisSource::open_selection(
                store,
                payload.project_id,
                std::mem::take(&mut payload.spec),
                ids,
                expected,
                job,
            )?;
            (BulkRows::Ids(source.ids), source.annotation_version)
        }
        "filtered" | "filteredExcept" => {
            let mut resolved = AnalysisSource::open(
                store,
                payload.project_id,
                std::mem::take(&mut payload.spec),
                expected,
                job,
            )?;
            if scope == "filteredExcept" {
                resolved.select_rows(&ids, SelectionMode::Exclude, job)?;
            }
            (BulkRows::Ids(resolved.ids), resolved.annotation_version)
        }
        _ => return Err(AppError::InvalidInput("Unknown bulk target.".into())),
    };
    hash.update(version.to_bytes());
    let token = match &rows {
        BulkRows::Range { total, excluded } => {
            hash.update(b"all");
            hash.update((*total as u64).to_le_bytes());
            hash_row_ids(hash, excluded, job)?
        }
        BulkRows::Ids(ids) => hash_row_ids(hash, ids, job)?,
    };
    Ok(BulkTarget {
        rows,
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
    let mut request = payload.into();
    let target = resolve_bulk_target(store, &mut request, job)?;
    Ok(BulkCount {
        count: target.rows.len(),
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
    let mut request = payload.into();
    let target = resolve_bulk_target(store, &mut request, job)?;
    let payload = request.action;
    if payload.preview_token.as_deref() != Some(target.token.as_str()) {
        return Err(AppError::StalePreview(
            crate::error::messages::PREVIEW_TARGET_CHANGED,
        ));
    }
    job.check_cancelled()?;
    apply_bulk_patch(
        &store.database_path(&payload.project_id),
        target.rows.iter(),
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
