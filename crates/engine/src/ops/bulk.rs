use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub use crate::models::BulkApplied;
use crate::{
    annotation::AnnotationPatch,
    error::AppError,
    jobs::JobContext,
    storage::{apply_bulk_patch, undo_bulk_patch, AnnotationVersion},
    store::ProjectsStore,
};

use super::query::{scope_rows, QuerySpec, ResultRequest};
use super::{
    analysis_data::{AnalysisInput, AnalysisSource, MatchScope},
    row_set::RowSet,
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
}

impl BulkAnnotatePayload {
    pub fn with_preview(self, preview_token: String) -> BulkApplyPayload {
        BulkApplyPayload {
            edit: self,
            preview_token,
        }
    }
}

#[derive(Debug, Clone, Deserialize, ts_rs::TS)]
pub struct BulkApplyPayload {
    #[serde(flatten)]
    pub edit: BulkAnnotatePayload,
    #[serde(rename = "previewToken", deserialize_with = "read_preview_token")]
    pub preview_token: String,
}

fn read_preview_token<'de, D: serde::Deserializer<'de>>(input: D) -> Result<String, D::Error> {
    String::deserialize(input)
        .ok()
        .filter(|token| !token.trim().is_empty())
        .ok_or_else(|| serde::de::Error::custom("previewToken must be a nonempty string"))
}

pub type BulkPreviewRequest = ResultRequest<BulkAnnotatePayload>;
pub type BulkApplyRequest = ResultRequest<BulkApplyPayload>;

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct BulkCount {
    pub count: usize,
    pub annotation_snapshot: AnnotationVersion,
    /// Binds the edit, reviewed result, row set, evidence and annotation versions.
    #[serde(rename = "previewToken")]
    pub preview_token: String,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct BulkUndoPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
}

struct BulkTarget {
    source: AnalysisSource,
    token: String,
}

fn prepare_filtered_rows(
    source: &mut AnalysisSource,
    mut excluded: Vec<usize>,
    job: &JobContext,
) -> Result<(), AppError> {
    let total = source.meta.total_records;
    let count = source.rows.len();
    let dense = total - total / 4;
    if count == total {
        source.rows = RowSet::all(total);
    } else if source.rows.reordered().is_some() && count >= dense {
        // Deduplicate only if duplicates could change the representation.
        if excluded.len() > count - dense {
            excluded.sort_unstable();
            excluded.dedup();
        }
        if excluded.len() <= count - dense {
            source.rows = source.rows.in_source_order(total, job)?;
        }
    }
    if !excluded.is_empty() {
        source.exclude_rows(excluded, job)?;
    }
    Ok(())
}

fn resolve_bulk_target(
    store: &ProjectsStore,
    payload: &mut BulkAnnotatePayload,
    expected: Option<&str>,
    formats: Option<&std::collections::BTreeMap<String, String>>,
    job: &JobContext,
) -> Result<BulkTarget, AppError> {
    job.check_cancelled()?;
    payload.patch.validate()?;
    let ids = scope_rows(&payload.target, payload.row_indices.take(), expected)?;
    let mut hash = Sha256::new();
    hash.update(payload.project_id.as_bytes());
    serde_json::to_writer(
        &mut hash,
        &(&payload.target, &payload.spec, expected, &payload.patch),
    )
    .map_err(anyhow::Error::from)?;
    let spec = std::mem::take(&mut payload.spec);
    let open = || AnalysisInput::open_table(store, payload.project_id, formats, job);
    let source = match payload.target.as_str() {
        "all" => {
            spec.validate_filter()?;
            open()?.resolve(QuerySpec::default(), MatchScope::Table(None))?
        }
        "selection" => open()?.resolve(spec, MatchScope::Selected(expected, ids))?,
        "filtered" | "filteredExcept" => {
            let mut source = open()?.resolve(spec, MatchScope::Table(expected))?;
            if let Some(token) = &source.result_token {
                // Bind display order before discarding it for a compact bulk write.
                hash.update(token);
            }
            if payload.target == "filteredExcept" {
                prepare_filtered_rows(&mut source, ids, job)?;
            }
            source
        }
        _ => return Err(AppError::InvalidInput("Unknown bulk target.".into())),
    };
    hash.update(source.revision.identity);
    hash.update(source.annotation_version.to_bytes());
    // Without exclusions the result token already covers every target row.
    let token = if payload.target == "filtered" && source.result_token.is_some() {
        format!("{:x}", hash.finalize())
    } else {
        source.rows.token(hash, job)?
    };
    source.verify_revision()?;
    Ok(BulkTarget { source, token })
}

pub fn bulk_preview(
    store: &ProjectsStore,
    payload: BulkAnnotatePayload,
) -> Result<BulkCount, AppError> {
    bulk_preview_with_job(store, payload, &JobContext::none())
}

pub fn bulk_preview_with_job(
    store: &ProjectsStore,
    payload: impl Into<BulkPreviewRequest>,
    job: &JobContext,
) -> Result<BulkCount, AppError> {
    let mut request = payload.into();
    let target = resolve_bulk_target(
        store,
        &mut request.action,
        request.expected_result_token.as_deref(),
        request.table_formats.as_ref(),
        job,
    )?;
    Ok(BulkCount {
        count: target.source.rows.len(),
        annotation_snapshot: target.source.annotation_version,
        preview_token: target.token,
    })
}

pub fn bulk_update(
    store: &ProjectsStore,
    payload: BulkApplyPayload,
) -> Result<BulkApplied, AppError> {
    bulk_update_with_job(store, payload, &JobContext::none())
}

pub fn bulk_update_with_job(
    store: &ProjectsStore,
    payload: impl Into<BulkApplyRequest>,
    job: &JobContext,
) -> Result<BulkApplied, AppError> {
    let request = payload.into();
    let BulkApplyPayload {
        mut edit,
        preview_token,
    } = request.action;
    let target = resolve_bulk_target(
        store,
        &mut edit,
        request.expected_result_token.as_deref(),
        request.table_formats.as_ref(),
        job,
    )?;
    if preview_token != target.token {
        return Err(AppError::StalePreview(
            crate::error::messages::PREVIEW_TARGET_CHANGED,
        ));
    }
    job.check_cancelled()?;
    let mut source = target.source;
    if edit.target == "filtered" {
        // With no exclusions the preview needs only the cached count and token.
        prepare_filtered_rows(&mut source, Vec::new(), job)?;
    }
    apply_bulk_patch(
        &store.database_path(&edit.project_id),
        source.rows,
        &edit.patch,
        source.annotation_version,
        job,
        &source.revision,
    )
    .map_err(AppError::from)
}

pub fn bulk_undo(store: &ProjectsStore, payload: BulkUndoPayload) -> Result<BulkApplied, AppError> {
    bulk_undo_with_job(store, payload, None, &JobContext::none())
}

pub fn bulk_undo_with_job(
    store: &ProjectsStore,
    payload: BulkUndoPayload,
    expected: Option<AnnotationVersion>,
    job: &JobContext,
) -> Result<BulkApplied, AppError> {
    job.check_cancelled()?;
    let mut project = store.open_project_data(&payload.project_id)?;
    undo_bulk_patch(&mut project.db, &project.revision, expected, job).map_err(AppError::from)
}
