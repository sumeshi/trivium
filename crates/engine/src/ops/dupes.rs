use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::analysis::dupes::DuplicateIndex;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::project_io::ProjectBatchReader;
use crate::store::{ProjectData, ProjectsStore};
use crate::value_utils::{json_kind, CellColumns};

pub use super::rows::AnalysisRowsResponse as DupesResponse;
use super::{
    query::AnalysisIds,
    rows::{AnalysisPage, AnalysisRequest, AnalysisScope},
};

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, ts_rs::TS)]
#[serde(rename_all = "lowercase")]
pub enum DupeMode {
    Duplicates,
    Unique,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct DupesPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub columns: Vec<String>,
    pub mode: DupeMode,
}

/// Paged duplicate-row request used by the CLI.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct DupesRequest {
    #[serde(flatten)]
    pub payload: DupesPayload,
    #[serde(flatten)]
    pub page: AnalysisPage,
}

impl From<DupesRequest> for AnalysisRequest<DupesPayload> {
    fn from(request: DupesRequest) -> Self {
        Self {
            selection: request.payload,
            page: request.page,
        }
    }
}

/// Rows whose key is repeated, or rows whose key appears once. Repeated keys keep every row.
pub fn duplicate_rows(
    store: &ProjectsStore,
    payload: DupesPayload,
) -> Result<DupesResponse, AppError> {
    duplicate_rows_with_job(store, payload, &JobContext::none())
}

pub fn duplicate_rows_with_job(
    store: &ProjectsStore,
    payload: DupesPayload,
    job: &JobContext,
) -> Result<DupesResponse, AppError> {
    duplicate_rows_read(store, payload, AnalysisScope::All, job)
}

pub fn duplicate_rows_page(
    store: &ProjectsStore,
    request: AnalysisRequest<DupesPayload>,
    job: &JobContext,
) -> Result<DupesResponse, AppError> {
    duplicate_rows_read(
        store,
        request.selection,
        AnalysisScope::Page(request.page),
        job,
    )
}

fn duplicate_rows_read(
    store: &ProjectsStore,
    payload: DupesPayload,
    scope: AnalysisScope,
    job: &JobContext,
) -> Result<DupesResponse, AppError> {
    job.check_cancelled()?;
    if payload.columns.is_empty() {
        return Err(AppError::InvalidInput("Select at least one column.".into()));
    }
    let ProjectData { meta, revision, .. } = store.open_project_data(&payload.project_id)?;
    let selected = meta.column_set(&payload.columns)?;
    let fields: Vec<_> = meta
        .columns
        .iter()
        .filter(|field| selected.contains(field.id.as_str()))
        .collect();
    let projection = CellColumns::projection(&meta, fields.iter().copied());
    let resolve = || {
        let mut keys =
            ProjectBatchReader::open(&revision.path, &projection).map_err(AppError::from)?;
        let rows = keys.total_rows();
        let mut index = DuplicateIndex::new(rows)?;
        while let Some(batch) = keys.next_with_job(job) {
            let batch = batch.map_err(AppError::from)?;
            let columns = CellColumns::with_types(
                &batch.frame,
                fields.iter().copied(),
                json_kind::typed_width(&meta),
            )?;
            index.push_batch(&columns, batch.frame.height(), batch.offset, job)?;
            job.report_progress(
                (batch.offset + batch.frame.height()) as u64,
                Some(keys.total_rows() as u64),
                Some("Finding duplicate keys".into()),
            );
        }
        drop(keys);
        job.check_cancelled()?;
        let (count, words) = index.finish(payload.mode == DupeMode::Duplicates, job)?;
        Ok(AnalysisIds::Bitmap { rows, count, words })
    };
    let key = ("dupes", payload.mode, &projection);
    scope.read(store, &meta, &revision, &key, job, resolve)
}
