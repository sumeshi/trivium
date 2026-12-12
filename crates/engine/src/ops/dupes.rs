use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::analysis::dupes::DuplicateIndex;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::project_io::{is_internal_column, ProjectBatchReader};
use crate::store::ProjectsStore;

use super::rows::AnalysisRequest;
pub use super::rows::AnalysisRowsResponse as DupesResponse;

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum DupeMode {
    Duplicates,
    Unique,
}

#[derive(Debug, Deserialize)]
pub struct DupesPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub columns: Vec<String>,
    pub mode: DupeMode,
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
    duplicate_rows_page(store, payload.into(), job)
}

pub fn duplicate_rows_page(
    store: &ProjectsStore,
    request: AnalysisRequest<DupesPayload>,
    job: &JobContext,
) -> Result<DupesResponse, AppError> {
    let AnalysisRequest {
        selection: payload,
        page,
    } = request;
    job.check_cancelled()?;
    if payload.columns.is_empty()
        || payload
            .columns
            .iter()
            .any(|column| is_internal_column(column))
    {
        return Err(AppError::Message("Column not found.".into()));
    }
    let (meta, schema) = store.project_data(&payload.project_id)?;
    let project_dir = store.project_dir(&meta.id);
    let parquet_path = project_dir.join("data.parquet");
    if payload.columns.iter().any(|name| !schema.contains(name)) {
        return Err(AppError::Message("Column not found.".into()));
    }
    let mut projection = payload.columns;
    projection.sort();
    projection.dedup();
    let mut keys = ProjectBatchReader::open(&parquet_path, &projection).map_err(AppError::from)?;
    let mut index = DuplicateIndex::new(keys.total_rows())?;
    while let Some(batch) = keys.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let columns = projection
            .iter()
            .map(|name| {
                batch
                    .frame
                    .column(name)
                    .expect("validated key column")
                    .as_materialized_series()
            })
            .collect::<Vec<_>>();
        index.push(&columns, batch.offset, job)?;
        job.report_progress(
            (batch.offset + batch.frame.height()) as u64,
            Some(keys.total_rows() as u64),
            Some("Finding duplicate keys".into()),
        );
    }
    drop(keys);
    job.check_cancelled()?;
    let (total, indices) = index.finish(payload.mode == DupeMode::Duplicates);
    page.read(store, &meta, total, indices, job)
}
