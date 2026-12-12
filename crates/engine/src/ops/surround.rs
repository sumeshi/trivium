use serde::Deserialize;
use uuid::Uuid;

use crate::analysis::{
    infer::{dtype_kind, ColumnKind, KindFlags},
    temporal::datetime_value_nanos,
};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::project_io::{is_internal_column, ProjectBatchReader};
use crate::store::ProjectsStore;

use super::rows::AnalysisRequest;
pub use super::rows::AnalysisRowsResponse as SurroundingRowsResponse;

/// `neighbors` takes `count` parsed rows before and after the anchor in time order.
/// `window` takes parsed rows within `count` seconds of the anchor, inclusive.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SurroundMode {
    Neighbors,
    Window,
}

#[derive(Debug, Deserialize)]
pub struct SurroundingRowsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    #[serde(rename = "rowIndex")]
    pub row_index: usize,
    pub column: String,
    pub mode: SurroundMode,
    pub count: u64,
}

struct TimedRow {
    index: usize,
    nanos: i64,
}

/// Full rows around one anchor, including hidden columns, ordered by `column`.
pub fn surrounding_rows(
    store: &ProjectsStore,
    payload: SurroundingRowsPayload,
) -> Result<SurroundingRowsResponse, AppError> {
    surrounding_rows_with_job(store, payload, &JobContext::none())
}

pub fn surrounding_rows_with_job(
    store: &ProjectsStore,
    payload: SurroundingRowsPayload,
    job: &JobContext,
) -> Result<SurroundingRowsResponse, AppError> {
    surrounding_rows_page(store, payload.into(), job)
}

pub fn surrounding_rows_page(
    store: &ProjectsStore,
    request: AnalysisRequest<SurroundingRowsPayload>,
    job: &JobContext,
) -> Result<SurroundingRowsResponse, AppError> {
    let AnalysisRequest {
        selection: payload,
        page,
    } = request;
    job.check_cancelled()?;
    if is_internal_column(&payload.column) {
        return Err(AppError::Message("Column not found.".into()));
    }
    let (meta, schema) = store.project_data(&payload.project_id)?;
    let project_dir = store.project_dir(&meta.id);
    let parquet_path = project_dir.join("data.parquet");
    if !schema.contains(&payload.column) {
        return Err(AppError::Message("Column not found.".into()));
    }
    let datetime_format = meta.datetime_format(&payload.column)?;
    let mut reader = ProjectBatchReader::open(&parquet_path, std::slice::from_ref(&payload.column))
        .map_err(AppError::from)?;
    if payload.row_index >= reader.total_rows() {
        return Err(AppError::Message("Row not found.".into()));
    }
    let mut timed = Vec::new();
    let mut kind = None;
    let mut inferred = KindFlags::default();
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let series = batch
            .frame
            .column(&payload.column)
            .expect("validated time column");
        kind = datetime_format
            .as_ref()
            .map(|_| ColumnKind::Datetime)
            .or_else(|| dtype_kind(series.dtype()));
        for index in 0..series.len() {
            if index % 1024 == 0 {
                job.check_cancelled()?;
            }
            if let Ok(value) = series.get(index) {
                if kind.is_none() {
                    inferred.observe(&value);
                }
                if let Some(nanos) = datetime_value_nanos(&value, datetime_format.as_ref()) {
                    timed.push(TimedRow {
                        index: batch.offset + index,
                        nanos,
                    });
                }
            }
        }
        job.report_progress(
            (batch.offset + batch.frame.height()) as u64,
            Some(reader.total_rows() as u64),
            Some("Reading surrounding timestamps".into()),
        );
    }
    if kind.unwrap_or_else(|| inferred.finish()) != ColumnKind::Datetime {
        return Err(AppError::Message("Column is not datetime.".into()));
    }
    job.check_cancelled()?;
    timed.sort_unstable_by(|left, right| {
        left.nanos
            .cmp(&right.nanos)
            .then(left.index.cmp(&right.index))
    });
    job.check_cancelled()?;
    let anchor_at = timed
        .iter()
        .position(|row| row.index == payload.row_index)
        .ok_or_else(|| AppError::Message("Anchor row has no datetime.".into()))?;
    let selected = match payload.mode {
        SurroundMode::Neighbors => {
            let count = usize::try_from(payload.count).unwrap_or(usize::MAX);
            let start = anchor_at.saturating_sub(count);
            let end = anchor_at.saturating_add(count).min(timed.len() - 1);
            &timed[start..=end]
        }
        SurroundMode::Window => {
            let anchor = i128::from(timed[anchor_at].nanos);
            let window = i128::from(payload.count) * 1_000_000_000;
            let start = timed.partition_point(|row| i128::from(row.nanos) < anchor - window);
            let end = timed.partition_point(|row| i128::from(row.nanos) <= anchor + window);
            &timed[start..end]
        }
    };
    page.read(
        store,
        &meta,
        selected.len(),
        selected.iter().map(|row| row.index),
        job,
    )
}
