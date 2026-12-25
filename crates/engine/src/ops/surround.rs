use std::{cmp::Reverse, collections::BinaryHeap};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::analysis::temporal::datetime_value_nanos;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, ProjectMeta};
use crate::project_io::ProjectBatchReader;
use crate::store::{ProjectData, ProjectsStore};
use anyhow::Context;

pub use super::rows::AnalysisRowsResponse as SurroundingRowsResponse;
use super::{
    analysis_data::analysis_values,
    query::cancellable_order,
    rows::{AnalysisPage, AnalysisRequest},
};

/// `neighbors` takes `count` parsed rows before and after the anchor in time order.
/// `window` takes parsed rows within `count` seconds of the anchor, inclusive.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, ts_rs::TS)]
#[serde(rename_all = "lowercase")]
pub enum SurroundMode {
    Neighbors,
    Window,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct SurroundingRowsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    #[serde(rename = "rowIndex")]
    pub row_index: usize,
    pub column: String,
    pub mode: SurroundMode,
    #[ts(type = "number")]
    pub count: u64,
}

/// Paged surrounding-row request used by the CLI.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct SurroundRequest {
    #[serde(flatten)]
    pub payload: SurroundingRowsPayload,
    #[serde(flatten)]
    pub page: AnalysisPage,
}

impl From<SurroundRequest> for AnalysisRequest<SurroundingRowsPayload> {
    fn from(request: SurroundRequest) -> Self {
        Self {
            selection: request.payload,
            page: request.page,
        }
    }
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
    surrounding_rows_read(store, payload, AnalysisPage::default(), true, job)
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
    surrounding_rows_read(store, payload, page, false, job)
}

fn surrounding_rows_read(
    store: &ProjectsStore,
    payload: SurroundingRowsPayload,
    page: AnalysisPage,
    all: bool,
    job: &JobContext,
) -> Result<SurroundingRowsResponse, AppError> {
    job.check_cancelled()?;
    let ProjectData { meta, revision, .. } = store.open_project_data(&payload.project_id)?;
    let field = meta.require_column(&payload.column)?;
    let key = (
        "surround",
        payload.row_index,
        &field.id,
        payload.mode,
        payload.count,
    );
    let resolve = || {
        let rows = surrounding_indices(
            store,
            &meta,
            field,
            payload.row_index,
            payload.mode,
            payload.count,
            job,
        )?;
        Ok((rows.len(), rows.into_iter()))
    };
    if all {
        page.read_all(store, &meta, &revision, &key, job, resolve)
    } else {
        page.read(store, &meta, &revision, &key, job, resolve)
    }
}

pub(super) fn surrounding_indices(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    field: &ColumnMeta,
    row_index: usize,
    mode: SurroundMode,
    count: u64,
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    if row_index >= meta.total_records {
        return Err(AppError::NotFound("Row not found.".into()));
    }
    let format = meta.datetime_format(&field.id)?;
    let path = store.project_dir(&meta.id).join("data.parquet");
    let mut reader = ProjectBatchReader::open(&path, std::slice::from_ref(&field.id))?;
    // Start at the anchor batch and wrap once so each timestamp is decoded once.
    let mut batch = reader.batch_at_row(row_index, job)?;
    let anchor = datetime_value_nanos(
        &analysis_values(&batch.frame, field)?
            .get(row_index - batch.offset)
            .context("failed to read timestamp")?,
        format.as_ref(),
    )
    .ok_or_else(|| {
        AppError::InvalidInput("This row has no valid datetime in the chosen column.".into())
    })?;
    if matches!(mode, SurroundMode::Neighbors) && count == 0 {
        return Ok(vec![row_index]);
    }
    let anchor_key = (anchor, row_index);
    let radius = count.saturating_mul(1_000_000_000);
    let limit = usize::try_from(count).unwrap_or(usize::MAX);
    let total = reader.total_rows();
    let mut done = 0;
    let mut wrap = 0;
    let mut before = BinaryHeap::new();
    let mut after = BinaryHeap::new();
    let mut matches = Vec::new();
    loop {
        let series = analysis_values(&batch.frame, field)?;
        for index in 0..series.len() {
            if index.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            let row = batch.offset + index;
            if row == row_index {
                matches.push(anchor_key);
                continue;
            }
            let value = series.get(index).context("failed to read timestamp")?;
            let Some(time) = datetime_value_nanos(&value, format.as_ref()) else {
                continue;
            };
            let key = (time, row);
            match mode {
                SurroundMode::Window => {
                    if time.abs_diff(anchor) <= radius {
                        matches.push(key);
                    }
                }
                SurroundMode::Neighbors if limit >= total => matches.push(key),
                SurroundMode::Neighbors if key < anchor_key => {
                    keep_smallest(&mut before, Reverse(key), limit);
                }
                SurroundMode::Neighbors => keep_smallest(&mut after, key, limit),
            }
        }
        done += batch.frame.height();
        job.report_progress(
            done as u64,
            Some(total as u64),
            Some("Finding nearby events".into()),
        );
        if done == total {
            break;
        }
        let next = (batch.offset + batch.frame.height()) % total;
        if next == 0 {
            wrap = matches.len();
        }
        batch = reader.batch_at_row(next, job)?;
    }
    // Preserve the linear sort path for already ordered time windows.
    matches.rotate_left(wrap);
    matches.extend(before.into_iter().map(|Reverse(key)| key));
    matches.extend(after);
    let mut order = cancellable_order(
        matches.len(),
        |a, b| matches[a].cmp(&matches[b]),
        || job.check_cancelled(),
    )?;
    for i in &mut order {
        *i = matches[*i].1;
    }
    Ok(order)
}

fn keep_smallest<T: Ord>(heap: &mut BinaryHeap<T>, key: T, limit: usize) {
    if heap.len() < limit {
        heap.push(key);
    } else if let Some(mut largest) = heap.peek_mut() {
        if key < *largest {
            *largest = key;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neighbor_buffers_keep_only_the_requested_count() {
        let mut before = BinaryHeap::new();
        let mut after = BinaryHeap::new();
        for row in 0..100 {
            keep_smallest(&mut before, Reverse((0, row)), 2);
            keep_smallest(&mut after, (0, 199 - row), 2);
        }
        assert_eq!(
            before.into_sorted_vec(),
            [Reverse((0, 99)), Reverse((0, 98))]
        );
        assert_eq!(after.into_sorted_vec(), [(0, 100), (0, 101)]);
    }
}
