use std::{cmp::Reverse, collections::BinaryHeap};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::analysis::temporal::datetime_value_nanos;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, ProjectMeta};
use crate::project_io::ProjectBatchReader;
use crate::store::ProjectsStore;
use anyhow::Context;

pub use super::rows::AnalysisRowsResponse as SurroundingRowsResponse;
use super::{
    analysis_data::analysis_values,
    cell::get_cell_with_meta,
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
    let (meta, _) = store.project_data(&payload.project_id)?;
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
        page.read_all(store, &meta, &key, job, resolve)
    } else {
        page.read(store, &meta, &key, job, resolve)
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
    let invalid_anchor =
        || AppError::InvalidInput("This row has no valid datetime in the chosen column.".into());
    let format = meta.datetime_format(&field.id)?;
    let anchor = get_cell_with_meta(store, meta, row_index, &field.id, job)?
        .datetime_nanos
        .and_then(|value| value.parse::<i64>().ok())
        .ok_or_else(invalid_anchor)?;
    let window =
        matches!(mode, SurroundMode::Window).then(|| (anchor, count.saturating_mul(1_000_000_000)));
    let limit = usize::try_from(count).unwrap_or(usize::MAX);
    let anchor_key = (anchor, row_index);
    let mut before = BinaryHeap::<Reverse<(i64, usize)>>::new();
    let mut after = BinaryHeap::<(i64, usize)>::new();
    let mut matches = Vec::new();
    let path = store.project_dir(&meta.id).join("data.parquet");
    let mut reader =
        ProjectBatchReader::open(&path, std::slice::from_ref(&field.id)).map_err(AppError::from)?;
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let series = analysis_values(&batch.frame, field)?;
        for index in 0..series.len() {
            if index.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            let value = series.get(index).context("failed to read timestamp")?;
            if let Some(time) = datetime_value_nanos(&value, format.as_ref()) {
                let row = batch.offset + index;
                if let Some((anchor_time, radius)) = window {
                    if time.abs_diff(anchor_time) <= radius {
                        matches.push((time, row));
                    }
                } else if row != row_index {
                    let key = (time, row);
                    if key < anchor_key {
                        keep_largest(&mut before, key, limit);
                    } else {
                        keep_smallest(&mut after, key, limit);
                    }
                }
            }
        }
        job.report_progress(
            (batch.offset + batch.frame.height()) as u64,
            Some(reader.total_rows() as u64),
            Some("Finding nearby events".into()),
        );
    }
    if window.is_some() {
        let mut order = cancellable_order(
            matches.len(),
            |a, b| matches[a].cmp(&matches[b]),
            || job.check_cancelled(),
        )?;
        for i in &mut order {
            *i = matches[*i].1;
        }
        return Ok(order);
    }
    let mut rows: Vec<_> = before.into_iter().map(|Reverse(key)| key).collect();
    rows.sort_unstable();
    rows.push(anchor_key);
    let mut tail: Vec<_> = after.into_iter().collect();
    tail.sort_unstable();
    rows.extend(tail);
    Ok(rows.into_iter().map(|(_, row)| row).collect())
}

fn keep_largest(heap: &mut BinaryHeap<Reverse<(i64, usize)>>, key: (i64, usize), limit: usize) {
    if limit == 0 {
        return;
    }
    if heap.len() < limit {
        heap.push(Reverse(key));
    } else if let Some(&Reverse(smallest)) = heap.peek() {
        if key > smallest {
            heap.pop();
            heap.push(Reverse(key));
        }
    }
}

fn keep_smallest(heap: &mut BinaryHeap<(i64, usize)>, key: (i64, usize), limit: usize) {
    if limit == 0 {
        return;
    }
    if heap.len() < limit {
        heap.push(key);
    } else if let Some(&largest) = heap.peek() {
        if key < largest {
            heap.pop();
            heap.push(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neighbor_buffers_keep_only_the_requested_count() {
        let mut before = BinaryHeap::<Reverse<(i64, usize)>>::new();
        let mut after = BinaryHeap::<(i64, usize)>::new();
        for row in (0..100).rev() {
            keep_largest(&mut before, (row as i64, row), 2);
        }
        for row in 100..200 {
            keep_smallest(&mut after, (row as i64, row), 2);
        }
        assert_eq!(before.len(), 2);
        assert_eq!(after.len(), 2);
        let mut before: Vec<_> = before.into_iter().map(|Reverse(key)| key).collect();
        before.sort_unstable();
        assert_eq!(before, [(98, 98), (99, 99)]);
        let mut after: Vec<_> = after.into_iter().collect();
        after.sort_unstable();
        assert_eq!(after, [(100, 100), (101, 101)]);
    }
}
