//! On-demand full-cell and row fetches.
//!
//! List pages carry truncated previews. The detail dialog and Copy call this
//! operation with a project id and original row id to obtain untruncated
//! values without reading the whole frame.

use std::collections::{HashMap, HashSet};

use polars::prelude::{AnyValue, DataFrame};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::{Cell, ColumnMeta, ProjectMeta};
use crate::project_io::{is_internal_column, read_page_rows_dataframe_with_job, INTERNAL_ORIGINAL};
use crate::store::ProjectsStore;
use crate::value_utils::{build_full_cell_with_datetime_format, original_record_at};

#[derive(Debug, Deserialize)]
pub struct GetCellPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    /// Original row id, not a position in the current query result.
    #[serde(rename = "rowIndex")]
    pub row_index: usize,
    #[serde(rename = "columnId")]
    pub column_id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetRowCellsPayload {
    pub project_id: Uuid,
    /// Original row id, not a position in the current query result.
    pub row_index: usize,
    /// Omit for the full row. Explicit requests may include hidden data columns.
    pub column_ids: Option<Vec<String>>,
}

/// Full cell value. The shape matches the list `Cell` DTO so the frontend can
/// reuse its display/copy rules; `text` is never truncated here.
pub type GetCellResponse = Cell;
pub type GetRowCellsResponse = HashMap<String, Cell>;

/// Reads one cell with its full text.
///
/// Only the requested column and, for JSON, `__original` are projected.
/// Hidden data columns are valid; internal storage columns are not.
pub fn get_cell(
    store: &ProjectsStore,
    payload: GetCellPayload,
) -> Result<GetCellResponse, AppError> {
    get_cell_with_job(store, payload, &JobContext::none())
}

pub fn get_cell_with_job(
    store: &ProjectsStore,
    payload: GetCellPayload,
    job: &JobContext,
) -> Result<GetCellResponse, AppError> {
    job.check_cancelled()?;
    let meta = project_meta(store, payload.project_id)?;
    get_cell_with_meta(store, &meta, payload.row_index, &payload.column_id, job)
}

pub(super) fn get_cell_with_meta(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    row_index: usize,
    column_id: &str,
    job: &JobContext,
) -> Result<GetCellResponse, AppError> {
    if is_internal_column(column_id) {
        return Err(AppError::Message("Column not found.".into()));
    }
    let column = meta
        .columns
        .iter()
        .find(|column| column.id == column_id)
        .ok_or_else(|| AppError::Message("Column not found.".into()))?;
    let row = read_cell_row(store, meta, row_index, vec![column.id.clone()], job)?;
    let original = cell_row_original(&row);
    let cell = full_cell(&row, original.as_ref(), column, meta)?;
    job.check_cancelled()?;
    Ok(cell)
}

pub fn get_row_cells(
    store: &ProjectsStore,
    payload: GetRowCellsPayload,
) -> Result<GetRowCellsResponse, AppError> {
    get_row_cells_with_job(store, payload, &JobContext::none())
}

/// Reads the requested data cells in one projection and interprets the original record once.
pub fn get_row_cells_with_job(
    store: &ProjectsStore,
    payload: GetRowCellsPayload,
    job: &JobContext,
) -> Result<GetRowCellsResponse, AppError> {
    job.check_cancelled()?;
    let meta = project_meta(store, payload.project_id)?;
    let requested = payload
        .column_ids
        .as_ref()
        .map(|columns| columns.iter().map(String::as_str).collect::<HashSet<_>>());
    let columns: Vec<_> = meta
        .columns
        .iter()
        .filter(|column| {
            !is_internal_column(&column.id)
                && requested
                    .as_ref()
                    .is_none_or(|ids| ids.contains(column.id.as_str()))
        })
        .collect();
    if requested
        .as_ref()
        .is_some_and(|ids| ids.is_empty() || ids.len() != columns.len())
    {
        return Err(AppError::Message(
            "Choose valid data columns for the row.".into(),
        ));
    }
    let projection = columns.iter().map(|column| column.id.clone()).collect();
    let row = read_cell_row(store, &meta, payload.row_index, projection, job)?;
    let original = cell_row_original(&row);
    let mut cells = HashMap::with_capacity(columns.len());
    for column in columns {
        job.check_cancelled()?;
        cells.insert(
            column.id.clone(),
            full_cell(&row, original.as_ref(), column, &meta)?,
        );
    }
    job.check_cancelled()?;
    Ok(cells)
}

fn project_meta(store: &ProjectsStore, project_id: Uuid) -> Result<ProjectMeta, AppError> {
    store
        .try_find(&project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))
}

fn read_cell_row(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    row_index: usize,
    mut projection: Vec<String>,
    job: &JobContext,
) -> Result<DataFrame, AppError> {
    let parquet_path = store.project_dir(&meta.id).join("data.parquet");
    if !parquet_path.exists() {
        return Err(AppError::Message("Project data file missing.".into()));
    }
    if row_index >= meta.total_records {
        return Err(AppError::Message("Row not found.".into()));
    }
    if meta.source_format.as_deref() != Some("csv") {
        projection.push(INTERNAL_ORIGINAL.to_string());
    }
    let row = read_page_rows_dataframe_with_job(&parquet_path, &projection, &[row_index], job)
        .map_err(AppError::from)?;
    if row.height() != 1 {
        return Err(AppError::Message("Row not found.".into()));
    }
    Ok(row)
}

fn cell_row_original(row: &DataFrame) -> Option<Value> {
    original_record_at(
        row.column(INTERNAL_ORIGINAL)
            .ok()
            .map(|column| column.as_materialized_series()),
        0,
    )
}

fn full_cell(
    row: &DataFrame,
    original: Option<&Value>,
    column: &ColumnMeta,
    meta: &ProjectMeta,
) -> Result<Cell, AppError> {
    let value = row
        .column(&column.id)
        .ok()
        .and_then(|series| series.get(0).ok())
        .unwrap_or(AnyValue::Null);
    let format = meta.datetime_format(&column.id)?;
    Ok(build_full_cell_with_datetime_format(
        &value,
        original,
        &column.source,
        format.as_ref(),
    ))
}
