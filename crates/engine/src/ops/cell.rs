//! On-demand full-cell and row fetches.
//!
//! List pages carry truncated previews. The detail dialog and Copy call this
//! operation with a project id and original row id to obtain untruncated
//! values without reading the whole frame.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use super::query::{ordered_rows, select_result_rows, QuerySpec, SelectionMode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::{Cell, ColumnMeta, ProjectMeta};
use crate::project_io::{
    is_internal_column, read_page_rows_dataframe_with_job, ProjectBatchReader,
};
use crate::store::ProjectsStore;
use crate::value_utils::{decode_json_path, CellColumns};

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
/// Only the requested column and its type information are projected.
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
    let column = meta.require_column(column_id)?;
    let mut cells = read_cell_row(store, meta, row_index, &[column], job)?;
    cells
        .remove(&column.id)
        .ok_or_else(|| AppError::Message("Column not found.".into()))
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
    let requested = payload.column_ids.as_ref().map(|columns| {
        columns
            .iter()
            .map(|id| id.to_ascii_lowercase())
            .collect::<HashSet<_>>()
    });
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
    read_cell_row(store, &meta, payload.row_index, &columns, job)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComparisonRows {
    pub project_id: Uuid,
    pub scope: String,
    #[serde(default)]
    pub row_indices: Vec<usize>,
    pub expected_result_token: Option<String>,
    pub total: Option<usize>,
    #[serde(flatten)]
    pub spec: QuerySpec,
}

#[derive(Debug, Serialize)]
pub struct ComparedRow {
    pub index: usize,
    pub cells: GetRowCellsResponse,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub remainders: HashMap<String, String>,
}

// In a partial group, some values exist only in the parent object. Keep those
// when the comparison masks its child columns, preserving exact JSON numbers.
fn parent_remainders(
    meta: &ProjectMeta,
    cells: &GetRowCellsResponse,
) -> Result<HashMap<String, String>, AppError> {
    let mut result = HashMap::new();
    let Some(report) = &meta.import_report else {
        return Ok(result);
    };
    for parent in &report.derived_json_parents {
        if !parent.partial || parent.children.is_empty() {
            continue;
        }
        let Some(text) = cells
            .get(&parent.id)
            .filter(|cell| matches!(cell.kind.as_str(), "object" | "mixed"))
            .and_then(|cell| cell.text.as_deref())
            .filter(|text| text.starts_with('{'))
        else {
            continue;
        };
        let root = meta.require_column(&parent.id)?.original_source();
        let mut value =
            crate::import::parse_json_value(text.as_bytes()).map_err(anyhow::Error::from)?;
        for child in &parent.children {
            let path = meta.require_column(child)?.original_source();
            let Some(tokens) = path.strip_prefix(root).and_then(decode_json_path) else {
                continue;
            };
            if let Some((name, ancestors)) = tokens.split_last() {
                let node = ancestors
                    .iter()
                    .try_fold(&mut value, |v, key| v.get_mut(key));
                if let Some(object) = node.and_then(serde_json::Value::as_object_mut) {
                    object.shift_remove(name);
                }
            }
        }
        result.insert(parent.id.clone(), value.to_string());
    }
    Ok(result)
}

pub fn get_comparison_rows(
    store: &ProjectsStore,
    mut payload: ComparisonRows,
    job: &JobContext,
) -> Result<Vec<ComparedRow>, AppError> {
    job.check_cancelled()?;
    let changed = || {
        AppError::Message("The current results changed. Refresh the table and try again.".into())
    };
    let (meta, order) = match payload.scope.as_str() {
        "selected" => (
            project_meta(store, payload.project_id)?,
            Arc::new(payload.row_indices),
        ),
        "filtered" | "filteredExcept" => {
            let (meta, _, db) = store.open_project_data(&payload.project_id)?;
            payload.spec.resolve_search_labels(&meta.columns)?;
            let result = ordered_rows(store, &meta, &payload.spec, db, None, job)?.result;
            if Some(result.ids.len()) != payload.total
                || result.result_token != payload.expected_result_token
            {
                return Err(changed());
            }
            let ids = if payload.scope == "filteredExcept" {
                Arc::new(select_result_rows(
                    &payload.row_indices,
                    &result.ids,
                    SelectionMode::Exclude,
                    job,
                )?)
            } else {
                result.ids
            };
            (meta, ids)
        }
        _ => return Err(AppError::Message("Unknown comparison scope.".into())),
    };
    if order.is_empty() || order.len() > 100 {
        return Err(AppError::Message("Choose 1 to 100 rows to compare.".into()));
    }
    let mut ids = order.to_vec();
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(changed());
    }
    if ids.last().is_some_and(|&id| id >= meta.total_records) {
        return Err(AppError::Message("Row not found.".into()));
    }
    let too_large =
        || AppError::Message("Selection too large to compare. Select fewer rows.".into());
    let mut remaining = (16usize * 1024 * 1024)
        .checked_sub(ids.len() * meta.columns.len() * 64)
        .ok_or_else(too_large)?;
    let projection = CellColumns::projection(&meta, &meta.columns);
    let path = store.project_dir(&meta.id).join("data.parquet");
    let mut reader = ProjectBatchReader::for_rows(&path, &projection, &ids)?;
    let mut result = HashMap::with_capacity(ids.len());
    let mut pending = ids.as_slice();
    while let Some((batch, selected)) = reader.next_selected(&mut pending, job)? {
        let columns = CellColumns::for_project(&batch.frame, &meta.columns, &meta)?;
        for &id in selected {
            job.check_cancelled()?;
            let cells = columns.row_cells(id - batch.offset, None)?;
            let remainders = parent_remainders(&meta, &cells)?;
            for text in cells
                .values()
                .filter_map(|c| c.text.as_ref())
                .chain(remainders.values())
            {
                remaining = remaining
                    .checked_sub(text.encode_utf16().count())
                    .ok_or_else(too_large)?;
            }
            result.insert(
                id,
                ComparedRow {
                    index: id,
                    cells,
                    remainders,
                },
            );
        }
    }
    order
        .iter()
        .map(|index| result.remove(index).ok_or_else(changed))
        .collect()
}

fn project_meta(store: &ProjectsStore, project_id: Uuid) -> Result<ProjectMeta, AppError> {
    Ok(store.project_data(&project_id)?.0)
}

fn read_cell_row(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    row_index: usize,
    columns: &[&ColumnMeta],
    job: &JobContext,
) -> Result<GetRowCellsResponse, AppError> {
    let parquet_path = store.project_dir(&meta.id).join("data.parquet");
    if row_index >= meta.total_records {
        return Err(AppError::Message("Row not found.".into()));
    }
    let projection = CellColumns::projection(meta, columns.iter().copied());
    let row = read_page_rows_dataframe_with_job(&parquet_path, &projection, &[row_index], job)
        .map_err(AppError::from)?;
    if row.height() != 1 {
        return Err(AppError::Message("Row not found.".into()));
    }
    let cells =
        CellColumns::for_project(&row, columns.iter().copied(), meta)?.row_cells(0, None)?;
    job.check_cancelled()?;
    Ok(cells)
}
