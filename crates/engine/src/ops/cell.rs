//! On-demand cell, row and timestamp lookups.
//!
//! List pages carry truncated previews. The detail dialog and Copy call this
//! operation with a project id and original row id to obtain untruncated
//! values without reading the whole frame.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use super::analysis_data::{result_changed, AnalysisInput, MatchScope};
use super::query::{scope_rows, QuerySpec, ResultRequest};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::AppError;
use crate::import::{parse_json_value, retain_fields, JsonField};
use crate::jobs::JobContext;
use crate::models::{Cell, CellKind, ColumnMeta, ProjectMeta};
use crate::project_io::{is_internal_column, read_page_rows_dataframe_with_job};
use crate::source_identity::DataRevision;
use crate::store::{ProjectData, ProjectsStore};
use crate::value_utils::{CellColumns, ProjectCells};

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct GetCellPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    /// Original row id, not a position in the current query result.
    #[serde(rename = "rowIndex")]
    pub row_index: usize,
    #[serde(rename = "columnId")]
    pub column_id: String,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(optional_fields = nullable)]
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
    get_cell_with_job(store, payload.into(), &JobContext::none())
}

pub fn get_cell_with_job(
    store: &ProjectsStore,
    request: ResultRequest<GetCellPayload>,
    job: &JobContext,
) -> Result<GetCellResponse, AppError> {
    job.check_cancelled()?;
    let payload = request.action;
    let ProjectData { meta, revision, .. } =
        store.open_table_data(&payload.project_id, request.table_formats.as_ref())?;
    let column = meta.require_column(&payload.column_id)?;
    let mut cells = read_cell_row(&revision, &meta, payload.row_index, &[column], job, |row| {
        row.row_cells(0, None)
    })?;
    cells
        .remove(&column.id)
        .ok_or_else(|| AppError::NotFound("Column not found.".into()))
}

pub fn get_row_cells(
    store: &ProjectsStore,
    payload: GetRowCellsPayload,
) -> Result<GetRowCellsResponse, AppError> {
    get_row_cells_with_job(store, payload.into(), &JobContext::none())
}

/// Reads the requested data cells in one projection and interprets the original record once.
pub fn get_row_cells_with_job(
    store: &ProjectsStore,
    request: ResultRequest<GetRowCellsPayload>,
    job: &JobContext,
) -> Result<GetRowCellsResponse, AppError> {
    read_requested_row(store, request, job, |row| row.row_cells(0, None))
}

pub fn get_row_time_columns(
    store: &ProjectsStore,
    request: ResultRequest<GetRowCellsPayload>,
    job: &JobContext,
) -> Result<Vec<String>, AppError> {
    read_requested_row(store, request, job, |row| row.row_time_columns(0))
}

fn read_requested_row<T>(
    store: &ProjectsStore,
    request: ResultRequest<GetRowCellsPayload>,
    job: &JobContext,
    read: impl FnOnce(&CellColumns<'_>) -> Result<T, AppError>,
) -> Result<T, AppError> {
    job.check_cancelled()?;
    let payload = request.action;
    let ProjectData { meta, revision, .. } =
        store.open_table_data(&payload.project_id, request.table_formats.as_ref())?;
    let requested = payload
        .column_ids
        .as_ref()
        .map(|ids| meta.column_set(ids))
        .transpose()
        .map_err(|_| AppError::NotFound("Choose valid data columns for the row.".into()))?;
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
    if requested.is_some() && columns.is_empty() {
        return Err(AppError::NotFound(
            "Choose valid data columns for the row.".into(),
        ));
    }
    read_cell_row(&revision, &meta, payload.row_index, &columns, job, read)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComparisonRows {
    pub project_id: Uuid,
    pub scope: String,
    pub row_indices: Option<Vec<usize>>,
    #[serde(default)]
    pub ignored_columns: HashSet<String>,
    pub expected_result_token: Option<String>,
    pub table_formats: Option<BTreeMap<String, String>>,
    pub total: Option<usize>,
    #[serde(flatten)]
    pub spec: QuerySpec,
}

#[derive(Debug, Serialize)]
pub struct ComparedRow {
    pub index: usize,
    pub cells: GetRowCellsResponse,
}

#[derive(Default)]
struct ComparisonMask<'a> {
    parents: Vec<&'a ColumnMeta>,
    ignored_by_path: HashMap<&'a str, bool>,
}

impl<'a> ComparisonMask<'a> {
    fn new(meta: &'a ProjectMeta, ignored: &HashSet<&str>) -> Self {
        let Some(parents) = meta.json_parents.as_ref().filter(|_| !ignored.is_empty()) else {
            return Self::default();
        };
        let mut affected = HashSet::new();
        for parent in parents {
            if parent
                .children
                .iter()
                .any(|id| ignored.contains(id.as_str()) || affected.contains(id.as_str()))
            {
                affected.insert(parent.id.as_str());
            }
        }
        let mut mask = Self::default();
        for column in &meta.columns {
            let omit = ignored.contains(column.id.as_str());
            if !omit && affected.contains(column.id.as_str()) {
                mask.parents.push(column);
            }
            mask.ignored_by_path.insert(column.original_source(), omit);
        }
        mask
    }

    fn apply(&self, cells: &mut GetRowCellsResponse) -> Result<(), AppError> {
        for parent in &self.parents {
            let Some(cell) = cells.get_mut(&parent.id) else {
                continue;
            };
            let Some(text) = cell
                .text
                .as_mut()
                .filter(|text| cell.kind == CellKind::Object && text.starts_with('{'))
            else {
                continue;
            };
            let mut value = parse_json_value(text.as_bytes()).map_err(anyhow::Error::from)?;
            let mut path = parent.original_source().to_owned();
            // Grouped parents can contain unlisted siblings and more precise source values.
            retain_fields(
                &mut value,
                &mut path,
                &|path, field| match self.ignored_by_path.get(path) {
                    Some(ignored) => !ignored,
                    None => !matches!(field, JsonField::Emptied),
                },
            );
            *text = value.to_string();
            cell.length = Some(text.chars().count());
        }
        Ok(())
    }
}

pub const MAX_COMPARE_ROWS: usize = 100;

pub fn get_comparison_rows(
    store: &ProjectsStore,
    payload: ComparisonRows,
    job: &JobContext,
) -> Result<Vec<ComparedRow>, AppError> {
    job.check_cancelled()?;
    let check_count = |count| {
        if !(1..=MAX_COMPARE_ROWS).contains(&count) {
            return Err(AppError::InvalidInput(format!(
                "Choose 1 to {MAX_COMPARE_ROWS} rows to compare."
            )));
        }
        Ok(())
    };
    let expected = payload.expected_result_token.as_deref();
    let rows = scope_rows(&payload.scope, payload.row_indices, expected)?;
    let selected = match payload.scope.as_str() {
        "selected" => {
            check_count(rows.len())?;
            true
        }
        "filtered" | "filteredExcept" => false,
        _ => return Err(AppError::InvalidInput("Unknown comparison scope.".into())),
    };
    let input = AnalysisInput::open_table(
        store,
        payload.project_id,
        payload.table_formats.as_ref(),
        job,
    )?;
    let meta = input.meta.clone();
    let ignored = meta.column_set(&payload.ignored_columns)?;
    let (snapshot, order) = if selected {
        let source = input.resolve(payload.spec, MatchScope::Selected(expected, rows.clone()))?;
        (source, Arc::new(rows))
    } else {
        let mut source = input.resolve(payload.spec, MatchScope::Table(expected))?;
        if Some(source.rows.len()) != payload.total
            || source.result_token != payload.expected_result_token
        {
            return Err(result_changed());
        }
        if payload.scope == "filteredExcept" {
            source.exclude_rows(rows, job)?;
        }
        check_count(source.rows.len())?;
        let order = source.rows.clone().into_ids();
        (source, order)
    };
    let meta = meta.as_ref();
    let mut ids = order.to_vec();
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(result_changed());
    }
    if ids.last().is_some_and(|&id| id >= meta.total_records) {
        return Err(AppError::NotFound("Row not found.".into()));
    }
    let fields: Vec<_> = meta
        .columns
        .iter()
        .filter(|c| !ignored.contains(c.id.as_str()))
        .collect();
    if fields.is_empty() {
        snapshot.verify_revision()?;
        return Ok(order
            .iter()
            .map(|&index| ComparedRow {
                index,
                cells: HashMap::new(),
            })
            .collect());
    }
    let too_large = || {
        AppError::InvalidInput(
            "Selection too large to compare. Ignore large fields or select fewer rows.".into(),
        )
    };
    let mut remaining = (16usize * 1024 * 1024)
        .checked_sub(ids.len() * fields.len() * 64)
        .ok_or_else(too_large)?;
    let mask = ComparisonMask::new(meta, &ignored);
    let projection = CellColumns::projection(meta, fields.iter().copied());
    let cells = ProjectCells::new(meta, &fields)?;
    let mut result = HashMap::with_capacity(ids.len());
    snapshot.visit_batches(&projection, ids.into_iter(), job, |frame, rows| {
        let columns = cells.bind(frame)?;
        for (index, id) in rows {
            job.check_cancelled()?;
            let mut cells = columns.row_cells(index, None)?;
            mask.apply(&mut cells)?;
            for text in cells.values().filter_map(|c| c.text.as_ref()) {
                remaining = remaining
                    .checked_sub(text.encode_utf16().count())
                    .ok_or_else(too_large)?;
            }
            result.insert(id, ComparedRow { index: id, cells });
        }
        Ok(true)
    })?;
    snapshot.verify_revision()?;
    order
        .iter()
        .map(|index| result.remove(index).ok_or_else(result_changed))
        .collect()
}

fn read_cell_row<T>(
    revision: &DataRevision,
    meta: &ProjectMeta,
    row_index: usize,
    columns: &[&ColumnMeta],
    job: &JobContext,
    read: impl FnOnce(&CellColumns<'_>) -> Result<T, AppError>,
) -> Result<T, AppError> {
    if row_index >= meta.total_records {
        return Err(AppError::NotFound("Row not found.".into()));
    }
    let projection = CellColumns::projection(meta, columns.iter().copied());
    let row = read_page_rows_dataframe_with_job(&revision.path, &projection, &[row_index], job)
        .map_err(AppError::from)?;
    if row.height() != 1 {
        return Err(AppError::NotFound("Row not found.".into()));
    }
    let cells = ProjectCells::new(meta, columns)?;
    let result = read(&cells.bind(&row)?)?;
    job.check_cancelled()?;
    revision.verify()?;
    Ok(result)
}

#[test]
fn row_details_reject_a_replaced_source_even_when_the_contents_match() {
    use std::fs;
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let csv = root.path().join("events.csv");
    fs::write(&csv, "event\nlogin\n").unwrap();
    let payload = serde_json::from_value(serde_json::json!({"path": csv})).unwrap();
    let id = super::projects::create_project(&store, payload)
        .unwrap()
        .meta
        .id;
    let path = store.project_dir(&id).join("data.parquet");
    let replacement = root.path().join("replacement.parquet");
    fs::copy(&path, &replacement).unwrap();
    let request = GetRowCellsPayload {
        project_id: id,
        row_index: 0,
        column_ids: None,
    };
    let result = read_requested_row(&store, request.into(), &JobContext::none(), |row| {
        let cells = row.row_cells(0, None)?;
        fs::rename(replacement, path).unwrap();
        Ok(cells)
    });
    assert!(matches!(result, Err(AppError::Conflict(_))));
}
