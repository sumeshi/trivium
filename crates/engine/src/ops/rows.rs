pub use super::query::{
    clear_result_cache, locate_project_row, locate_project_row_with_job, query_project_rows,
    query_project_rows_bounded, query_project_rows_with_job, query_project_rows_with_projection,
    query_project_rows_with_selection, result_cache_stats, LocateRowPayload, LocateRowResponse,
    PageRequest, QueryFilters, QueryRowsPayload, QueryRowsResponse, QuerySpec, ResultCacheStats,
    ResultRequest,
};
#[cfg(feature = "test-support")]
pub use super::query::{
    reset_resolve_count, resolve_count, resolve_project_target, resolve_target,
    ResolvedProjectTarget, ResolvedTarget,
};

use std::{collections::HashMap, ops::Range};

use serde::{Deserialize, Serialize};

use crate::{
    error::AppError,
    flags::normalize_flag_value,
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta, ProjectRow, RowTarget},
    project_io::ProjectBatchReader,
    source_identity::DataRevision,
    storage::{existing_annotation_connection, visit_page_flags_on, AnnotationFields},
    store::ProjectsStore,
    value_utils::CellColumns,
};

#[derive(Debug, Deserialize)]
pub struct AnalysisRequest<T> {
    #[serde(flatten)]
    pub selection: T,
    #[serde(flatten)]
    pub page: AnalysisPage,
}

#[derive(Debug, Default, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(optional_fields = nullable)]
pub struct AnalysisPage {
    pub offset: Option<usize>,
    pub limit: Option<usize>,
    pub page_columns: Option<Vec<String>>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct AnalysisRowsResponse {
    pub rows: Vec<ProjectRow>,
    pub offset: usize,
    pub total: usize,
}

const MAX_PAGE_ITEMS: usize = 100_000;
const MAX_PAGE_BYTES: usize = 32 * 1024 * 1024;
const PAGE_TOO_LARGE: &str = "Page exceeds 100,000 rows plus cells or 32 MiB of text. Use offset and limit or reduce pageColumns.";
const MAX_ALL_ITEMS: usize = 200_000;
const MAX_ALL_BYTES: usize = 64 * 1024 * 1024;
const ALL_TOO_LARGE: &str = "Result exceeds 200,000 rows plus cells or 64 MiB of text. Use offset and limit or reduce pageColumns.";

pub(super) fn check_all_size(total: usize, columns: usize) -> Result<(), AppError> {
    if total > MAX_ALL_ITEMS / (1 + columns) {
        return Err(AppError::InvalidInput(ALL_TOO_LARGE.into()));
    }
    Ok(())
}

impl AnalysisPage {
    pub(super) fn read<I: Iterator<Item = usize>>(
        self,
        store: &ProjectsStore,
        meta: &ProjectMeta,
        revision: &DataRevision,
        selection: &impl Serialize,
        job: &JobContext,
        resolve: impl FnOnce() -> Result<(usize, I), AppError>,
    ) -> Result<AnalysisRowsResponse, AppError> {
        job.check_cancelled()?;
        let page = RowPage::new(
            meta,
            self.page_columns.as_deref(),
            self.offset,
            self.limit,
            PageMode::Bounded,
        )?;
        let (total, ids) =
            super::query::analysis_page_ids(revision, meta, selection, &page, job, resolve)?;
        job.check_cancelled()?;
        let rows = read_page_rows(store, meta, &page, &ids, job)?;
        revision.verify()?;
        Ok(AnalysisRowsResponse {
            rows,
            offset: page.offset,
            total,
        })
    }

    pub(super) fn read_all<I: Iterator<Item = usize>>(
        self,
        store: &ProjectsStore,
        meta: &ProjectMeta,
        revision: &DataRevision,
        selection: &impl Serialize,
        job: &JobContext,
        resolve: impl FnOnce() -> Result<(usize, I), AppError>,
    ) -> Result<AnalysisRowsResponse, AppError> {
        job.check_cancelled()?;
        let mut page = RowPage::new(
            meta,
            self.page_columns.as_deref(),
            Some(0),
            None,
            PageMode::Bounded,
        )?;
        let ids = super::query::analysis_all_ids(
            revision,
            meta,
            selection,
            page.visible.len(),
            job,
            resolve,
        )?;
        let total = ids.len();
        let mut rows = Vec::new();
        let mut offset = 0;
        let mut bytes = 0usize;
        let mut db = existing_annotation_connection(&store.database_path(&meta.id))?;
        let tx = db.transaction().map_err(anyhow::Error::from)?;
        while offset < total {
            job.check_cancelled()?;
            page.offset = offset;
            let range = page.range(total)?;
            if range.is_empty() {
                return Err(AppError::InvalidInput(PAGE_TOO_LARGE.into()));
            }
            let page_rows = read_page_rows_with(store, meta, &page, &ids[range.clone()], &tx, job)?;
            for row in &page_rows {
                bytes = bytes.saturating_add(text_bytes(row));
                if bytes > MAX_ALL_BYTES {
                    return Err(AppError::InvalidInput(ALL_TOO_LARGE.into()));
                }
            }
            offset = range.start + page_rows.len();
            rows.extend(page_rows);
        }
        drop(tx);
        db.finish_read()?;
        revision.verify()?;
        Ok(AnalysisRowsResponse {
            rows,
            offset: 0,
            total,
        })
    }
}

fn read_page_rows(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    page: &RowPage,
    ids: &[usize],
    job: &JobContext,
) -> Result<Vec<ProjectRow>, AppError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut db = existing_annotation_connection(&store.database_path(&meta.id))?;
    let tx = db.transaction().map_err(anyhow::Error::from)?;
    let rows = read_page_rows_with(store, meta, page, ids, &tx, job)?;
    drop(tx);
    db.finish_read()?;
    Ok(rows)
}

fn read_page_rows_with(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    page: &RowPage,
    ids: &[usize],
    annotations: &rusqlite::Transaction<'_>,
    job: &JobContext,
) -> Result<Vec<ProjectRow>, AppError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let prepared = page.prepare(store, meta, ids, annotations, job)?;
    page.read_response(store, meta, ids, prepared, job)
}

#[derive(Clone, Copy)]
pub(super) enum PageMode {
    Table,
    Bounded,
}

impl PageMode {
    fn count(
        self,
        columns: usize,
        limit: Option<usize>,
        available: usize,
    ) -> Result<usize, AppError> {
        let max_rows = match self {
            Self::Table => usize::MAX,
            Self::Bounded => MAX_PAGE_ITEMS / (1 + columns),
        };
        let default = super::util::DEFAULT_PAGE_SIZE.min(max_rows);
        let count = match limit {
            Some(limit) => limit.min(available),
            None => default.min(available),
        };
        if count > max_rows {
            return Err(AppError::InvalidInput(PAGE_TOO_LARGE.into()));
        }
        Ok(count)
    }
}

pub(super) struct RowPage {
    pub visible: Vec<ColumnMeta>,
    pub projection: Vec<String>,
    pub offset: usize,
    limit: Option<usize>,
    mode: PageMode,
}

impl RowPage {
    pub fn new(
        meta: &ProjectMeta,
        page_columns: Option<&[String]>,
        offset: Option<usize>,
        limit: Option<usize>,
        mode: PageMode,
    ) -> Result<Self, AppError> {
        let (visible, projection) = super::query::page_projection(meta, page_columns)?;
        Ok(Self {
            visible,
            projection,
            offset: offset.unwrap_or(0),
            limit,
            mode,
        })
    }

    pub fn range(&self, total: usize) -> Result<Range<usize>, AppError> {
        let start = self.offset.min(total);
        let count = self
            .mode
            .count(self.visible.len(), self.limit, total - start)?;
        Ok(start..start + count)
    }

    pub fn prepare(
        &self,
        store: &ProjectsStore,
        meta: &ProjectMeta,
        ids: &[usize],
        annotations: &rusqlite::Transaction<'_>,
        job: &JobContext,
    ) -> Result<PageRows, AppError> {
        let origins = store.row_origins(&meta.id);
        // A temporary result keeps its own data if a source is replaced or deleted.
        // Check each original revision once per page, even across multiple log labels.
        let mut available = HashMap::new();
        let mut page = PageRows {
            rows: Vec::with_capacity(ids.len()),
            bytes: 0,
            max_bytes: match self.mode {
                PageMode::Bounded => MAX_PAGE_BYTES,
                PageMode::Table => usize::MAX,
            },
            automatic: self.limit.is_none(),
        };
        visit_page_flags_on(annotations, ids, AnnotationFields::Full, |id, entry| {
            if page.rows.len().is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            let (flag, memo, tags, bookmarked) = entry
                .map(|entry| {
                    (
                        normalize_flag_value(&entry.flag),
                        entry.memo.filter(|text| !text.is_empty()),
                        entry.tags,
                        entry.bookmarked,
                    )
                })
                .unwrap_or_default();
            let origin = if let Some(input) = &origins {
                let (row, source) = input.resolve(id)?;
                let valid = available
                    .entry(&source.revision)
                    .or_insert_with(|| source.revision.verify().is_ok());
                valid.then_some(RowTarget {
                    project_id: source.project_id,
                    row_index: row.row_index,
                })
            } else {
                None
            };
            let row = ProjectRow {
                row_index: id,
                origin,
                cells: HashMap::new(),
                flag,
                memo,
                tags,
                bookmarked,
            };
            page.bytes += text_bytes(&row);
            page.rows.push(row);
            page.fit()
        })?;
        Ok(page)
    }

    pub fn read_response(
        &self,
        store: &ProjectsStore,
        meta: &ProjectMeta,
        ids: &[usize],
        mut page: PageRows,
        job: &JobContext,
    ) -> Result<Vec<ProjectRow>, AppError> {
        if page.rows.is_empty() || self.visible.is_empty() {
            return Ok(page.rows);
        }
        // The reader and display mapping share one source-order permutation.
        let ids = &ids[..page.rows.len()];
        let mut positions: Vec<_> = (0..ids.len()).collect();
        let sorted;
        let source_ids = if ids.is_sorted() {
            ids
        } else {
            positions.sort_unstable_by_key(|&position| ids[position]);
            sorted = positions
                .iter()
                .map(|&position| ids[position])
                .collect::<Vec<_>>();
            sorted.as_slice()
        };
        let path = store.project_dir(&meta.id).join("data.parquet");
        let mut reader = ProjectBatchReader::for_rows(&path, &self.projection, source_ids)?;
        let mut pending = positions.as_slice();
        while let Some((&first, rest)) = pending.split_first() {
            if first >= page.rows.len() {
                pending = rest;
                continue;
            }
            let batch = reader.batch_at_row(ids[first], job)?;
            let end = batch.offset + batch.frame.height();
            let columns = CellColumns::for_project(&batch.frame, &self.visible, meta)?;
            let length = pending.partition_point(|&position| ids[position] < end);
            for &position in &pending[..length] {
                if position.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                let Some(row) = page.rows.get_mut(position) else {
                    continue;
                };
                row.cells = columns.build_row(row.row_index - batch.offset)?;
                page.bytes += cell_bytes(row);
                page.fit()?;
            }
            pending = &pending[length..];
        }
        job.check_cancelled()?;
        Ok(page.rows)
    }
}

pub(super) struct PageRows {
    pub rows: Vec<ProjectRow>,
    bytes: usize,
    max_bytes: usize,
    automatic: bool,
}

impl PageRows {
    // Evidence is decoded in source order. Trim only the display-order suffix
    // so the next offset always follows the last returned record.
    fn fit(&mut self) -> anyhow::Result<bool> {
        if self.bytes <= self.max_bytes {
            return Ok(true);
        }
        while self.bytes > self.max_bytes {
            if !self.automatic || self.rows.len() <= 1 {
                return Err(anyhow::Error::new(AppError::InvalidInput(
                    PAGE_TOO_LARGE.into(),
                )));
            }
            self.bytes -= text_bytes(&self.rows.pop().unwrap());
        }
        Ok(false)
    }
}

fn cell_bytes(row: &ProjectRow) -> usize {
    row.cells
        .iter()
        .map(|(id, cell)| id.len() + cell.text.as_ref().map_or(0, String::len))
        .sum()
}

fn text_bytes(row: &ProjectRow) -> usize {
    row.flag.len()
        + row.memo.as_ref().map_or(0, String::len)
        + row.tags.iter().map(String::len).sum::<usize>()
        + cell_bytes(row)
}

#[test]
fn wide_columns_reduce_only_the_default_response_size() {
    let page = PageMode::Bounded;
    assert_eq!(page.count(1024, None, 250).unwrap(), 97);
    assert_eq!(page.count(1, None, 250).unwrap(), 250);
    assert!(page.count(1024, Some(98), 250).is_err());
    assert_eq!(page.count(1024, Some(0), 250).unwrap(), 0);
    assert_eq!(page.count(1, Some(0), 250).unwrap(), 0);
    assert_eq!(PageMode::Table.count(1024, None, 250).unwrap(), 250);
    assert_eq!(PageMode::Table.count(1024, Some(0), 250).unwrap(), 0);
}

#[test]
fn text_budget_keeps_a_display_prefix_even_when_decoding_in_reverse_order() {
    use polars::prelude::AnyValue;
    let row = |row_index| ProjectRow {
        row_index,
        origin: None,
        cells: HashMap::new(),
        flag: String::new(),
        memo: Some("\\".into()),
        tags: vec!["雪".into()],
        bookmarked: false,
    };
    let rows: Vec<_> = (0..3).rev().map(row).collect();
    let mut page = PageRows {
        bytes: rows.iter().map(text_bytes).sum(),
        rows,
        max_bytes: 16,
        automatic: true,
    };
    assert_eq!(page.bytes, 12);
    for index in (0..3).rev() {
        let cell = crate::value_utils::build_cell(&AnyValue::String("全"));
        let row = &mut page.rows[index];
        row.cells.insert("x".into(), cell);
        page.bytes += cell_bytes(row);
        page.fit().unwrap();
    }
    assert_eq!(page.bytes, 16);
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.rows[0].row_index, 2);
    assert_eq!(page.rows[1].row_index, 1);
    page.automatic = false;
    page.max_bytes = 15;
    assert!(page.fit().is_err());
    page.automatic = true;
    page.max_bytes = 7;
    assert!(page.fit().is_err());
}
