pub use super::query::{
    clear_result_cache, locate_project_row, locate_project_row_with_job, query_project_rows,
    query_project_rows_bounded, query_project_rows_with_job, query_project_rows_with_projection,
    query_project_rows_with_selection, result_cache_stats, LocateRowPayload, LocateRowResponse,
    QueryFilters, QueryRowsPayload, QueryRowsResponse, QuerySpec, ResultCacheStats, ResultRequest,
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
    jobs::JobContext,
    models::{ColumnMeta, FlagEntry, ProjectMeta, ProjectRow},
    project_io::{ProjectBatchReader, INTERNAL_ROW_ID},
    storage::{existing_annotation_connection, load_page_flag_snapshot_on},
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

impl<T> From<T> for AnalysisRequest<T> {
    fn from(selection: T) -> Self {
        Self {
            selection,
            page: AnalysisPage {
                limit: Some(usize::MAX),
                ..Default::default()
            },
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnalysisPage {
    pub offset: Option<usize>,
    pub limit: Option<usize>,
    pub page_columns: Option<Vec<String>>,
}

#[derive(Debug, Serialize)]
pub struct AnalysisRowsResponse {
    pub rows: Vec<ProjectRow>,
    pub offset: usize,
    pub total: usize,
}

const MAX_PAGE_ITEMS: usize = 100_000;
const MAX_PAGE_BYTES: usize = 32 * 1024 * 1024;
const PAGE_TOO_LARGE: &str = "Page exceeds 100,000 rows plus cells or 32 MiB of text. Use offset and limit or reduce pageColumns.";

impl AnalysisPage {
    pub(super) fn read(
        self,
        store: &ProjectsStore,
        meta: &ProjectMeta,
        total: usize,
        selected: impl Iterator<Item = usize>,
        job: &JobContext,
    ) -> Result<AnalysisRowsResponse, AppError> {
        job.check_cancelled()?;
        let page = RowPage::new(
            meta,
            self.page_columns.as_deref(),
            self.offset,
            self.limit,
            PageMode::Bounded,
        )?;
        let offset = page.offset;
        let range = page.range(total)?;
        if range.is_empty() {
            return Ok(AnalysisRowsResponse {
                rows: Vec::new(),
                offset,
                total,
            });
        }
        let mut ids = Vec::with_capacity(range.len());
        for (position, id) in selected.enumerate() {
            if position.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            if position < range.start {
                continue;
            }
            if ids.len() == range.len() {
                break;
            }
            ids.push(id);
        }
        if ids.len() != range.len() {
            return Err(AppError::Message(
                "Analysis page does not match the selected row count.".into(),
            ));
        }
        let mut budget = page.budget();
        let (flags, _, _) = load_page_flag_snapshot_on(
            &existing_annotation_connection(&store.database_path(&meta.id))?
                .transaction()
                .map_err(anyhow::Error::from)?,
            &ids,
            budget.flag_loader(job),
        )?;
        let rows = page.read_response(store, meta, &ids, &flags, &mut budget, job)?;
        Ok(AnalysisRowsResponse {
            rows,
            offset,
            total,
        })
    }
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
        let count = limit.unwrap_or(default).max(1).min(available);
        if count > max_rows {
            return Err(AppError::Message(PAGE_TOO_LARGE.into()));
        }
        Ok(count)
    }
}

/// One response's text budget shared by annotation loading and row materialization.
pub(super) struct PageBudget {
    remaining: usize,
}

impl PageBudget {
    fn new(mode: PageMode) -> Self {
        Self {
            remaining: match mode {
                PageMode::Bounded => MAX_PAGE_BYTES,
                PageMode::Table => usize::MAX,
            },
        }
    }

    fn charge(&mut self, size: usize) -> Result<(), AppError> {
        self.remaining = self
            .remaining
            .checked_sub(size)
            .ok_or_else(|| AppError::Message(PAGE_TOO_LARGE.into()))?;
        Ok(())
    }

    /// Observe annotation text from the same budget and check cancellation per batch.
    pub fn flag_loader<'a>(
        &'a mut self,
        job: &'a JobContext,
    ) -> impl FnMut(usize, usize) -> anyhow::Result<()> + 'a {
        move |position, text_len| {
            if position.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            self.charge(text_len)?;
            Ok(())
        }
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
        let (visible, mut projection) = super::query::page_projection(meta, page_columns)?;
        if projection.is_empty() || matches!(mode, PageMode::Table) {
            projection.push(INTERNAL_ROW_ID.to_owned());
        }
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

    pub fn budget(&self) -> PageBudget {
        PageBudget::new(self.mode)
    }

    pub fn read_response(
        &self,
        store: &ProjectsStore,
        meta: &ProjectMeta,
        ids: &[usize],
        flags: &HashMap<usize, FlagEntry>,
        budget: &mut PageBudget,
        job: &JobContext,
    ) -> Result<Vec<ProjectRow>, AppError> {
        let count = ids.len();
        if count == 0 {
            return Ok(Vec::new());
        }
        // Filtered queries can supply an existing annotation snapshot without a page read.
        for column in &self.visible {
            budget.charge(column.id.len().saturating_mul(count))?;
        }
        // Read each source batch once, placing its previews directly in the requested order.
        let mut positions: Vec<_> = (0..count).collect();
        positions.sort_unstable_by_key(|&position| ids[position]);
        let path = store.project_dir(&meta.id).join("data.parquet");
        let mut reader = ProjectBatchReader::for_rows(&path, &self.projection, ids)?;
        let origins = store.row_origins(&meta.id);
        let mut rows = vec![None; count];
        let mut pending = positions.as_slice();
        while let Some(&first) = pending.first() {
            let batch = reader.batch_at_row(ids[first], job)?;
            let end = batch.offset + batch.frame.height();
            let columns = CellColumns::for_project(&batch.frame, &self.visible, meta)?;
            let length = pending.partition_point(|&position| ids[position] < end);
            for &position in &pending[..length] {
                if position.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                let id = ids[position];
                let row = super::query::materialize_row(
                    &columns,
                    id - batch.offset,
                    id,
                    flags.get(&id),
                    origins.as_deref(),
                )?;
                budget.charge(row.flag.len())?;
                if let Some(memo) = &row.memo {
                    budget.charge(memo.len())?;
                }
                for tag in &row.tags {
                    budget.charge(tag.len())?;
                }
                for cell in row.cells.values() {
                    if let Some(text) = &cell.text {
                        budget.charge(text.len())?;
                    }
                }
                rows[position] = Some(row);
            }
            pending = &pending[length..];
        }
        job.check_cancelled()?;
        Ok(rows
            .into_iter()
            .map(|row| row.expect("every requested row was visited"))
            .collect())
    }
}

#[test]
fn wide_columns_reduce_only_the_default_response_size() {
    let page = PageMode::Bounded;
    assert_eq!(page.count(1024, None, 250).unwrap(), 97);
    assert_eq!(page.count(1, None, 250).unwrap(), 250);
    assert!(page.count(1024, Some(98), 250).is_err());
    assert_eq!(PageMode::Table.count(1024, None, 250).unwrap(), 250);
}

#[test]
fn one_budget_covers_annotation_loading_and_response_charges() {
    let job = JobContext::none();
    let mut bounded = PageBudget::new(PageMode::Bounded);
    {
        let mut loader = bounded.flag_loader(&job);
        loader(0, MAX_PAGE_BYTES - 5).unwrap();
        loader(1, 0).unwrap();
    }
    bounded.charge(5).unwrap();
    assert_eq!(bounded.charge(1).unwrap_err().to_string(), PAGE_TOO_LARGE);

    let mut table = PageBudget::new(PageMode::Table);
    table.charge(MAX_PAGE_BYTES * 2).unwrap();
    table.charge(MAX_PAGE_BYTES * 2).unwrap();
}
