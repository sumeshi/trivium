pub use super::query::{
    clear_result_cache, locate_project_row, locate_project_row_with_job, query_project_rows,
    query_project_rows_with_job, query_project_rows_with_projection,
    query_project_rows_with_selection, result_cache_stats, LocateRowPayload, LocateRowResponse,
    QueryFilters, QueryRowsPayload, QueryRowsResponse, QuerySpec, ResultCacheStats, ResultRequest,
};
#[cfg(feature = "test-support")]
pub use super::query::{
    reset_resolve_count, resolve_count, resolve_project_target, resolve_target,
    ResolvedProjectTarget, ResolvedTarget,
};

use serde::{Deserialize, Serialize};

use crate::{
    error::AppError,
    jobs::JobContext,
    models::{ProjectMeta, ProjectRow},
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
            page: AnalysisPage::default(),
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
const PAGE_TOO_LARGE: &str = "Analysis page exceeds 100,000 rows plus cells or 32 MiB of text. Use offset and limit or reduce pageColumns.";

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
        let (visible, mut projection) =
            super::query::page_projection(meta, self.page_columns.as_deref())?;
        let offset = self.offset.unwrap_or(0);
        let count = total
            .saturating_sub(offset)
            .min(self.limit.unwrap_or(total).max(1));
        if count.saturating_mul(1 + visible.len()) > MAX_PAGE_ITEMS {
            return Err(AppError::Message(PAGE_TOO_LARGE.into()));
        }
        if count == 0 {
            return Ok(AnalysisRowsResponse {
                rows: Vec::new(),
                offset,
                total,
            });
        }
        let mut bytes = MAX_PAGE_BYTES;
        let mut charge = |size| -> anyhow::Result<()> {
            bytes = bytes
                .checked_sub(size)
                .ok_or_else(|| anyhow::anyhow!(PAGE_TOO_LARGE))?;
            Ok(())
        };
        for column in &visible {
            charge(column.id.len().saturating_mul(count))?;
        }
        let ids: Vec<_> = selected.skip(offset).take(count).collect();
        if ids.len() != count {
            return Err(AppError::Message(
                "Analysis page does not match the selected row count.".into(),
            ));
        }
        let (flags, _, _) = load_page_flag_snapshot_on(
            &existing_annotation_connection(&store.database_path(&meta.id))?
                .transaction()
                .map_err(anyhow::Error::from)?,
            &ids,
            &mut charge,
        )?;
        // Read each source batch once, placing its previews directly in the requested order.
        let mut positions: Vec<_> = (0..count).collect();
        positions.sort_unstable_by_key(|&position| ids[position]);
        if projection.is_empty() {
            projection.push(INTERNAL_ROW_ID.to_owned());
        }
        let path = store.project_dir(&meta.id).join("data.parquet");
        let mut reader = ProjectBatchReader::for_rows(&path, &projection, &ids)?;
        let origins = store.row_origins(&meta.id);
        let mut rows = vec![None; count];
        let mut pending = positions.as_slice();
        while let Some(&first) = pending.first() {
            let batch = reader.batch_at_row(ids[first], job)?;
            let end = batch.offset + batch.frame.height();
            let columns = CellColumns::for_project(&batch.frame, &visible, meta)?;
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
                for cell in row.cells.values() {
                    if let Some(text) = &cell.text {
                        charge(text.len())?;
                    }
                }
                rows[position] = Some(row);
            }
            pending = &pending[length..];
        }
        job.check_cancelled()?;
        let rows = rows
            .into_iter()
            .map(|row| row.expect("every requested row was visited"))
            .collect();
        Ok(AnalysisRowsResponse {
            rows,
            offset,
            total,
        })
    }
}
