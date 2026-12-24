mod labels;
mod locate;
mod page;
mod project_target;
mod result_cache;
mod search;
mod singleflight;
mod sort;
mod stream;
mod target;
#[cfg(feature = "test-support")]
mod test_support;

pub(super) use labels::{rewrite_search_scopes, validate_qualified_search, ColumnIndex};
pub use locate::{
    locate_project_row, locate_project_row_with_job, LocateRowPayload, LocateRowResponse,
};
pub(crate) use page::page_projection;
pub(super) use project_target::{hash_row_ids, ordered_rows, resolve_population, QueryScope};
#[cfg(feature = "test-support")]
pub use project_target::{resolve_project_target, ResolvedProjectTarget};
pub(crate) use result_cache::{cache_after_edit, cache_remove_project};
pub use result_cache::{clear_result_cache, result_cache_stats, ResultCacheStats};
pub(crate) use sort::{apply_order, cancellable_order};
pub use target::{QueryFilters, QuerySpec};
#[cfg(feature = "test-support")]
pub use test_support::{reset_resolve_count, resolve_count, resolve_target, ResolvedTarget};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    error::AppError,
    jobs::JobContext,
    models::ProjectRow,
    project_io::{
        is_internal_column, read_page_dataframe_with_job, read_page_rows_dataframe_with_job,
    },
    storage::{annotation_state, count_matching_flags_on, load_flags_on},
    store::ProjectsStore,
};

pub(super) use self::page::{
    analysis_all_ids, analysis_page_ids, is_unconditional_page, ANALYSIS_ALL_TOO_LARGE,
    MAX_ANALYSIS_ALL_ITEMS,
};
use super::{
    analysis_data::SelectedRows,
    rows::{PageAnnotations, PageMode, PageRows, RowPage},
};

/// QuerySpec fields (shared contract) plus project selection and paging.
///
/// The flattened `spec` keeps the existing IPC keys (`search`,
/// `searchColumns`, `flagFilter`, `bookmarkedOnly`, `sortKey`,
/// `sortDirection`, `condition`) while sharing one resolution path.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct QueryRowsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    #[serde(flatten)]
    pub spec: QuerySpec,
    #[serde(default)]
    pub offset: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Query request including the explicit materialized column projection.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct PageRequest {
    #[serde(flatten)]
    pub query: QueryRowsPayload,
    #[serde(rename = "pageColumns")]
    pub page_columns: Option<Vec<String>>,
}

/// Optional check on actions that consume previously displayed query results.
#[derive(Debug, Deserialize)]
pub struct ResultRequest<T> {
    #[serde(flatten)]
    pub action: T,
    #[serde(rename = "expectedResultToken")]
    pub expected_result_token: Option<String>,
}

impl<T> From<T> for ResultRequest<T> {
    fn from(action: T) -> Self {
        Self {
            action,
            expected_result_token: None,
        }
    }
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct QueryRowsResponse {
    /// Identifies the ordered result when annotations or datetime settings can affect it.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub result_token: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[ts(as = "Option<bool>", optional)]
    pub reads_tags: bool,
    pub rows: Vec<ProjectRow>,
    /// Revision of the annotation snapshot used by these rows and counts.
    #[ts(type = "number")]
    pub annotation_revision: u64,
    /// Annotated rows in the whole project (user flags only).
    pub annotated_total: usize,
    /// Annotated rows inside the current result set.
    pub annotated_filtered: usize,
    /// Rows in the whole project.
    pub total_rows: usize,
    /// Rows matching the current QuerySpec.
    pub total_filtered_rows: usize,
    pub offset: usize,
    /// Requested selection IDs that still belong to this result, across all pages.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub matching_selected_row_ids: Option<Vec<usize>>,
}

/// Streams project rows with filtering, sorting, user annotations, and pagination.
pub fn query_project_rows(
    store: &ProjectsStore,
    payload: QueryRowsPayload,
) -> Result<QueryRowsResponse, AppError> {
    query_project_rows_with_job(store, payload, &JobContext::none())
}

/// [`query_project_rows`] with cancellation checkpoints and progress reporting.
///
/// A repeated page request for the same normalized spec reuses the resolved
/// original row ids. Search and sort run only when the cache misses.
pub fn query_project_rows_with_job(
    store: &ProjectsStore,
    payload: QueryRowsPayload,
    job: &JobContext,
) -> Result<QueryRowsResponse, AppError> {
    query_project_rows_with_projection(store, payload, None, job)
}

/// Page materialization is independent of the query population and persisted
/// view preferences. `None` returns all data columns. `Some` is an explicit
/// projection, including an empty list when every column is hidden in the UI.
pub fn query_project_rows_with_projection(
    store: &ProjectsStore,
    payload: QueryRowsPayload,
    page_columns: Option<&[String]>,
    job: &JobContext,
) -> Result<QueryRowsResponse, AppError> {
    query_project_rows_with_selection(store, payload, page_columns, None, job)
}

/// Include the intersection with an existing table selection in the same result snapshot.
pub fn query_project_rows_with_selection(
    store: &ProjectsStore,
    payload: QueryRowsPayload,
    page_columns: Option<&[String]>,
    selected_row_ids: Option<&[usize]>,
    job: &JobContext,
) -> Result<QueryRowsResponse, AppError> {
    query_rows(
        store,
        payload,
        page_columns,
        selected_row_ids,
        PageMode::Table,
        job,
    )
}

/// Use the same bounded response pages as the other CLI row methods.
pub fn query_project_rows_bounded(
    store: &ProjectsStore,
    payload: QueryRowsPayload,
    page_columns: Option<&[String]>,
    job: &JobContext,
) -> Result<QueryRowsResponse, AppError> {
    query_rows(store, payload, page_columns, None, PageMode::Bounded, job)
}

fn query_rows(
    store: &ProjectsStore,
    mut payload: QueryRowsPayload,
    page_columns: Option<&[String]>,
    selected_row_ids: Option<&[usize]>,
    mode: PageMode,
    job: &JobContext,
) -> Result<QueryRowsResponse, AppError> {
    job.check_cancelled()?;
    job.report_progress(0, Some(3), Some("Reading project metadata".into()));
    let (meta, schema_columns, mut db) = store.open_project_data(&payload.project_id)?;
    payload.spec.resolve_search_labels(&meta.columns)?;
    let project_dir = store.project_dir(&meta.id);
    let parquet_path = project_dir.join("data.parquet");
    let total_rows = meta.total_records;
    let columns: Vec<String> = schema_columns
        .iter()
        .filter(|name| !is_internal_column(name))
        .cloned()
        .collect();
    let page = RowPage::new(&meta, page_columns, payload.offset, payload.limit, mode)?;
    let offset = page.offset;

    let unconditional = is_unconditional_page(&payload.spec);
    let read_page = |ids: &[usize], mut prepared: PageRows| {
        job.report_progress(1, Some(3), Some("Reading page".into()));
        let rows = match mode {
            PageMode::Bounded => page.read_response(store, &meta, ids, prepared, job)?,
            PageMode::Table if page.visible.is_empty() => prepared.rows,
            PageMode::Table => {
                let frame = if unconditional {
                    read_page_dataframe_with_job(
                        &parquet_path,
                        &page.projection,
                        offset.min(total_rows),
                        ids.len(),
                        job,
                    )?
                } else {
                    read_page_rows_dataframe_with_job(&parquet_path, &page.projection, ids, job)?
                };
                job.check_cancelled()?;
                job.report_progress(2, Some(3), Some("Building page".into()));
                page::fill_page_rows(&frame, &mut prepared.rows, &page.visible, &meta)?;
                prepared.rows
            }
        };
        if !store
            .database_path(&meta.id)
            .try_exists()
            .map_err(anyhow::Error::from)?
        {
            return Err(AppError::NotFound("Project not found.".into()));
        }
        job.report_progress(3, Some(3), Some("Rows ready".into()));
        Ok(rows)
    };
    let cache_key = |version| {
        result_cache::query_cache_key(
            meta.id,
            &payload.spec,
            &parquet_path,
            meta.datetime_formats.as_ref(),
            version,
        )
    };
    let reads_tags = payload.spec.filters.reads_tags();
    let needs_annotations = reads_tags || payload.spec.filters.filters_flags_or_bookmarks();
    let data_result = if !unconditional && !needs_annotations {
        let key = cache_key(None);
        let result = match key.as_ref().and_then(result_cache::cache_lookup_if_present) {
            Some(cached) => cached,
            None => {
                drop(db);
                let result = project_target::resolve_ordered(
                    store,
                    &meta,
                    &payload.spec,
                    &columns,
                    key.clone(),
                    QueryScope::default(),
                    job,
                )?;
                db =
                    crate::storage::existing_annotation_connection(&store.database_path(&meta.id))?;
                result
            }
        };
        Some((key, result))
    } else {
        None
    };

    let tx = db.transaction().map_err(anyhow::Error::from)?;

    let state = annotation_state(&tx)?;
    let version = state.version;
    let annotated_total = state.flagged_count;

    // An unconditional, unsorted table has a known order: original row ids.
    // It needs neither search/sort resolution nor a full frame read.
    if unconditional {
        job.check_cancelled()?;
        let row_ids: Vec<_> = page.range(total_rows)?.collect();
        let prepared = page.prepare(store, &meta, &row_ids, PageAnnotations::Stored(&tx), job)?;
        // Close SQLite before decoding evidence. An open handle can block a
        // concurrent case directory rename on Windows even after commit.
        drop(tx);
        drop(db);
        let rows = read_page(&row_ids, prepared)?;
        return Ok(QueryRowsResponse {
            rows,
            reads_tags,
            annotation_revision: version.revision,
            result_token: None,
            annotated_total,
            annotated_filtered: annotated_total,
            total_rows,
            total_filtered_rows: total_rows,
            offset,
            matching_selected_row_ids: selected_row_ids
                .map(|ids| ids.iter().copied().filter(|&id| id < total_rows).collect()),
        });
    }

    let resolved = data_result.or_else(|| {
        let key = cache_key(Some(version))?;
        result_cache::cache_lookup_if_present(&key).map(|result| (Some(key), result))
    });

    if let Some((cache_key, cached)) = resolved {
        job.check_cancelled()?;
        let row_ids = &cached.ids[page.range(cached.ids.len())?];
        let prepared = page.prepare(store, &meta, row_ids, PageAnnotations::Stored(&tx), job)?;
        let annotated_filtered = cached.filtered_flag_count(
            cache_key.as_ref(),
            version,
            total_rows,
            annotated_total,
            || {
                let selected = SelectedRows::new(total_rows, &cached.ids);
                count_matching_flags_on(&tx, |id| selected.contains(id), job)
            },
        )?;
        tx.commit().map_err(anyhow::Error::from)?;
        drop(db);
        let rows = read_page(row_ids, prepared)?;
        return Ok(QueryRowsResponse {
            rows,
            reads_tags,
            annotation_revision: version.revision,
            annotated_total,
            annotated_filtered,
            total_rows,
            total_filtered_rows: cached.ids.len(),
            result_token: cached.result_token,
            offset,
            matching_selected_row_ids: selected_row_ids
                .map(|ids| select_result_rows(ids, &cached.ids, SelectionMode::Reconcile, job))
                .transpose()?,
        });
    }

    job.check_cancelled()?;
    let snapshot = (load_flags_on(&tx)?, version);
    tx.commit().map_err(anyhow::Error::from)?;
    drop(db);
    let target = project_target::resolve_project_target_with_metadata(
        store,
        &meta,
        &payload.spec,
        &columns,
        snapshot,
        job,
    )?;
    job.check_cancelled()?;
    let filtered_ids = target.ids;
    let annotated_filtered = target.annotated_filtered;
    let annotated_total = target.annotated_total;

    let row_ids = &filtered_ids[page.range(filtered_ids.len())?];
    let prepared = page.prepare(
        store,
        &meta,
        row_ids,
        PageAnnotations::Snapshot(&target.flags),
        job,
    )?;
    let rows = read_page(row_ids, prepared)?;

    Ok(QueryRowsResponse {
        rows,
        reads_tags,
        annotation_revision: target.annotation_version.revision,
        result_token: target.result_token,
        annotated_total,
        annotated_filtered,
        total_rows,
        total_filtered_rows: filtered_ids.len(),
        offset,
        matching_selected_row_ids: selected_row_ids
            .map(|ids| select_result_rows(ids, &filtered_ids, SelectionMode::Reconcile, job))
            .transpose()?,
    })
}

/// Never discard an explicit selection and silently act on a wider result.
pub(crate) fn scope_rows(
    scope: &str,
    rows: Option<Vec<usize>>,
    expected: Option<&str>,
) -> Result<Vec<usize>, AppError> {
    if scope == "all" && expected.is_some() {
        return Err(AppError::InvalidInput(
            "expectedResultToken requires a result-based scope.".into(),
        ));
    }
    if rows.is_some() && matches!(scope, "filtered" | "all") {
        return Err(AppError::InvalidInput(
            "rowIndices requires export scope 'selected', bulk target 'selection', or 'filteredExcept' for exclusions.".into(),
        ));
    }
    let rows = rows.unwrap_or_default();
    if rows.is_empty() {
        match scope {
            "selected" | "selection" => {
                return Err(AppError::InvalidInput("Select at least one row.".into()))
            }
            "filteredExcept" => {
                return Err(AppError::InvalidInput(
                    "Missing excluded row indices.".into(),
                ))
            }
            _ => {}
        }
    }
    Ok(rows)
}

pub(crate) enum SelectionMode {
    Reconcile,
    Include,
    Exclude,
}

/// Refreshes may drop stale IDs. Writes must match every requested ID.
pub(crate) fn select_result_rows(
    selected: &[usize],
    result: &[usize],
    mode: SelectionMode,
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    let count = match mode {
        SelectionMode::Exclude => result.len().saturating_sub(selected.len()),
        _ => selected.len().min(result.len()),
    };
    let mut rows = Vec::with_capacity(count);
    let exclude = matches!(mode, SelectionMode::Exclude);
    let mut unchecked: std::collections::HashSet<_> = selected.iter().copied().collect();
    for (position, &id) in result.iter().enumerate() {
        if !exclude && unchecked.is_empty() {
            break;
        }
        if position.is_multiple_of(4096) {
            job.check_cancelled()?;
        }
        if unchecked.remove(&id) != exclude {
            rows.push(id);
        }
    }
    if !unchecked.is_empty() && !matches!(mode, SelectionMode::Reconcile) {
        return Err(AppError::StaleResult(
            crate::error::messages::SELECTION_CHANGED,
        ));
    }
    Ok(rows)
}

pub(super) fn source_rows(mut rows: Vec<usize>, total: usize) -> Result<Vec<usize>, AppError> {
    rows.sort_unstable();
    rows.dedup();
    if let Some(index) = rows.last().filter(|&&index| index >= total) {
        return Err(AppError::NotFound(format!(
            "Row index out of range: {index}."
        )));
    }
    Ok(rows)
}
