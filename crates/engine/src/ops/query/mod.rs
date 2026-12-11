mod labels;
mod locate;
mod page;
mod page_read;
mod project_target;
mod result_cache;
mod search;
mod singleflight;
mod sort;
mod stream;
mod target;

pub(super) use labels::{resolve_search_column, rewrite_search_scopes};
pub use locate::{
    locate_project_row, locate_project_row_with_job, LocateRowPayload, LocateRowResponse,
};
pub(crate) use page::materialize_page_rows;
pub(super) use project_target::resolve_project_target_and_meta;
pub use project_target::{resolve_project_target, ResolvedProjectTarget};
pub(crate) use result_cache::cache_remove_project;
pub use result_cache::{clear_result_cache, result_cache_stats, ResultCacheStats};
pub(crate) use sort::cancellable_order;
pub use target::{
    reset_resolve_count, resolve_count, resolve_target, spec_token_json, QueryFilters, QuerySpec,
    ResolvedTarget,
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, ProjectRow},
    project_io::{
        is_internal_column, read_page_dataframe_with_job, read_page_rows_dataframe_with_job,
        read_project_schema_and_row_count, ProjectColumns, INTERNAL_ORIGINAL, INTERNAL_ROW_ID,
    },
    storage::{load_flag_snapshot_on, load_page_flag_snapshot_on, project_revision_on},
    store::ProjectsStore,
};

pub(super) use self::page_read::is_unconditional_page;
use self::page_read::{apply_page_colors, load_page_color_rules};
use super::util::DEFAULT_PAGE_SIZE;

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

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct QueryRowsResponse {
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
    mut payload: QueryRowsPayload,
    page_columns: Option<&[String]>,
    selected_row_ids: Option<&[usize]>,
    job: &JobContext,
) -> Result<QueryRowsResponse, AppError> {
    job.check_cancelled()?;
    job.report_progress(0, Some(3), Some("Reading project metadata".into()));
    let (meta, mut db) = store
        .open_project(&payload.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;
    payload.spec.resolve_search_labels(&meta.columns)?;
    let project_dir = store.project_dir(&meta.id);
    let parquet_path = project_dir.join("data.parquet");
    if !parquet_path.exists() {
        return Err(AppError::Message("Project data file missing.".into()));
    }

    let (schema_columns, total_rows) =
        read_project_schema_and_row_count(&parquet_path).map_err(AppError::from)?;
    let columns: Vec<String> = schema_columns
        .iter()
        .filter(|name| !is_internal_column(name))
        .cloned()
        .collect();
    // CSV originals are arrays of source strings and CSV cells are never null,
    // so the page does not need `__original` to classify them. JSON cells use
    // the original object to separate null from a missing key and preserve
    // the per-cell JSON type.
    let needs_original = meta.source_format.as_deref() != Some("csv");
    let project_columns = ProjectColumns::from_meta(&meta);
    let known_columns: std::collections::HashSet<&str> =
        columns.iter().map(String::as_str).collect();
    let requested = page_columns
        .map(|names| {
            let mut requested = std::collections::HashSet::new();
            for name in names {
                if !known_columns.contains(name.as_str()) {
                    return Err(AppError::Message(format!("Unknown page column: {name:?}.")));
                }
                if !requested.insert(name.as_str()) {
                    return Err(AppError::Message(format!(
                        "Duplicate page column: {name:?}."
                    )));
                }
            }
            Ok(requested)
        })
        .transpose()?;
    // Hidden columns are presentation-only. The page captures the visible
    // columns, then `__original` (for missing/null cell kinds) and `__rowid`
    // (to keep a non-empty projection when every data column is hidden).
    let visible_columns: Vec<ColumnMeta> = project_columns
        .columns()
        .iter()
        .filter(|column| known_columns.contains(column.id.as_str()))
        .filter(|column| {
            requested
                .as_ref()
                .is_none_or(|ids| ids.contains(column.id.as_str()))
        })
        .cloned()
        .collect();

    let color_rules = load_page_color_rules(&db, &project_dir, &columns);
    let mut page_projection: Vec<String> = visible_columns
        .iter()
        .map(|column| column.id.clone())
        .collect();
    if needs_original && !visible_columns.is_empty() {
        page_projection.push(INTERNAL_ORIGINAL.to_string());
    }
    // Color rules may read a hidden column. Add only rule columns that are not
    // already part of the visible projection; they are evaluated separately
    // and never become row data or cells.
    if !color_rules.is_empty() {
        let mut projected: std::collections::HashSet<_> = page_projection.iter().cloned().collect();
        for column in color_rules.iter().flat_map(|rule| &rule.columns) {
            if projected.insert(column.clone()) {
                page_projection.push(column.clone());
            }
        }
    }
    page_projection.push(INTERNAL_ROW_ID.to_string());

    let offset = payload.offset.unwrap_or(0);
    let limit = payload.limit.unwrap_or(DEFAULT_PAGE_SIZE).max(1);

    // An unconditional, unsorted table has a known order: original row ids.
    // It needs neither search/sort resolution nor a full frame read.
    if is_unconditional_page(&payload.spec) {
        job.check_cancelled()?;
        let start = offset.min(total_rows);
        let end = start.saturating_add(limit).min(total_rows);
        let row_ids: Vec<usize> = (start..end).collect();
        let (page_flags, annotated_total, page_revision) =
            load_page_flag_snapshot_on(&mut db, &row_ids).map_err(AppError::from)?;
        // Close SQLite before decoding evidence. An open handle can block a
        // concurrent case directory rename on Windows even after commit.
        drop(db);
        job.report_progress(1, Some(3), Some("Reading page".into()));
        let page_df =
            read_page_dataframe_with_job(&parquet_path, &page_projection, start, limit, job)
                .map_err(AppError::from)?;

        job.check_cancelled()?;
        if !store
            .database_path(&meta.id)
            .try_exists()
            .map_err(anyhow::Error::from)?
        {
            return Err(AppError::Message("Project not found.".into()));
        }
        job.report_progress(2, Some(3), Some("Building page".into()));
        let mut rows =
            page::materialize_page_rows(&page_df, &row_ids, &visible_columns, &page_flags, &meta)?;
        apply_page_colors(&mut rows, &page_df, &color_rules, &meta, job)?;

        job.report_progress(3, Some(3), Some("Rows ready".into()));
        return Ok(QueryRowsResponse {
            rows,
            annotation_revision: page_revision,
            annotated_total,
            annotated_filtered: annotated_total,
            total_rows,
            total_filtered_rows: total_rows,
            offset,
            matching_selected_row_ids: selected_row_ids
                .map(|ids| ids.iter().copied().filter(|&id| id < total_rows).collect()),
        });
    }

    // The annotation revision is part of the key only when the resolved ids
    // depend on annotations. Data-only results keep their ids but compare the
    // revision on a hit to refresh the result-internal annotated count.
    let annotation_revision = result_cache::spec_depends_on_annotations(&payload.spec)
        .then(|| project_revision_on(&db))
        .transpose()
        .map_err(AppError::from)?;
    let annotation_token = annotation_revision.map(|revision| revision.to_string());
    let cache_key = result_cache::query_cache_key(
        meta.id,
        &payload.spec,
        &parquet_path,
        meta.datetime_formats.as_ref(),
        annotation_token,
    );

    if let Some(cached) = cache_key
        .as_ref()
        .and_then(result_cache::cache_lookup_if_present)
    {
        job.check_cancelled()?;
        let row_ids = page_row_ids(&cached.ids, offset, limit);
        let (page_flags, annotated_total, page_revision) =
            load_page_flag_snapshot_on(&mut db, row_ids).map_err(AppError::from)?;
        // A concurrent annotation edit must not combine old membership/counts
        // with new page flags. The shared snapshot resolver handles that case.
        let membership_current =
            annotation_revision.is_none_or(|revision| page_revision == revision);
        if membership_current
            && (cached.ids.len() == total_rows || cached.annotation_revision == page_revision)
        {
            drop(db);
            job.report_progress(1, Some(3), Some("Reusing query result".into()));
            let page_df =
                read_page_rows_dataframe_with_job(&parquet_path, &page_projection, row_ids, job)
                    .map_err(AppError::from)?;
            job.check_cancelled()?;
            job.report_progress(2, Some(3), Some("Building page".into()));
            let mut rows = page::materialize_page_rows(
                &page_df,
                row_ids,
                &visible_columns,
                &page_flags,
                &meta,
            )?;
            apply_page_colors(&mut rows, &page_df, &color_rules, &meta, job)?;

            let annotated_filtered = if cached.ids.len() == total_rows {
                annotated_total
            } else {
                cached.annotated_filtered
            };

            job.report_progress(3, Some(3), Some("Rows ready".into()));
            return Ok(QueryRowsResponse {
                rows,
                annotation_revision: page_revision,
                annotated_total,
                annotated_filtered,
                total_rows,
                total_filtered_rows: cached.ids.len(),
                offset,
                matching_selected_row_ids: selected_row_ids
                    .map(|ids| selected_in_result(ids, &cached.ids, job))
                    .transpose()?,
            });
        }
    }

    job.check_cancelled()?;
    let snapshot = load_flag_snapshot_on(&mut db).map_err(AppError::from)?;
    drop(db);
    let target = project_target::resolve_project_target_with_metadata(
        store,
        &meta,
        &payload.spec,
        columns,
        total_rows,
        snapshot,
        job,
    )?;
    job.check_cancelled()?;
    let filtered_ids = target.ids;
    let annotated_filtered = target.annotated_filtered;
    let annotated_total = target.annotated_total;

    let row_ids = page_row_ids(&filtered_ids, offset, limit);
    job.report_progress(2, Some(3), Some("Building page".into()));
    let page_df = read_page_rows_dataframe_with_job(&parquet_path, &page_projection, row_ids, job)
        .map_err(AppError::from)?;
    let mut rows =
        page::materialize_page_rows(&page_df, row_ids, &visible_columns, &target.flags, &meta)?;
    apply_page_colors(&mut rows, &page_df, &color_rules, &meta, job)?;

    job.report_progress(3, Some(3), Some("Rows ready".into()));

    Ok(QueryRowsResponse {
        rows,
        annotation_revision: target.annotation_revision,
        annotated_total,
        annotated_filtered,
        total_rows,
        total_filtered_rows: filtered_ids.len(),
        offset,
        matching_selected_row_ids: selected_row_ids
            .map(|ids| selected_in_result(ids, &filtered_ids, job))
            .transpose()?,
    })
}

fn page_row_ids(ids: &[usize], offset: usize, limit: usize) -> &[usize] {
    let start = offset.min(ids.len());
    let end = start.saturating_add(limit).min(ids.len());
    &ids[start..end]
}

pub(super) fn selected_in_result(
    selected: &[usize],
    result: &[usize],
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    let mut unchecked: std::collections::HashSet<_> = selected.iter().copied().collect();
    let mut matching = Vec::new();
    for (position, &id) in result.iter().enumerate() {
        if unchecked.is_empty() {
            break;
        }
        if position.is_multiple_of(4096) {
            job.check_cancelled()?;
        }
        if unchecked.remove(&id) {
            matching.push(id);
        }
    }
    Ok(matching)
}
