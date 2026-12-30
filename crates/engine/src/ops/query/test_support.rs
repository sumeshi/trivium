use super::{
    search::PreparedQuery,
    sort::sort_row_indices,
    target::{QuerySpec, RowMatcher},
};
use crate::{
    error::AppError, jobs::JobContext, models::FlagEntry, storage::AnnotationVersion,
    store::ProjectsStore,
};
use polars::prelude::DataFrame;
use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use uuid::Uuid;

static RESOLVE_COUNT: AtomicU64 = AtomicU64::new(0);

pub fn resolve_count() -> u64 {
    RESOLVE_COUNT.load(Ordering::Relaxed)
}
pub fn reset_resolve_count() {
    RESOLVE_COUNT.store(0, Ordering::Relaxed);
}
pub(super) fn record_resolution() {
    RESOLVE_COUNT.fetch_add(1, Ordering::Relaxed);
}

/// Rows selected by a `QuerySpec`, in display order, plus annotation counts
/// that share the query path's definitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTarget {
    /// Original row ids in display order.
    pub filtered: Vec<usize>,
    /// Rows with a non-empty user flag inside `filtered`.
    pub annotated_filtered: usize,
    /// Rows with a non-empty user flag in the whole project.
    pub annotated_total: usize,
}

/// Resolves a `QuerySpec` to original row ids in display order.
///
/// The in-memory/reference path shares membership evaluation with persisted
/// batch searches. Output-column restrictions never change the search scope.
pub fn resolve_target(
    df: &DataFrame,
    spec: &QuerySpec,
    all_columns: &[String],
    flags: &HashMap<usize, FlagEntry>,
    job: &JobContext,
) -> Result<ResolvedTarget, AppError> {
    spec.validate_filter()?;
    // An empty search scope is the same as "every data column".
    let search_columns = spec
        .filters
        .search_columns
        .as_deref()
        .filter(|requested| !requested.is_empty());
    let prepared = PreparedQuery::prepare(
        all_columns,
        search_columns,
        spec.filters.search.as_deref(),
        spec.filters.condition.as_ref(),
    )?;
    record_resolution();
    let mut filtered = Vec::new();
    let annotated_filtered = RowMatcher {
        prepared: &prepared,
        flags,
        filter: spec.filters.annotation_filter()?,
    }
    .append_matching_rows(df, 0, None, &mut filtered, job)?;
    let filtered = sort_row_indices(
        df,
        filtered,
        spec.sort_key.as_deref(),
        spec.sort_direction.as_deref(),
        None,
        job,
    )?;
    Ok(ResolvedTarget {
        filtered,
        annotated_filtered,
        annotated_total: flags
            .iter()
            .filter(|(index, entry)| **index < df.height() && entry.is_flagged())
            .count(),
    })
}

pub struct ResolvedProjectTarget {
    pub ids: Arc<Vec<usize>>,
    pub annotated_total: usize,
    pub annotated_filtered: usize,
    pub annotation_version: AnnotationVersion,
}

pub fn resolve_project_target(
    store: &ProjectsStore,
    project_id: Uuid,
    spec: &QuerySpec,
    job: &JobContext,
) -> Result<ResolvedProjectTarget, AppError> {
    job.check_cancelled()?;
    let mut project = store.open_project_data(&project_id)?;
    let mut spec = spec.clone();
    spec.resolve_search_labels(&project.meta.columns)?;
    let read = project.db.read_annotations()?;
    let (key, mut result) = super::ordered_rows(
        store,
        &project.meta,
        &project.revision,
        &spec,
        &read,
        None,
        job,
    )?;
    let annotated_filtered =
        result.filtered_flag_count(key.as_ref(), &read, project.meta.total_records, job)?;
    read.snapshot.verify()?;
    project.revision.verify()?;
    Ok(ResolvedProjectTarget {
        ids: result.ids.into_ids(),
        annotated_total: read.state.flagged_count,
        annotated_filtered,
        annotation_version: read.state.version,
    })
}
