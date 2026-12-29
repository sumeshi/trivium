use super::{
    search::PreparedQuery,
    sort::sort_row_indices,
    target::{count_flagged_rows, QuerySpec, RowMatcher},
};
use crate::{error::AppError, jobs::JobContext, models::FlagEntry};
use polars::prelude::DataFrame;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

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
        annotations_only: false,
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
        annotated_total: count_flagged_rows(flags, df.height()),
    })
}
