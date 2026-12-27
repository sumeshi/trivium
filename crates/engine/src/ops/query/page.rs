use std::{collections::HashSet, sync::Arc};

use polars::prelude::*;

use super::result_cache;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, ProjectMeta, ProjectRow};
use crate::ops::rows::{check_all_size, RowPage};
use crate::search::trim_search_text;
use crate::source_identity::DataRevision;
use crate::value_utils::CellColumns;

pub(in crate::ops) fn is_unconditional_page(spec: &super::target::QuerySpec) -> bool {
    let filters = &spec.filters;
    filters
        .search
        .as_deref()
        .map(trim_search_text)
        .is_none_or(str::is_empty)
        && spec
            .sort_key
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
        && filters.condition.is_none()
        && !filters.filters_flags_or_bookmarks()
}

pub(crate) fn page_projection(
    meta: &ProjectMeta,
    page_columns: Option<&[String]>,
) -> Result<(Vec<ColumnMeta>, Vec<String>), AppError> {
    let visible: Vec<_> = match page_columns {
        None => meta.columns.clone(),
        Some(names) => {
            let mut requested = HashSet::new();
            for name in names {
                let canonical = &meta
                    .column(name)
                    .ok_or_else(|| AppError::NotFound(format!("Unknown page column: {name:?}.")))?
                    .id;
                if !requested.insert(canonical) {
                    return Err(AppError::InvalidInput(format!(
                        "Duplicate page column: {name:?}."
                    )));
                }
            }
            meta.columns
                .iter()
                .filter(|column| requested.contains(&column.id))
                .cloned()
                .collect()
        }
    };
    let projection = CellColumns::projection(meta, &visible);
    Ok((visible, projection))
}

const ANALYSIS_COUNT_MISMATCH: &str = "Analysis page does not match the selected row count.";

fn collect_bounded_analysis_ids<I: Iterator<Item = usize>>(
    total: usize,
    columns: usize,
    selected: I,
) -> Result<Vec<usize>, AppError> {
    check_all_size(total, columns)?;
    Ok(selected.take(total + 1).collect())
}

fn analysis_cacheable(total: usize) -> bool {
    total < result_cache::MAX_RESULT_BYTES / size_of::<usize>()
}

pub(in crate::ops) fn analysis_page_ids<I: Iterator<Item = usize>>(
    revision: &DataRevision,
    meta: &ProjectMeta,
    selection: &impl serde::Serialize,
    page: &RowPage,
    job: &JobContext,
    resolve: impl FnOnce() -> Result<(usize, I), AppError>,
) -> Result<(usize, Vec<usize>), AppError> {
    let key = result_cache::analysis_cache_key(meta, revision, selection);
    if let Some(cached) = key.as_ref().and_then(result_cache::cache_lookup) {
        let total = cached.ids.len();
        return Ok((total, cached.ids.page(page.range(total)?).into_owned()));
    }
    let (total, selected) = resolve()?;
    job.check_cancelled()?;
    let range = page.range(total)?;
    let mismatch = || AppError::Message(ANALYSIS_COUNT_MISMATCH.into());
    // Keep oversized duplicate selections streaming from their compact bitmap.
    let Some(key) = key.filter(|_| analysis_cacheable(total)) else {
        let ids: Vec<_> = selected.skip(range.start).take(range.len()).collect();
        job.check_cancelled()?;
        if ids.len() != range.len() {
            return Err(mismatch());
        }
        return Ok((total, ids));
    };
    let ids: Vec<_> = selected.collect();
    job.check_cancelled()?;
    if ids.len() != total {
        return Err(mismatch());
    }
    let requested = ids[range].to_vec();
    result_cache::cache_store(key, result_cache::CachedResult::new(ids, 0, None))?;
    Ok((total, requested))
}

pub(in crate::ops) fn analysis_all_ids<I: Iterator<Item = usize>>(
    revision: &DataRevision,
    meta: &ProjectMeta,
    selection: &impl serde::Serialize,
    columns: usize,
    job: &JobContext,
    resolve: impl FnOnce() -> Result<(usize, I), AppError>,
) -> Result<Arc<Vec<usize>>, AppError> {
    let key = result_cache::analysis_cache_key(meta, revision, selection);
    if let Some(cached) = key.as_ref().and_then(result_cache::cache_lookup) {
        check_all_size(cached.ids.len(), columns)?;
        return Ok(cached.ids.into_ids());
    }
    let (total, selected) = resolve()?;
    job.check_cancelled()?;
    let ids = collect_bounded_analysis_ids(total, columns, selected)?;
    job.check_cancelled()?;
    if ids.len() != total {
        return Err(AppError::Message(ANALYSIS_COUNT_MISMATCH.into()));
    }
    let Some(key) = key.filter(|_| analysis_cacheable(total)) else {
        return Ok(Arc::new(ids));
    };
    let cached = result_cache::CachedResult::new(ids, 0, None);
    let ids = cached.ids.clone().into_ids();
    result_cache::cache_store(key, cached)?;
    Ok(ids)
}

pub(super) fn fill_page_rows(
    df: &DataFrame,
    rows: &mut [ProjectRow],
    columns: &[ColumnMeta],
    meta: &ProjectMeta,
) -> Result<(), AppError> {
    if df.height() != rows.len() {
        return Err(AppError::Message(
            "Page row count does not match the selected row ids.".into(),
        ));
    }
    let bindings = CellColumns::for_project(df, columns, meta)?;
    for (position, row) in rows.iter_mut().enumerate() {
        row.cells = bindings.build_row(position)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::query::{QueryFilters, QuerySpec};

    #[test]
    fn oversized_all_results_fail_before_collecting_ids() {
        assert!(check_all_size(100_000, 1).is_ok());
        let error = collect_bounded_analysis_ids(
            100_001,
            1,
            std::iter::from_fn(|| -> Option<usize> {
                panic!("oversized result must not materialize ids")
            }),
        )
        .unwrap_err();
        assert!(error.to_string().contains("Result exceeds 200,000"));
    }

    #[test]
    fn bom_only_search_is_unconditional_like_empty_search() {
        let mut spec = QuerySpec {
            filters: QueryFilters {
                search: Some("\u{feff} \u{85}".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(is_unconditional_page(&spec));
        spec.filters.search = Some("\u{feff}alpha".into());
        assert!(!is_unconditional_page(&spec));
    }
}
