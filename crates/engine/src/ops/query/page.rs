use std::{collections::HashSet, ops::Range};

use polars::prelude::*;

use super::{result_cache, RowSet};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, ProjectMeta, ProjectRow};
use crate::ops::row_set::SelectedRows;
use crate::search::trim_search_text;
use crate::source_identity::DataRevision;
use crate::value_utils::{CellColumns, ProjectCells};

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

pub(crate) fn page_projection<'a>(
    meta: &'a ProjectMeta,
    page_columns: Option<&[String]>,
) -> Result<(Vec<&'a ColumnMeta>, Vec<String>), AppError> {
    let visible: Vec<_> = match page_columns {
        None => meta.columns.iter().collect(),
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
                .collect()
        }
    };
    let projection = CellColumns::projection(meta, visible.iter().copied());
    Ok((visible, projection))
}

const ANALYSIS_COUNT_MISMATCH: &str = "Analysis page does not match the selected row count.";
const MAX_ANALYSIS_IDS: usize = 64 * 1024 * 1024 / size_of::<usize>();

pub(in crate::ops) enum AnalysisIds {
    Ordered(Vec<usize>),
    Bitmap { count: usize, words: Vec<u64> },
}

impl AnalysisIds {
    fn len(&self) -> usize {
        match self {
            Self::Ordered(ids) => ids.len(),
            Self::Bitmap { count, .. } => *count,
        }
    }

    fn page(
        self,
        rows: usize,
        range: Range<usize>,
        budget: usize,
        job: &JobContext,
    ) -> Result<(Vec<usize>, Option<RowSet>), AppError> {
        let count = self.len();
        let missing = rows
            .checked_sub(count)
            .ok_or_else(|| AppError::Message(ANALYSIS_COUNT_MISMATCH.into()))?;
        let stored = count.min(missing);
        let stream = stored >= budget;
        let result = match self {
            Self::Ordered(ids) => {
                // A complement can preserve chronological order only in source order.
                if stream || (count >= budget && !ids.is_sorted()) {
                    return Ok((ids[range].to_vec(), None));
                }
                RowSet::matches(ids, rows, job)?
            }
            Self::Bitmap { words, .. } => {
                let excluded = !stream && stored < count;
                let wanted = if stream { range.clone() } else { 0..stored };
                let ids = SelectedRows::bitmap_ids(&words, rows, excluded, wanted.clone(), job)?;
                if ids.len() != wanted.len() {
                    return Err(AppError::Message(ANALYSIS_COUNT_MISMATCH.into()));
                }
                if stream {
                    return Ok((ids, None));
                }
                RowSet::ordered(rows, ids, excluded)
            }
        };
        Ok((result.page(range).into_owned(), Some(result)))
    }
}

pub(in crate::ops) fn analysis_ids(
    revision: &DataRevision,
    meta: &ProjectMeta,
    selection: &impl serde::Serialize,
    range: impl FnOnce(usize) -> Result<Range<usize>, AppError>,
    job: &JobContext,
    resolve: impl FnOnce() -> Result<AnalysisIds, AppError>,
) -> Result<(usize, Vec<usize>), AppError> {
    let key = result_cache::analysis_cache_key(meta, revision, selection);
    if let Some(cached) = key.as_ref().and_then(result_cache::cache_lookup) {
        let total = cached.ids.len();
        return Ok((total, cached.ids.page(range(total)?).into_owned()));
    }
    let selected = resolve()?;
    job.check_cancelled()?;
    revision.verify()?;
    let total = selected.len();
    let budget = if key.is_some() { MAX_ANALYSIS_IDS } else { 0 };
    let (requested, cached) = selected.page(meta.total_records, range(total)?, budget, job)?;
    job.check_cancelled()?;
    if let (Some(key), Some(rows)) = (key, cached) {
        result_cache::cache_store(key, result_cache::CachedResult::new(rows, 0, None))?;
    }
    Ok((total, requested))
}

pub(super) fn fill_page_rows(
    df: &DataFrame,
    rows: &mut [ProjectRow],
    cells: &ProjectCells<'_>,
) -> Result<(), AppError> {
    if df.height() != rows.len() {
        return Err(AppError::Message(
            "Page row count does not match the selected row ids.".into(),
        ));
    }
    let bindings = cells.bind(df)?;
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
    fn analysis_pages_budget_stored_ids_and_keep_the_requested_order() {
        let job = JobContext::none();
        for all in [
            AnalysisIds::Ordered((0..64).collect()),
            AnalysisIds::Bitmap {
                count: 64,
                words: vec![u64::MAX],
            },
        ] {
            let (last, cache) = all.page(64, 62..64, 64, &job).unwrap();
            assert_eq!(last, [62, 63]);
            assert_eq!(cache.unwrap().heap_bytes(), 0);
        }

        for budget in [2, 3] {
            for dense in [
                AnalysisIds::Ordered((1..68).filter(|&i| i != 65).collect()),
                AnalysisIds::Bitmap {
                    count: 66,
                    words: vec![u64::MAX - 1, 0b1101],
                },
            ] {
                let (page, cache) = dense.page(68, 62..66, budget, &job).unwrap();
                assert_eq!(page, [63, 64, 66, 67]);
                assert_eq!(cache.is_some(), budget > 2);
                if let Some(cache) = cache {
                    assert_eq!(cache.heap_bytes(), 2 * size_of::<usize>());
                    assert_eq!(&*cache.page(0..2), [1, 2]);
                }
            }
        }

        for budget in [3, 4] {
            let (page, cache) = AnalysisIds::Ordered(vec![2, 0, 1])
                .page(3, 0..2, budget, &job)
                .unwrap();
            assert_eq!(page, [2, 0]);
            assert_eq!(cache.map(|rows| rows.at(2)), (budget > 3).then_some(1));
        }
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
