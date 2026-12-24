use std::{collections::HashSet, sync::Arc};

use polars::prelude::*;

use super::result_cache;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, ProjectMeta, ProjectRow};
use crate::ops::rows::RowPage;
use crate::search::trim_search_text;
use crate::store::ProjectsStore;
use crate::value_utils::CellColumns;

/// Parse once per query population, rather than splitting a combination for
/// every row. Unknown options must never expand a filtered operation to all rows.
#[derive(Clone, Copy, Debug)]
pub(super) struct FlagFilterMask(u8);

impl FlagFilterMask {
    const ALL: Self = Self(1 | 2 | 4 | 8);

    pub(super) fn parse(filter: Option<&str>) -> Result<Self, AppError> {
        let filter = filter.unwrap_or("all");
        match filter {
            "all" => return Ok(Self::ALL),
            "empty" => return Ok(Self(0)),
            _ => {}
        }
        let mut mask = 0;
        let mut previous = 0;
        for token in filter.split('|') {
            let population = match token {
                "safe" => 1,
                "suspicious" => 2,
                "critical" => 4,
                "none" => 8,
                invalid => {
                    return Err(AppError::InvalidInput(format!(
                        "Invalid flag filter value: {invalid:?}."
                    )))
                }
            };
            if population <= previous {
                return Err(AppError::InvalidInput(format!(
                    "Invalid flag filter value: {filter:?}. Select each flag once in canonical order."
                )));
            }
            mask |= population;
            previous = population;
        }
        Ok(Self(mask))
    }

    pub(super) fn matches_population(&self, population: u8) -> bool {
        self.0 & population != 0
    }

    pub(super) fn is_unrestricted(&self) -> bool {
        self.0 == Self::ALL.0
    }
}

/// Match canonical persisted flags without allocating a String.
pub(super) fn flag_population(flag: &str) -> u8 {
    match flag {
        "safe" => 1,
        "suspicious" => 2,
        "critical" => 4,
        _ => 8,
    }
}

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

pub(super) fn is_unrestricted_flag_filter(filter: Option<&str>) -> bool {
    FlagFilterMask::parse(filter).is_ok_and(|filter| filter.is_unrestricted())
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
pub(in crate::ops) const MAX_ANALYSIS_ALL_ITEMS: usize = 200_000;
pub(in crate::ops) const ANALYSIS_ALL_TOO_LARGE: &str = "Result exceeds 200,000 rows plus cells or 64 MiB of text. Use offset and limit or reduce pageColumns.";

fn collect_bounded_analysis_ids<I: Iterator<Item = usize>>(
    total: usize,
    selected: I,
) -> Result<Vec<usize>, AppError> {
    if total > MAX_ANALYSIS_ALL_ITEMS {
        return Err(AppError::InvalidInput(ANALYSIS_ALL_TOO_LARGE.into()));
    }
    Ok(selected.collect())
}

fn analysis_cacheable(total: usize) -> bool {
    total < result_cache::MAX_RESULT_BYTES / size_of::<usize>()
}

pub(in crate::ops) fn analysis_page_ids<I: Iterator<Item = usize>>(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    selection: &impl serde::Serialize,
    page: &RowPage,
    job: &JobContext,
    resolve: impl FnOnce() -> Result<(usize, I), AppError>,
) -> Result<(usize, Vec<usize>), AppError> {
    let path = store.project_dir(&meta.id).join("data.parquet");
    let key = result_cache::analysis_cache_key(meta, &path, selection);
    if let Some(cached) = key.as_ref().and_then(result_cache::cache_lookup) {
        let total = cached.ids.len();
        return Ok((total, cached.ids[page.range(total)?].to_vec()));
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
    let mut ids: Vec<_> = selected.collect();
    job.check_cancelled()?;
    if ids.len() != total {
        return Err(mismatch());
    }
    ids.shrink_to_fit();
    let requested = ids[range].to_vec();
    result_cache::cache_store(key, result_cache::CachedResult::new(ids, 0, None));
    Ok((total, requested))
}

pub(in crate::ops) fn analysis_all_ids<I: Iterator<Item = usize>>(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    selection: &impl serde::Serialize,
    job: &JobContext,
    resolve: impl FnOnce() -> Result<(usize, I), AppError>,
) -> Result<Arc<Vec<usize>>, AppError> {
    let path = store.project_dir(&meta.id).join("data.parquet");
    let key = result_cache::analysis_cache_key(meta, &path, selection);
    if let Some(cached) = key.as_ref().and_then(result_cache::cache_lookup) {
        if cached.ids.len() > MAX_ANALYSIS_ALL_ITEMS {
            return Err(AppError::InvalidInput(ANALYSIS_ALL_TOO_LARGE.into()));
        }
        return Ok(cached.ids);
    }
    let (total, selected) = resolve()?;
    job.check_cancelled()?;
    let ids = collect_bounded_analysis_ids(total, selected)?;
    job.check_cancelled()?;
    if ids.len() != total {
        return Err(AppError::Message(ANALYSIS_COUNT_MISMATCH.into()));
    }
    let Some(key) = key.filter(|_| analysis_cacheable(total)) else {
        return Ok(Arc::new(ids));
    };
    let mut ids = ids;
    ids.shrink_to_fit();
    let cached = result_cache::CachedResult::new(ids, 0, None);
    let ids = Arc::clone(&cached.ids);
    result_cache::cache_store(key, cached);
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
        let error = collect_bounded_analysis_ids(
            MAX_ANALYSIS_ALL_ITEMS + 1,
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
