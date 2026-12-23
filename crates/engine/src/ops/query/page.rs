use std::collections::{HashMap, HashSet};

use polars::prelude::*;

use crate::error::AppError;
use crate::flags::normalize_flag_value;
use crate::models::{ColumnMeta, FlagEntry, ProjectMeta, ProjectRow};
use crate::search::trim_search_text;
use crate::store::{ProjectsStore, RowOrigins};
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
                    return Err(AppError::Message(format!(
                        "Invalid flag filter value: {invalid:?}."
                    )))
                }
            };
            if population <= previous {
                return Err(AppError::Message(format!(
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
                    .ok_or_else(|| AppError::Message(format!("Unknown page column: {name:?}.")))?
                    .id;
                if !requested.insert(canonical) {
                    return Err(AppError::Message(format!(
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

/// Materializes a page from an already page-sized frame in display order.
///
/// `row_ids[position]` is the original row id for `df`'s row `position`.
pub fn materialize_page_rows(
    store: &ProjectsStore,
    df: &DataFrame,
    row_ids: &[usize],
    columns: &[ColumnMeta],
    flags: &HashMap<usize, FlagEntry>,
    meta: &ProjectMeta,
) -> Result<Vec<ProjectRow>, AppError> {
    if df.height() != row_ids.len() {
        return Err(AppError::Message(
            "Page row count does not match the selected row ids.".into(),
        ));
    }
    let cell_columns = CellColumns::for_project(df, columns, meta)?;
    let origins = store.row_origins(&meta.id);
    let mut rows = Vec::with_capacity(row_ids.len());
    for (position, &row_idx) in row_ids.iter().enumerate() {
        rows.push(materialize_row(
            &cell_columns,
            position,
            row_idx,
            flags.get(&row_idx),
            origins.as_deref(),
        )?);
    }
    Ok(rows)
}

pub(crate) fn materialize_row(
    columns: &CellColumns,
    position: usize,
    row_idx: usize,
    entry: Option<&FlagEntry>,
    origins: Option<&RowOrigins>,
) -> Result<ProjectRow, AppError> {
    Ok(ProjectRow {
        row_index: row_idx,
        origin: origins.map(|input| input.get(row_idx)).transpose()?,
        cells: columns.build_row(position)?,
        flag: entry
            .map(|entry| normalize_flag_value(&entry.flag))
            .unwrap_or_default(),
        memo: entry
            .and_then(|entry| entry.memo.clone())
            .filter(|memo| !memo.is_empty()),
        tags: entry.map(|entry| entry.tags.clone()).unwrap_or_default(),
        bookmarked: entry.is_some_and(|entry| entry.bookmarked),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::query::{QueryFilters, QuerySpec};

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
