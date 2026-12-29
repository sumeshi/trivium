use std::collections::HashMap;

use polars::prelude::DataFrame;
use serde::{Deserialize, Serialize};

use crate::condition::{Condition, Node, Op};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::FlagEntry;
use crate::ops::row_set::{RowSet, SelectedRows};

use super::search::PreparedQuery;

/// Filter criteria shared by table queries and population analyses.
///
/// `search_columns` is the search scope, not the visible or output columns.
/// `None` or an empty list means every data column.
#[derive(Debug, Clone, Default, Deserialize, Serialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct QueryFilters {
    #[serde(default)]
    pub search: Option<String>,
    #[serde(default, rename = "searchColumns")]
    pub search_columns: Option<Vec<String>>,
    #[serde(default)]
    pub condition: Option<Node>,
    #[serde(default, rename = "flagFilter")]
    pub flag_filter: Option<String>,
    #[serde(default, rename = "bookmarkedOnly")]
    pub bookmarked_only: Option<bool>,
}

/// Filters and row order for operations whose output follows table order.
#[derive(Debug, Clone, Default, Deserialize, Serialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct QuerySpec {
    #[serde(flatten)]
    pub filters: QueryFilters,
    #[serde(default, rename = "sortKey")]
    pub sort_key: Option<String>,
    #[serde(default, rename = "sortDirection")]
    pub sort_direction: Option<String>,
}

impl QueryFilters {
    pub(super) fn reads_tags(&self) -> bool {
        self.search
            .as_deref()
            .is_some_and(crate::search::search_reads_tags)
            || self.condition.as_ref().is_some_and(Node::reads_tags)
    }

    pub(super) fn annotation_fields(&self) -> crate::storage::AnnotationFields {
        crate::storage::AnnotationFields::Filter {
            tags: self.reads_tags(),
            bookmarks: self.bookmarked_only == Some(true),
        }
    }

    pub(super) fn filters_flags_or_bookmarks(&self) -> bool {
        !is_unrestricted_flag_filter(self.flag_filter.as_deref())
            || self.bookmarked_only == Some(true)
    }

    pub(super) fn annotation_filter(&self) -> Result<AnnotationFilter, AppError> {
        Ok(AnnotationFilter {
            mask: flag_mask(self.flag_filter.as_deref())?,
            bookmarks: self.bookmarked_only == Some(true),
        })
    }

    fn validate(&self) -> Result<(), AppError> {
        self.annotation_filter()?;
        crate::search::validate_search_query(self.search.as_deref().unwrap_or_default())
            .map_err(AppError::InvalidInput)
    }
}

impl QuerySpec {
    pub(in crate::ops) fn literal(value: &str) -> Self {
        Self::condition(Node::Condition(Condition {
            column: String::new(),
            op: Op::Contains,
            values: vec![value.to_owned()],
            negated: false,
        }))
    }

    pub(in crate::ops) fn condition(node: Node) -> Self {
        Self {
            filters: QueryFilters {
                condition: Some(node),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Validate options before a metadata/cache fast path can omit resolution.
    pub fn validate_filter(&self) -> Result<(), AppError> {
        if let Some(direction) = self.sort_direction.as_deref() {
            if !matches!(direction, "asc" | "desc") {
                return Err(AppError::InvalidInput(format!(
                    "Invalid sort direction {direction:?}. Use 'asc' or 'desc'."
                )));
            }
        }
        self.filters.validate()
    }
}

#[cfg(feature = "test-support")]
pub(super) fn count_flagged_rows(flags: &HashMap<usize, FlagEntry>, total_rows: usize) -> usize {
    flags
        .iter()
        .filter(|(index, entry)| **index < total_rows && entry.is_flagged())
        .count()
}

const UNFLAGGED: u8 = 8;
const ALL_FLAGS: u8 = 1 | 2 | 4 | UNFLAGGED;

fn flag_population(flag: &str) -> Option<u8> {
    match flag {
        "safe" => Some(1),
        "suspicious" => Some(2),
        "critical" => Some(4),
        _ => None,
    }
}

pub(super) fn is_unrestricted_flag_filter(filter: Option<&str>) -> bool {
    matches!(flag_mask(filter), Ok(ALL_FLAGS))
}

fn flag_mask(filter: Option<&str>) -> Result<u8, AppError> {
    let filter = filter.unwrap_or("all");
    match filter {
        "all" => return Ok(ALL_FLAGS),
        "empty" => return Ok(0),
        _ => {}
    }
    let mut mask = 0;
    let mut previous = 0;
    for token in filter.split('|') {
        let population = match token {
            "none" => UNFLAGGED,
            _ => flag_population(token).ok_or_else(|| {
                AppError::InvalidInput(format!("Invalid flag filter value: {token:?}."))
            })?,
        };
        if population <= previous {
            return Err(AppError::InvalidInput(format!(
                "Invalid flag filter value: {filter:?}. Select each flag once in canonical order."
            )));
        }
        mask |= population;
        previous = population;
    }
    Ok(mask)
}

#[derive(Clone, Copy, Debug)]
pub(super) struct AnnotationFilter {
    mask: u8,
    bookmarks: bool,
}

impl AnnotationFilter {
    pub(super) fn matches(self, flag: &str, bookmarked: bool) -> bool {
        (!self.bookmarks || bookmarked)
            && self.mask & flag_population(flag).unwrap_or(UNFLAGGED) != 0
    }

    fn accepts(self, entry: Option<&FlagEntry>) -> bool {
        match entry {
            Some(entry) => self.matches(&entry.flag, entry.bookmarked),
            None => self.matches("", false),
        }
    }
}

pub(super) struct RowMatcher<'a> {
    pub prepared: &'a PreparedQuery,
    pub annotations_only: bool,
    pub flags: &'a HashMap<usize, FlagEntry>,
    pub filter: AnnotationFilter,
}

impl RowMatcher<'_> {
    // A direct filter only needs the IDs that differ from an unannotated row.
    pub(super) fn sparse_annotations(
        &self,
        total: usize,
        direct: bool,
        job: &JobContext,
    ) -> Result<Option<(RowSet, usize)>, AppError> {
        let unannotated = self.filter.accepts(None);
        // Only build exclusions when they are guaranteed to be the smaller set.
        if unannotated && (!self.annotations_only || self.flags.len() >= total.div_ceil(2)) {
            return Ok(None);
        }
        // Sorting may still need a column after tag-only membership is known.
        let bound = self
            .prepared
            .predicate()
            .filter(|_| self.annotations_only)
            .map(|node| node.bind_columns(&|_| unreachable!("empty query projection")));
        let matches_tags = |tags: &[String]| match &bound {
            Some(node) => {
                node.eval_with_source(&[], &[], None, tags, Default::default(), &mut || {
                    job.check_cancelled()
                })
            }
            None => Ok(true),
        };
        let excluded = unannotated && matches_tags(&[])?;
        if excluded && !direct {
            return Ok(None);
        }
        let limit = if direct {
            total / 2
        } else {
            super::sparse_limit(total)
        };
        let mut ids = Vec::new();
        let mut annotated = 0;
        for (position, (&id, entry)) in self.flags.iter().enumerate() {
            if position.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            if id >= total {
                continue;
            }
            let accepted = self.filter.accepts(Some(entry)) && matches_tags(&entry.tags)?;
            annotated += usize::from(accepted && entry.is_flagged());
            if accepted != excluded {
                if ids.len() == limit {
                    return Ok(None);
                }
                ids.push(id);
            }
        }
        let ids = SelectedRows::ordered_ids(total, &ids, false, job)?;
        Ok(Some((RowSet::ordered(total, ids, excluded), annotated)))
    }

    pub(super) fn append_matching_rows(
        &self,
        frame: &DataFrame,
        row_offset: usize,
        candidates: Option<&[bool]>,
        output: &mut Vec<usize>,
        job: &JobContext,
    ) -> Result<usize, AppError> {
        // Only look up annotations before text matching when they can rule out unannotated rows.
        let annotation_eligible =
            if self.prepared.predicate().is_some() && !self.filter.accepts(None) {
                let mut eligible = Vec::with_capacity(frame.height());
                for index in 0..frame.height() {
                    if index.is_multiple_of(1024) {
                        job.check_cancelled()?;
                    }
                    eligible.push(
                        candidates.is_none_or(|rows| rows[index])
                            && self.filter.accepts(self.flags.get(&(row_offset + index))),
                    );
                }
                Some(eligible)
            } else {
                None
            };
        let eligible = annotation_eligible.as_deref().or(candidates);
        let mask = self
            .prepared
            .evaluate(frame, self.flags, row_offset, eligible, job)?;
        let mut annotated = 0;
        for index in 0..frame.height() {
            if index.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            if eligible.is_some_and(|rows| !rows[index])
                || mask.as_ref().is_some_and(|mask| !mask[index])
            {
                continue;
            }
            let row_id = row_offset + index;
            let entry = self.flags.get(&row_id);
            if annotation_eligible.is_none() && !self.filter.accepts(entry) {
                continue;
            }
            output.push(row_id);
            annotated += usize::from(entry.is_some_and(FlagEntry::is_flagged));
        }
        Ok(annotated)
    }
}
