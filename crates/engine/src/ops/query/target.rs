use std::collections::HashMap;

use polars::prelude::DataFrame;
use serde::{Deserialize, Serialize};

use crate::condition::{Condition, Node, Op};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::FlagEntry;

use super::page::{flag_population, FlagFilterMask};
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
        !super::page::is_unrestricted_flag_filter(self.flag_filter.as_deref())
            || self.bookmarked_only == Some(true)
    }

    fn validate(&self) -> Result<(), AppError> {
        FlagFilterMask::parse(self.flag_filter.as_deref())?;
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

/// Shared membership evaluation for an in-memory frame or one decoded batch.
/// Annotation IDs always refer to source rows, never positions within a batch.
#[allow(clippy::too_many_arguments)]
pub(super) fn append_matching_rows(
    frame: &DataFrame,
    row_offset: usize,
    spec: &QuerySpec,
    prepared: &PreparedQuery,
    flags: &HashMap<usize, FlagEntry>,
    candidates: Option<&[bool]>,
    output: &mut Vec<usize>,
    job: &JobContext,
) -> Result<usize, AppError> {
    let flag_filter = FlagFilterMask::parse(spec.filters.flag_filter.as_deref())?;
    // Unflagged selections commonly include most rows. Keep their late filter
    // rather than adding an annotation lookup for every nonmatching text row.
    let annotation_eligible = if prepared.has_predicate()
        && (spec.filters.bookmarked_only == Some(true) || !flag_filter.matches_population(8))
    {
        let mut eligible = Vec::with_capacity(frame.height());
        for index in 0..frame.height() {
            if index.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            if candidates.is_some_and(|candidates| !candidates[index]) {
                eligible.push(false);
                continue;
            }
            let entry = flags.get(&(row_offset + index));
            eligible.push(
                flag_filter
                    .matches_population(entry.map_or(8, |entry| flag_population(&entry.flag)))
                    && (spec.filters.bookmarked_only != Some(true)
                        || entry.is_some_and(|entry| entry.bookmarked)),
            );
        }
        Some(eligible)
    } else {
        None
    };
    let eligible = annotation_eligible.as_deref().or(candidates);
    let mask = prepared.evaluate(frame, flags, row_offset, eligible, job)?;
    let mut annotated = 0;
    for index in 0..frame.height() {
        if index.is_multiple_of(1024) {
            job.check_cancelled()?;
        }
        if eligible.is_some_and(|eligible| !eligible[index])
            || mask.as_ref().is_some_and(|mask| !mask[index])
        {
            continue;
        }
        let row_id = row_offset + index;
        let entry = flags.get(&row_id);
        let population = entry.map_or(8, |entry| flag_population(&entry.flag));
        if !flag_filter.matches_population(population)
            || (spec.filters.bookmarked_only == Some(true)
                && !entry.is_some_and(|entry| entry.bookmarked))
        {
            continue;
        }
        output.push(row_id);
        annotated += usize::from(population != 8);
    }
    Ok(annotated)
}
