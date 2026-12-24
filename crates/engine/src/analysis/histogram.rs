use polars::prelude::Series;

use crate::{
    analysis::infer::{series_kind_for_rows_with_job, ColumnKind},
    jobs::JobContext,
    value_utils::json_kind,
};
mod annotated;
mod float;
mod integer;
mod tags;
mod values;

pub use annotated::histogram_series_annotated;
pub(crate) use annotated::histogram_series_annotated_kind;
use integer::IntegerBins;
use values::int_point;

pub const DEFAULT_BUCKETS: usize = 50;
/// Caller-controlled histogram output stays bounded, including empty buckets.
pub const MIN_HISTOGRAM_BUCKETS: usize = 1;
pub const MAX_HISTOGRAM_BUCKETS: usize = 4096;

#[derive(Clone, Copy)]
pub(crate) struct RowTags<'a>(Option<&'a [u8]>);

impl<'a> RowTags<'a> {
    pub(crate) const CSV: Self = Self(None);

    pub(crate) fn new(tags: Option<&'a [u8]>) -> Self {
        Self(tags)
    }

    pub(crate) fn get(self, row: usize) -> u8 {
        self.0.map_or(json_kind::CSV, |tags| tags[row])
    }
}

pub(crate) fn validate_bucket_count(buckets: usize) -> Result<(), String> {
    if buckets < MIN_HISTOGRAM_BUCKETS {
        return Err(format!(
            "Histogram supports at least {MIN_HISTOGRAM_BUCKETS} bucket."
        ));
    }
    if buckets > MAX_HISTOGRAM_BUCKETS {
        return Err(format!(
            "Histogram supports at most {MAX_HISTOGRAM_BUCKETS} buckets."
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct HistogramBucket {
    pub start: String,
    pub end: String,
    #[ts(type = "number")]
    pub count: u64,
    pub flags: HistogramFlags,
    pub end_inclusive: bool,
}

#[derive(Debug, Clone, Default, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct HistogramFlags {
    #[ts(type = "number")]
    pub safe: u64,
    #[ts(type = "number")]
    pub suspicious: u64,
    #[ts(type = "number")]
    pub critical: u64,
    #[ts(type = "number")]
    pub unflagged: u64,
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct HistogramRangeInfo {
    pub min: String,
    pub max: String,
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct HistogramTagSeries {
    pub tag: String,
    #[ts(type = "number[]")]
    pub counts: Vec<u64>,
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct HistogramTagBreakdown {
    /// Top tag names in the visible window and their independent row counts.
    pub series: Vec<HistogramTagSeries>,
    /// Rows without any tags, in histogram bucket order.
    #[ts(type = "number[]")]
    pub untagged: Vec<u64>,
    /// Distinct visible tag names outside the returned ranking.
    pub omitted_tags: usize,
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct Histogram {
    pub column: String,
    pub kind: String,
    pub buckets: Vec<HistogramBucket>,
    #[ts(type = "number")]
    pub missing: u64,
    /// Present values that could not be parsed under the requested interpretation.
    #[serde(default)]
    #[ts(type = "number")]
    pub invalid: u64,
    #[serde(default)]
    #[ts(type = "number")]
    pub outside: u64,
    pub full_range: Option<HistogramRangeInfo>,
    pub auto_focused: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub tags: Option<HistogramTagBreakdown>,
}

/// Equal-width buckets over the filtered row indexes. Every present value lands in one bucket.
pub fn histogram_series(
    column: &str,
    series: &Series,
    row_indices: &[usize],
    buckets: usize,
) -> Result<Histogram, String> {
    histogram_series_ranged(column, series, row_indices, buckets, None)
}

/// Like [`histogram_series`], but confines the buckets to `[min, max]`.
///
/// Numeric ranges accept integer and finite decimal bounds even when the
/// selected values are all integers. Datetime ranges use the shared datetime
/// formats. Values outside the window are counted in `outside`.
pub fn histogram_series_ranged(
    column: &str,
    series: &Series,
    row_indices: &[usize],
    buckets: usize,
    range: Option<(&str, &str)>,
) -> Result<Histogram, String> {
    validate_bucket_count(buckets)?;
    let job = crate::jobs::JobContext::none();
    histogram_series_ranged_kind(
        column,
        series,
        row_indices,
        buckets,
        range,
        series_kind_for_rows_with_job(series, row_indices, &job).map_err(|e| e.to_string())?,
        RowTags::CSV,
        &job,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn histogram_series_ranged_kind(
    column: &str,
    series: &Series,
    row_indices: &[usize],
    buckets: usize,
    range: Option<(&str, &str)>,
    kind: ColumnKind,
    tags: RowTags<'_>,
    job: &crate::jobs::JobContext,
) -> Result<Histogram, String> {
    match kind {
        kind if uses_decimal_bins(kind, range) => float::histogram(
            column,
            series,
            row_indices,
            buckets,
            range,
            |_| None,
            kind,
            tags,
            job,
        ),
        ColumnKind::Int => {
            let bounds = match range {
                Some((min, max)) => Some((parse_int_bound(min)?, parse_int_bound(max)?)),
                None => None,
            };
            integer_histogram(column, series, row_indices, buckets, bounds, tags, job)
        }
        ColumnKind::Datetime => {
            let mut result = annotated::datetime_histogram(
                column,
                series,
                row_indices,
                buckets,
                range,
                |_| None,
                false,
                false,
                None,
                job,
            )?;
            // Only the timeline response includes full-range navigation metadata.
            result.full_range = None;
            Ok(result)
        }
        _ => Err("Column is not numeric or datetime.".into()),
    }
}

fn uses_decimal_bins(kind: ColumnKind, range: Option<(&str, &str)>) -> bool {
    match kind {
        ColumnKind::Float => true,
        // A range saved from a broader float scope stays usable after the
        // selected values narrow to integers. Keep existing i128 bins for
        // automatic and explicitly integer ranges.
        ColumnKind::Int => range.is_some_and(|(min, max)| {
            min.trim().parse::<i128>().is_err() || max.trim().parse::<i128>().is_err()
        }),
        _ => false,
    }
}

fn parse_int_bound(text: &str) -> Result<i128, String> {
    text.trim()
        .parse::<i128>()
        .map_err(|_| format!("Invalid range bound: {text}"))
}

fn check_point(job: &JobContext, position: usize) -> Result<(), String> {
    if position.is_multiple_of(1024) {
        job.check_cancelled().map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn integer_histogram(
    column: &str,
    series: &Series,
    rows: &[usize],
    buckets: usize,
    mut range: Option<(i128, i128)>,
    tags: RowTags<'_>,
    job: &JobContext,
) -> Result<Histogram, String> {
    if range.is_some_and(|(min, max)| min > max) {
        return Err("Invalid range: min is greater than max.".into());
    }
    // Find bounds in a streaming pass so a large integer selection never
    // allocates one optional point per row.
    if range.is_none() {
        for (position, &row) in rows.iter().enumerate() {
            check_point(job, position)?;
            if let Some(value) = int_point(series, row, tags.get(row)) {
                range = Some(match range {
                    Some((min, max)) => (min.min(value), max.max(value)),
                    None => (value, value),
                });
            }
        }
    }
    let mut missing = 0;
    let mut outside = 0;
    let buckets = if let Some((min, max)) = range {
        let bins = IntegerBins::new(min, max, buckets);
        let mut counts = vec![0; buckets];
        for (position, &row) in rows.iter().enumerate() {
            check_point(job, position)?;
            match int_point(series, row, tags.get(row)) {
                None => missing += 1,
                Some(value) => match bins.index(value) {
                    Some(index) => counts[index] += 1,
                    None => outside += 1,
                },
            }
        }
        bucket_labels(
            &counts,
            buckets,
            |index| {
                (
                    bins.edge(index).to_string(),
                    bins.edge(index + 1).to_string(),
                )
            },
            |index| bins.end_inclusive(index),
        )
    } else {
        missing = rows.len() as u64;
        empty_buckets(buckets)
    };
    job.check_cancelled().map_err(|error| error.to_string())?;
    Ok(Histogram {
        column: column.to_string(),
        kind: ColumnKind::Int.as_str().to_string(),
        buckets,
        missing,
        invalid: 0,
        outside,
        full_range: None,
        auto_focused: false,
        tags: None,
    })
}

fn bucket_labels(
    counts: &[u64],
    buckets: usize,
    edge: impl Fn(usize) -> (String, String),
    end_inclusive: impl Fn(usize) -> bool,
) -> Vec<HistogramBucket> {
    (0..buckets)
        .map(|index| {
            let (start, end) = edge(index);
            HistogramBucket {
                start,
                end,
                count: counts[index],
                flags: HistogramFlags {
                    unflagged: counts[index],
                    ..Default::default()
                },
                end_inclusive: end_inclusive(index),
            }
        })
        .collect()
}

fn empty_buckets(buckets: usize) -> Vec<HistogramBucket> {
    (0..buckets)
        .map(|_| HistogramBucket {
            start: String::new(),
            end: String::new(),
            count: 0,
            flags: HistogramFlags::default(),
            end_inclusive: true,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::{queue_job, request_cancel, JobKind};
    use polars::prelude::NamedFrom;

    #[test]
    fn integer_histogram_loops_observe_cancellation() {
        let guard = queue_job(JobKind::Analysis, None).unwrap();
        request_cancel(guard.id());
        let job = JobContext::with_job(guard, None);
        let series = Series::new("n".into(), (0..2048).collect::<Vec<i64>>());
        let rows: Vec<usize> = (0..series.len()).collect();
        for range in [None, Some((1, 2))] {
            assert_eq!(
                integer_histogram("n", &series, &rows, 2, range, RowTags::CSV, &job).unwrap_err(),
                "Cancelled."
            );
        }
    }
}
