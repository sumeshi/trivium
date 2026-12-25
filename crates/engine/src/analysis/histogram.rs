use polars::prelude::Series;

use crate::{
    analysis::infer::{series_kind_for_rows_with_job, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::FlagEntry,
    ops::analysis_data::AnalysisColumn,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub annotation_snapshot: Option<crate::storage::AnnotationVersion>,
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
    let mut result = histogram_series_annotated_kind(
        column,
        &AnalysisColumn::series(series, row_indices),
        buckets,
        range,
        |_| None,
        false,
        series_kind_for_rows_with_job(series, row_indices, &job).map_err(|e| e.to_string())?,
        false,
        None,
        &job,
    )?;
    // Only the timeline response includes full-range navigation metadata.
    result.full_range = None;
    Ok(result)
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

fn integer_histogram<'a>(
    column: &str,
    input: &AnalysisColumn<'_>,
    buckets: usize,
    mut range: Option<(i128, i128)>,
    flags: impl Fn(usize) -> Option<&'a FlagEntry>,
    job: &JobContext,
) -> Result<Histogram, AppError> {
    if range.is_some_and(|(min, max)| min > max) {
        return Err(AppError::InvalidInput(
            "Invalid range: min is greater than max.".into(),
        ));
    }
    if range.is_none() {
        input.visit(job, |cell| {
            if let Some(value) = int_point(cell.series, cell.row, cell.tag) {
                range = Some(match range {
                    Some((min, max)) => (min.min(value), max.max(value)),
                    None => (value, value),
                });
            }
            Ok(())
        })?;
    }
    let mut missing = 0;
    let mut outside = 0;
    let buckets = if let Some((min, max)) = range {
        let bins = IntegerBins::new(min, max, buckets);
        let mut output: Vec<_> = (0..buckets)
            .map(|index| HistogramBucket {
                start: bins.edge(index).to_string(),
                end: bins.edge(index + 1).to_string(),
                count: 0,
                flags: HistogramFlags::default(),
                end_inclusive: bins.end_inclusive(index),
            })
            .collect();
        input.visit(job, |cell| {
            match int_point(cell.series, cell.row, cell.tag) {
                None => missing += 1,
                Some(value) => match bins.index(value) {
                    Some(index) => {
                        output[index].count += 1;
                        annotated::add_flag(&mut output[index].flags, flags(cell.source));
                    }
                    None => outside += 1,
                },
            }
            Ok(())
        })?;
        output
    } else {
        missing = input.len() as u64;
        empty_buckets(buckets)
    };
    job.check_cancelled()?;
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
        annotation_snapshot: None,
    })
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
                integer_histogram(
                    "n",
                    &AnalysisColumn::series(&series, &rows),
                    2,
                    range,
                    |_| None,
                    &job
                )
                .unwrap_err()
                .to_string(),
                "Cancelled."
            );
        }
    }
}
