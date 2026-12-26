use std::collections::HashMap;

use polars::prelude::Series;

use crate::{
    analysis::infer::{series_kind_for_rows_with_job, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::FlagEntry,
    ops::analysis_data::AnalysisColumn,
};
mod datetime;
mod float;
mod integer;
mod tags;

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

impl HistogramBucket {
    fn new(start: String, end: String, end_inclusive: bool) -> Self {
        Self {
            start,
            end,
            count: 0,
            flags: HistogramFlags::default(),
            end_inclusive,
        }
    }

    fn record(&mut self, entry: Option<&FlagEntry>) {
        self.count += 1;
        match entry.and_then(|e| crate::flags::recognized_flag_value(&e.flag)) {
            Some("safe") => self.flags.safe += 1,
            Some("suspicious") => self.flags.suspicious += 1,
            Some("critical") => self.flags.critical += 1,
            _ => self.flags.unflagged += 1,
        }
    }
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
    let mut result = histogram_series_annotated(
        column,
        series,
        row_indices,
        buckets,
        range,
        &HashMap::new(),
        false,
    )?;
    // Only the timeline response includes full-range navigation metadata.
    result.full_range = None;
    Ok(result)
}

/// Include per-bucket flag counts and optional initial focus for datetime series.
pub fn histogram_series_annotated(
    column: &str,
    series: &Series,
    rows: &[usize],
    buckets: usize,
    range: Option<(&str, &str)>,
    flags: &HashMap<usize, FlagEntry>,
    focus: bool,
) -> Result<Histogram, String> {
    validate_bucket_count(buckets)?;
    let job = JobContext::none();
    let kind = series_kind_for_rows_with_job(series, rows, &job).map_err(|e| e.to_string())?;
    HistogramSpec {
        column,
        kind,
        buckets,
        range,
        focus,
        tag_breakdown: false,
    }
    .build(&AnalysisColumn::series(series, rows), flags, &job)
    .map_err(String::from)
}

pub(crate) struct HistogramSpec<'a> {
    pub column: &'a str,
    pub kind: ColumnKind,
    pub buckets: usize,
    pub range: Option<(&'a str, &'a str)>,
    pub focus: bool,
    pub tag_breakdown: bool,
}

impl HistogramSpec<'_> {
    pub fn build(
        self,
        input: &AnalysisColumn<'_>,
        flags: &HashMap<usize, FlagEntry>,
        job: &JobContext,
    ) -> Result<Histogram, AppError> {
        if self.kind == ColumnKind::Datetime {
            return datetime::histogram(self, input, flags, job);
        }
        if self.tag_breakdown {
            return Err(AppError::InvalidInput(
                "Tag breakdown requires a datetime column.".into(),
            ));
        }
        if self.kind == ColumnKind::Int {
            // Decimal bounds remain valid when a filter narrows a float column to integers.
            let bounds = self
                .range
                .and_then(|(min, max)| Some((min.trim().parse().ok()?, max.trim().parse().ok()?)));
            if self.range.is_none() || bounds.is_some() {
                return integer::histogram(self.column, input, self.buckets, bounds, flags, job);
            }
        }
        match self.kind {
            ColumnKind::Int | ColumnKind::Float => float::histogram(self, input, flags, job),
            _ => Err(AppError::InvalidInput(
                "Column is not numeric or datetime.".into(),
            )),
        }
    }
}

fn empty_buckets(buckets: usize) -> Vec<HistogramBucket> {
    vec![HistogramBucket::new(String::new(), String::new(), true); buckets]
}
