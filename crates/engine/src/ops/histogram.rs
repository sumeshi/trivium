use serde::Deserialize;
use uuid::Uuid;

use crate::analysis::histogram::{
    histogram_series_annotated_kind, validate_bucket_count, Histogram, DEFAULT_BUCKETS,
};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::store::ProjectsStore;

use super::analysis_data::AnalysisSource;
use super::query::{QuerySpec, ResultRequest};

#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct HistogramPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub column: String,
    /// Interpret the chosen column as datetime without changing source values.
    #[serde(default, rename = "asDatetime")]
    #[ts(as = "Option<bool>", optional)]
    pub as_datetime: bool,
    #[serde(default = "default_buckets")]
    #[ts(as = "Option<u32>", optional)]
    pub buckets: u32,
    #[serde(flatten)]
    pub spec: QuerySpec,
    #[serde(default)]
    pub range: Option<HistogramRange>,
    #[serde(default)]
    #[ts(as = "Option<bool>", optional)]
    pub focus: bool,
    #[serde(default, rename = "tagBreakdown")]
    #[ts(as = "Option<bool>", optional)]
    pub tag_breakdown: bool,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub struct HistogramRange {
    pub min: String,
    pub max: String,
}

fn default_buckets() -> u32 {
    DEFAULT_BUCKETS as u32
}

/// Equal-width buckets for one numeric or datetime column over the filtered rows.
pub fn histogram(store: &ProjectsStore, payload: HistogramPayload) -> Result<Histogram, AppError> {
    histogram_with_job(store, payload, &JobContext::none())
}

pub fn histogram_with_job(
    store: &ProjectsStore,
    request: impl Into<ResultRequest<HistogramPayload>>,
    job: &JobContext,
) -> Result<Histogram, AppError> {
    let request = request.into();
    let payload = request.action;
    let bucket_count = if payload.buckets == 0 {
        DEFAULT_BUCKETS
    } else {
        payload.buckets as usize
    };
    validate_bucket_count(bucket_count).map_err(AppError::InvalidInput)?;
    let mut source = AnalysisSource::open(
        store,
        payload.project_id,
        payload.spec,
        request.expected_result_token.as_deref(),
        job,
    )?;
    let projection = source.columns(std::slice::from_ref(&payload.column), "histogram")?;
    let flags = source.take_annotations(store, job)?;
    let column = source.read_column(&projection[0], job)?;
    let kind = source.column_kind(&column, payload.as_datetime, job)?;
    let range = payload
        .range
        .as_ref()
        .map(|range| (range.min.as_str(), range.max.as_str()));
    histogram_series_annotated_kind(
        &projection[0],
        &column.series,
        &column.rows,
        bucket_count,
        range,
        |row| flags.get(&column.source_row(row)),
        payload.focus,
        kind,
        payload.tag_breakdown,
        column.datetime_format.as_ref(),
        column.tags.as_deref(),
        job,
    )
    .map_err(|message| {
        if job.is_cancelled() {
            AppError::Cancelled
        } else {
            AppError::InvalidInput(message)
        }
    })
}
