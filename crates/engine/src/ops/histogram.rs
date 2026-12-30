use serde::Deserialize;
use uuid::Uuid;

use crate::analysis::histogram::{
    validate_bucket_count, Histogram, HistogramSpec, DEFAULT_BUCKETS,
};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::store::ProjectsStore;

use super::analysis_data::{AnalysisInput, MatchScope};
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
    validate_bucket_count(payload.buckets as usize).map_err(AppError::InvalidInput)?;
    let input = AnalysisInput::open_table(
        store,
        payload.project_id,
        request.table_formats.as_ref(),
        job,
    )?;
    let name = input.column(&payload.column, "histogram")?;
    let (source, flags) = input.with_matches(
        payload.spec,
        MatchScope::Aggregate(request.expected_result_token.as_deref()),
        None,
        |source, read| {
            let fields = crate::storage::AnnotationFields::Filter {
                tags: payload.tag_breakdown,
                bookmarks: false,
            };
            let flags = source.annotations(&read, fields, job)?;
            Ok((source, flags))
        },
    )?;
    let range = payload
        .range
        .as_ref()
        .map(|range| (range.min.as_str(), range.max.as_str()));
    let snapshot = source.annotation_version;
    source.analyze_column(&name, payload.as_datetime, job, |column, kind| {
        let mut result = HistogramSpec {
            column: &name,
            kind,
            buckets: payload.buckets as usize,
            range,
            focus: payload.focus,
            tag_breakdown: payload.tag_breakdown,
        }
        .build(column, &flags, job)?;
        result.annotation_snapshot = Some(snapshot);
        Ok(result)
    })
}
