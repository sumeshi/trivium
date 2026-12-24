use serde::Deserialize;
use uuid::Uuid;

use crate::analysis::time::{analyze_series_with_job, TimeAnalysis};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::store::ProjectsStore;

use super::analysis_data::AnalysisSource;
use super::query::{QuerySpec, ResultRequest};

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct TimeAnalysisPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub column: String,
    /// Interpret the chosen column as datetime without changing source values.
    #[serde(default, rename = "asDatetime")]
    #[ts(as = "Option<bool>", optional)]
    pub as_datetime: bool,
    #[serde(default = "default_gap_seconds", rename = "gapSeconds")]
    #[ts(as = "Option<f64>", optional)]
    pub gap_seconds: u64,
    #[serde(default = "default_session_minutes", rename = "sessionMinutes")]
    #[ts(as = "Option<f64>", optional)]
    pub session_minutes: u64,
    #[serde(default = "default_burst_window", rename = "burstWindowSeconds")]
    #[ts(as = "Option<f64>", optional)]
    pub burst_window_seconds: u64,
    #[serde(default = "default_burst_min", rename = "burstMin")]
    #[ts(as = "Option<f64>", optional)]
    pub burst_min: u64,
    #[serde(flatten)]
    pub spec: QuerySpec,
}

fn default_gap_seconds() -> u64 {
    60
}

fn default_session_minutes() -> u64 {
    30
}

fn default_burst_window() -> u64 {
    60
}

fn default_burst_min() -> u64 {
    10
}

/// Gaps, sessions, and bursts for one datetime column over the filtered rows.
pub fn time_analysis(
    store: &ProjectsStore,
    payload: TimeAnalysisPayload,
) -> Result<TimeAnalysis, AppError> {
    time_analysis_with_job(store, payload, &JobContext::none())
}

pub fn time_analysis_with_job(
    store: &ProjectsStore,
    request: impl Into<ResultRequest<TimeAnalysisPayload>>,
    job: &JobContext,
) -> Result<TimeAnalysis, AppError> {
    let request = request.into();
    let payload = request.action;
    let source = AnalysisSource::open(
        store,
        payload.project_id,
        payload.spec,
        request.expected_result_token.as_deref(),
        job,
    )?;
    let projection = source.columns(std::slice::from_ref(&payload.column), "time analysis")?;
    let column = source.read_column(&projection[0], job)?;
    let kind = source.column_kind(&column, payload.as_datetime, job)?;
    analyze_series_with_job(
        &projection[0],
        &column.series,
        &column.rows,
        payload.gap_seconds,
        payload.session_minutes,
        payload.burst_window_seconds,
        payload.burst_min,
        kind,
        column.datetime_format.as_ref(),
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
