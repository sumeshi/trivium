use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    analysis::{
        datetime::{format_datetime_with_precision, DateTimeFormat},
        temporal::datetime_text_with_precision,
    },
    error::AppError,
    jobs::JobContext,
    ops::analysis_data::analysis_values,
    project_io::ProjectBatchReader,
    storage::update_datetime_format,
    store::ProjectsStore,
    value_utils::anyvalue_text,
};

#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DateTimeFormatRequest {
    pub project_id: Uuid,
    pub column_id: String,
    pub pattern: Option<String>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct DateTimeFormatSample {
    pub text: String,
    pub iso: Option<String>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct DateTimeFormatPreview {
    pub samples: Vec<DateTimeFormatSample>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct DateTimeFormatSetting {
    pub datetime_formats: Option<BTreeMap<String, String>>,
}

const SAMPLE_LIMIT: usize = 8;
const SAMPLE_CHARS: usize = 160;

pub fn preview_datetime_format(
    store: &ProjectsStore,
    request: DateTimeFormatRequest,
) -> Result<DateTimeFormatPreview, AppError> {
    preview_datetime_format_with_job(store, request, &JobContext::none())
}

pub fn preview_datetime_format_with_job(
    store: &ProjectsStore,
    request: DateTimeFormatRequest,
    job: &JobContext,
) -> Result<DateTimeFormatPreview, AppError> {
    job.check_cancelled()?;
    let (meta, _) = store.project_data(&request.project_id)?;
    let field = meta.require_column(&request.column_id)?;
    let path = store.project_dir(&meta.id).join("data.parquet");
    let format = request
        .pattern
        .as_deref()
        .map(DateTimeFormat::compile)
        .transpose();
    let mut samples = Vec::with_capacity(SAMPLE_LIMIT);
    // Probe at most three projected batches, even when the column is entirely empty.
    let rows = meta.total_records;
    let probes = [0, rows / 2, rows.saturating_sub(1)];
    let mut reader = ProjectBatchReader::open(&path, std::slice::from_ref(&field.id))?;
    let mut checked = 0;
    'probes: for position in probes {
        job.check_cancelled()?;
        if position < checked || position >= reader.total_rows() {
            continue;
        }
        let batch = reader.batch_at_row(position, job)?;
        checked = batch.offset + batch.frame.height();
        let series = analysis_values(&batch.frame, field)?;
        for row in 0..batch.frame.height() {
            if row.is_multiple_of(256) {
                job.check_cancelled()?;
            }
            let value = series.get(row).map_err(anyhow::Error::from)?;
            let Some(text) = anyvalue_text(&value).filter(|text| !text.trim().is_empty()) else {
                continue;
            };
            samples.push(preview_sample(&text, &format));
            if samples.len() == SAMPLE_LIMIT {
                break 'probes;
            }
        }
    }
    Ok(DateTimeFormatPreview {
        samples,
        error: format.err().map(|e| e.to_string()),
    })
}

fn preview_sample(
    raw: &str,
    format: &Result<Option<DateTimeFormat>, AppError>,
) -> DateTimeFormatSample {
    let iso = format
        .as_ref()
        .ok()
        .and_then(|format| datetime_text_with_precision(raw, format.as_ref()))
        .map(|(nanos, precision)| format_datetime_with_precision(nanos, precision));
    let mut text: String = raw.chars().take(SAMPLE_CHARS).collect();
    if text.len() < raw.len() {
        text.push('…');
    }
    DateTimeFormatSample { text, iso }
}

pub fn preview_datetime_samples(
    pattern: &str,
    values: &[String],
) -> Result<DateTimeFormatPreview, AppError> {
    if values.len() > SAMPLE_LIMIT
        || values
            .iter()
            .any(|s| s.chars().nth(SAMPLE_CHARS + 1).is_some())
    {
        return Err(AppError::InvalidInput(
            "Date/time preview is too large.".into(),
        ));
    }
    let format = DateTimeFormat::compile(pattern).map(Some);
    let samples = values
        .iter()
        .map(|text| preview_sample(text, &format))
        .collect();
    Ok(DateTimeFormatPreview {
        samples,
        error: format.err().map(|e| e.to_string()),
    })
}

pub fn save_datetime_format(
    store: &ProjectsStore,
    request: DateTimeFormatRequest,
    expected: Option<&str>,
) -> Result<DateTimeFormatSetting, AppError> {
    let (meta, _) = store.project_data(&request.project_id)?;
    let field = meta.require_column(&request.column_id)?;
    let dir = store.project_dir(&meta.id);
    if let Some(pattern) = &request.pattern {
        DateTimeFormat::compile(pattern)?;
    }
    let updated =
        update_datetime_format(&dir, meta.id, field.id.clone(), expected, request.pattern)?;
    Ok(DateTimeFormatSetting {
        datetime_formats: updated.datetime_formats,
    })
}
