use std::collections::{BTreeMap, HashMap};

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

use super::{load::effective_kinds, profile::cached_profile};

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
}

#[derive(Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct DateTimeFormatSetting {
    pub datetime_formats: Option<BTreeMap<String, String>>,
    /// Present only when a matching cached profile already holds the kinds;
    /// saving never rebuilds the profile on the storage worker.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub column_kinds: Option<HashMap<String, String>>,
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
    let format = request
        .pattern
        .as_deref()
        .map(DateTimeFormat::compile)
        .transpose()?;
    let (meta, _) = store.project_data(&request.project_id)?;
    let field = meta.require_column(&request.column_id)?;
    let path = store.project_dir(&meta.id).join("data.parquet");
    let mut samples = Vec::with_capacity(SAMPLE_LIMIT);
    job.report_progress(0, Some(3), Some("Previewing date/time format".into()));
    // Probe at most three projected batches, even when the column is entirely empty.
    let rows = meta.total_records;
    let probes = [0, rows / 2, rows.saturating_sub(1)];
    let mut reader = ProjectBatchReader::open(&path, std::slice::from_ref(&field.id))?;
    let mut checked = 0;
    let mut probe_index = 0u64;
    for position in probes {
        job.check_cancelled()?;
        probe_index += 1;
        job.report_progress(
            probe_index,
            Some(3),
            Some("Previewing date/time format".into()),
        );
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
            let parsed = datetime_text_with_precision(&text, format.as_ref());
            let mut display: String = text.chars().take(SAMPLE_CHARS).collect();
            if display.len() < text.len() {
                display.push('…');
            }
            samples.push(DateTimeFormatSample {
                text: display,
                iso: parsed
                    .map(|(nanos, precision)| format_datetime_with_precision(nanos, precision)),
            });
            if samples.len() == SAMPLE_LIMIT {
                return Ok(DateTimeFormatPreview { samples });
            }
        }
    }
    Ok(DateTimeFormatPreview { samples })
}

pub fn save_datetime_format(
    store: &ProjectsStore,
    request: DateTimeFormatRequest,
    expected: Option<&str>,
) -> Result<DateTimeFormatSetting, AppError> {
    let (meta, schema) = store.project_data(&request.project_id)?;
    let field = meta.require_column(&request.column_id)?;
    let dir = store.project_dir(&meta.id);
    if let Some(pattern) = &request.pattern {
        DateTimeFormat::compile(pattern)?;
    }
    let profile = cached_profile(&dir, &meta, &schema)?;
    let updated =
        update_datetime_format(&dir, meta.id, field.id.clone(), expected, request.pattern)?;
    Ok(DateTimeFormatSetting {
        column_kinds: profile.map(|profile| effective_kinds(&updated, profile.kinds)),
        datetime_formats: updated.datetime_formats,
    })
}
