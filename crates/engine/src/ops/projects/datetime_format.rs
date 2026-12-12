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
    models::ProjectMeta,
    project_io::{ProjectBatchReader, ProjectColumns},
    storage::update_project_meta,
    store::ProjectsStore,
    value_utils::anyvalue_text,
};

use super::profile::load_profile;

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
    pub column_kind: String,
}

const SAMPLE_LIMIT: usize = 8;
const SAMPLE_CHARS: usize = 160;

pub fn preview_datetime_format(
    store: &ProjectsStore,
    request: DateTimeFormatRequest,
) -> Result<DateTimeFormatPreview, AppError> {
    let format = request
        .pattern
        .as_deref()
        .map(DateTimeFormat::compile)
        .transpose()?;
    let (meta, _) = project_column(store, &request)?;
    let path = store.project_dir(&meta.id).join("data.parquet");
    let mut samples = Vec::with_capacity(SAMPLE_LIMIT);
    // Probe at most three projected batches, even when the column is entirely empty.
    let rows = meta.total_records;
    let probes = [0, rows / 2, rows.saturating_sub(1)];
    let mut reader =
        ProjectBatchReader::for_rows(&path, std::slice::from_ref(&request.column_id), &probes)?;
    let mut checked = 0;
    for position in probes {
        if position < checked || position >= reader.total_rows() {
            continue;
        }
        let batch = reader.batch_at_row(position, &JobContext::none())?;
        checked = batch.offset + batch.frame.height();
        let series = batch
            .frame
            .column(&request.column_id)
            .map_err(anyhow::Error::from)?;
        for row in 0..batch.frame.height() {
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
) -> Result<DateTimeFormatSetting, AppError> {
    let (meta, schema) = project_column(store, &request)?;
    let dir = store.project_dir(&meta.id);
    let column_kind = if let Some(pattern) = &request.pattern {
        DateTimeFormat::compile(pattern)?;
        "datetime".into()
    } else {
        let columns = ProjectColumns::from_meta(&meta);
        load_profile(
            &dir,
            meta.total_records,
            &schema,
            &columns,
            &JobContext::none(),
        )?
        .kinds
        .remove(&request.column_id)
        .unwrap_or_else(|| "null".into())
    };

    let mut committed = None;
    update_project_meta(&dir, |meta| {
        let mut formats = meta.datetime_formats.take().unwrap_or_default();
        if let Some(pattern) = request.pattern {
            formats.insert(request.column_id, pattern);
        } else {
            formats.remove(&request.column_id);
        }
        meta.datetime_formats = (!formats.is_empty()).then_some(formats);
        committed = Some(DateTimeFormatSetting {
            datetime_formats: meta.datetime_formats.clone(),
            column_kind,
        });
    })?;
    committed.ok_or_else(|| AppError::Message("Project not found.".into()))
}

fn project_column(
    store: &ProjectsStore,
    request: &DateTimeFormatRequest,
) -> Result<(ProjectMeta, Vec<String>), AppError> {
    let (meta, schema) = store.project_data(&request.project_id)?;
    if !meta
        .columns
        .iter()
        .any(|column| column.id == request.column_id)
    {
        return Err(AppError::Message("Column not found.".into()));
    }
    Ok((meta, schema))
}
