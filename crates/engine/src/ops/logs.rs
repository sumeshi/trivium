use std::fmt::Write;

use anyhow::Context;
use serde::Deserialize;
use uuid::Uuid;

use super::{
    analysis_data::{AnalysisSource, SelectedRows},
    derived_csv::{open_csv, CsvLimit, CsvOptions},
    query::{cancellable_order, QueryFilters, QuerySpec},
};
use crate::{
    analysis::{datetime::format_datetime_with_precision, temporal::datetime_value_nanos},
    error::AppError,
    jobs::JobContext,
    models::ProjectSummary,
    store::ProjectsStore,
    value_utils::anyvalue_text,
};

#[derive(Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct LogInput {
    pub project_id: Uuid,
    pub name: String,
    pub filters: QueryFilters,
    pub time: Option<String>,
    pub expected_count: usize,
    pub expected_result_token: Option<String>,
    pub fields: Vec<String>,
}

#[derive(Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct OpenLogsPayload {
    pub project_id: Uuid,
    pub logs: Vec<LogInput>,
}

const LIMIT: CsvLimit = CsvLimit {
    bytes: 64 * 1024 * 1024,
    message: "Log results exceed 64 MiB. Narrow the search or select fewer fields.",
};

pub fn open_logs_csv(
    store: &ProjectsStore,
    payload: OpenLogsPayload,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let logs = payload.logs;
    let mut counts = Vec::new();
    let mut events = Vec::new();
    let mut remaining = LIMIT.bytes;
    for (index, log) in logs.iter().enumerate() {
        let spec = QuerySpec {
            filters: log.filters.clone(),
            ..Default::default()
        };
        let source = AnalysisSource::open(store, log.project_id, &spec, job)?;
        source.check_result(log.expected_result_token.as_deref())?;
        if source.ids.len() != log.expected_count {
            return Err(AppError::Message(
                "The matches changed. Run the search again.".into(),
            ));
        }
        let Some(time_id) = &log.time else {
            if logs.len() != 1 {
                return Err(AppError::Message("Choose a timestamp for each log.".into()));
            }
            return super::nearby::open_source_rows(
                store,
                &source.meta,
                &source.ids,
                "matches",
                format!("{} matches in {}", source.ids.len(), log.name),
                job,
            );
        };
        let time = source.meta.require_column(time_id)?;
        let format = source.meta.datetime_format(&time.id)?;
        let mut projection = source.columns(&log.fields, "event")?;
        projection.push(time.id.clone());
        let mut reader = source.selected_reader(&projection)?;
        let selected = SelectedRows::new(source.meta.total_records, &source.ids);
        let start = events.len();
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch?;
            let series = |id: &str| batch.frame.column(id).context("Cannot read event column");
            let times = series(&time.id)?;
            let fields = log
                .fields
                .iter()
                .map(|id| {
                    let column = source.meta.require_column(id)?;
                    Ok((&column.label, series(&column.id)?))
                })
                .collect::<Result<Vec<_>, AppError>>()?;
            for row in 0..batch.frame.height() {
                if row.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                let original = batch.offset + row;
                if !selected.contains(original) {
                    continue;
                }
                let value = times.get(row).context("Cannot read timestamp")?;
                let Some(nanos) = datetime_value_nanos(&value, format.as_ref()) else {
                    continue;
                };
                let mut event = String::new();
                for (label, field) in &fields {
                    let value = field.get(row).context("Cannot read event field")?;
                    if !event.is_empty() {
                        event.push_str("  ");
                    }
                    write!(
                        event,
                        "{label}={}",
                        anyvalue_text(&value).as_deref().unwrap_or("null")
                    )
                    .unwrap();
                    if event.len() > remaining {
                        return Err(AppError::Message(LIMIT.message.into()));
                    }
                }
                remaining = remaining
                    .checked_sub(event.len() + log.name.len() + 32)
                    .ok_or_else(|| AppError::Message(LIMIT.message.into()))?;
                events.push((nanos, index, original + 1, event));
            }
        }
        if events.len() - start != log.expected_count {
            return Err(AppError::Message(format!(
                "Results for {} changed. Check the counts and try again.",
                log.name
            )));
        }
        counts.push(format!("{} ({})", log.name, events.len() - start));
    }
    if events.is_empty() {
        return Err(AppError::Message("No matching events.".into()));
    }
    let order = cancellable_order(
        events.len(),
        |a, b| events[a].0.cmp(&events[b].0).then(a.cmp(&b)),
        || job.check_cancelled(),
    )?;
    open_csv(
        store,
        "Unified timeline.csv",
        counts.join(", "),
        job,
        CsvOptions {
            byte_limit: Some(LIMIT),
            ..Default::default()
        },
        |csv| {
            csv.write_record(["Timestamp", "Source", "Row", "Event"])
                .context("Cannot write log headers")?;
            for position in order {
                job.check_cancelled()?;
                let (time, index, row, event) = &events[position];
                csv.write_record([
                    &format_datetime_with_precision(*time, 9),
                    &logs[*index].name,
                    &row.to_string(),
                    event,
                ])
                .context("Cannot write event")?;
            }
            Ok(())
        },
    )
}
