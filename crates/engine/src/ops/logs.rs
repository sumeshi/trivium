use std::fmt::Write;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    analysis_data::AnalysisSource,
    derived_csv::{open_csv, CsvLimit, CsvOptions},
    query::{cancellable_order, QueryFilters, QuerySpec},
};
use crate::{
    analysis::{datetime::format_datetime_with_precision, temporal::datetime_value_nanos},
    condition::{Condition, Group, GroupKind, Node, Op},
    error::AppError,
    jobs::JobContext,
    models::ProjectSummary,
    project_io::INTERNAL_ORIGINAL,
    store::ProjectsStore,
    value_utils::{
        anyvalue_text, decode_json_path, null_cell_kind, original_json_field, original_record_at,
    },
};

#[derive(Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct LogQuery {
    pub project_id: Uuid,
    pub filters: QueryFilters,
    pub literal: String,
    pub time: Option<String>,
}

#[derive(Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct LogCount {
    pub expected_count: usize,
    pub expected_result_token: Option<String>,
}

#[derive(Deserialize, ts_rs::TS)]
pub struct LogInput {
    #[serde(flatten)]
    pub query: LogQuery,
    #[serde(flatten)]
    pub count: LogCount,
    pub name: String,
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

impl LogQuery {
    fn resolve(&self, store: &ProjectsStore, job: &JobContext) -> Result<AnalysisSource, AppError> {
        let mut filters = self.filters.clone();
        let mut rules: Vec<_> = filters.condition.take().into_iter().collect();
        if let Some(time) = &self.time {
            // The ordered predicate skips missing or invalid timestamps and respects custom formats.
            rules.push(Node::Condition(Condition {
                column: time.clone(),
                op: Op::Ge,
                values: vec![format_datetime_with_precision(i64::MIN, 9)],
                negated: false,
            }));
        }
        filters.condition = match rules.len() {
            0 | 1 => rules.pop(),
            _ => Some(Node::Group(Group {
                kind: GroupKind::And,
                children: rules,
            })),
        };
        let spec = QuerySpec {
            filters,
            ..Default::default()
        };
        AnalysisSource::open_matching(store, self.project_id, &spec, &self.literal, job)
    }
}

pub fn count_log(
    store: &ProjectsStore,
    query: LogQuery,
    job: &JobContext,
) -> Result<LogCount, AppError> {
    let source = query.resolve(store, job)?;
    Ok(LogCount {
        expected_count: source.ids.len(),
        expected_result_token: source.result_token,
    })
}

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
        let source = log.query.resolve(store, job)?;
        source.check_result(log.count.expected_result_token.as_deref())?;
        if source.ids.len() != log.count.expected_count {
            return Err(AppError::Message(
                "The matches changed. Run the search again.".into(),
            ));
        }
        let Some(time_id) = &log.query.time else {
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
        let fields = log
            .fields
            .iter()
            .map(|id| source.meta.require_column(id))
            .collect::<Result<Vec<_>, _>>()?;
        let mut projection: Vec<_> = fields.iter().map(|column| column.id.clone()).collect();
        let incomplete = source.meta.incomplete_json_parents(&projection);
        let json = source.meta.is_json() && !fields.is_empty();
        if json {
            projection.push(INTERNAL_ORIGINAL.to_owned());
        }
        projection.push(time.id.clone());
        let mut reader = source.selected_reader(&projection)?;
        let mut pending = source.ids.as_slice();
        let start = events.len();
        while let Some((batch, selected)) = reader.next_selected(&mut pending, job)? {
            let series = |id: &str| batch.frame.column(id).context("Cannot read event column");
            let times = series(&time.id)?;
            let originals = json
                .then(|| series(INTERNAL_ORIGINAL))
                .transpose()?
                .map(|column| column.as_materialized_series());
            let bindings = fields
                .iter()
                .map(|column| {
                    let path = if json {
                        decode_json_path(&column.source)
                    } else {
                        None
                    };
                    Ok((
                        &column.label,
                        series(&column.id)?,
                        path,
                        incomplete.contains(&column.id),
                    ))
                })
                .collect::<Result<Vec<_>, AppError>>()?;
            for (position, &original) in selected.iter().enumerate() {
                if position.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                let row = original - batch.offset;
                let value = times.get(row).context("Cannot read timestamp")?;
                let Some(nanos) = datetime_value_nanos(&value, format.as_ref()) else {
                    continue;
                };
                let mut event = String::new();
                let mut record = None;
                for (label, field, path, incomplete) in &bindings {
                    let value = field.get(row).context("Cannot read event field")?;
                    let text = anyvalue_text(&value);
                    let parent = *incomplete
                        && text
                            .as_deref()
                            .is_some_and(|s| s.trim_start().starts_with('{'));
                    // Only nulls and mixed object/scalar parents need the original JSON type.
                    if json && (text.is_none() || parent) && record.is_none() {
                        record = Some(
                            original_record_at(originals, row)
                                .context("Cannot read original JSON event")?,
                        );
                    }
                    if parent
                        && (!json
                            || original_json_field(record.as_ref(), path.as_deref())
                                .is_some_and(|value| value.is_object()))
                    {
                        continue;
                    }
                    if !event.is_empty() {
                        event.push_str("  ");
                    }
                    write!(event, "{label}=").unwrap();
                    match text.as_deref() {
                        None => event.push_str(null_cell_kind(record.as_ref(), path.as_deref())),
                        Some(text)
                            if matches!(text, "null" | "missing" | "") || text.starts_with('"') =>
                        {
                            write!(event, "{}", serde_json::Value::from(text)).unwrap();
                        }
                        Some(text) => event.push_str(text),
                    }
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
        if events.len() - start != log.count.expected_count {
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
