use std::{
    borrow::Cow,
    collections::HashMap,
    fmt::{Display, Write},
};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::Value;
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
    import::visit_fields,
    jobs::JobContext,
    models::{ColumnMeta, ProjectSummary},
    project_io::INTERNAL_ORIGINAL,
    store::ProjectsStore,
    value_utils::{anyvalue_text, original_record_at},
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

fn event_labels(columns: &[ColumnMeta], fields: &[&ColumnMeta]) -> Vec<String> {
    let mut counts = HashMap::new();
    for column in columns {
        *counts.entry(&column.label).or_insert(0) += 1;
    }
    fields
        .iter()
        .map(|column| {
            let mut name = column.label.clone();
            if counts[&name] > 1 {
                let suffix = format!(" (column {})", column.order + 1);
                while counts.contains_key(&name) {
                    name.push_str(&suffix);
                }
            }
            if name.contains('=') || needs_quotes(&name) {
                serde_json::to_string(&name).unwrap()
            } else {
                name
            }
        })
        .collect()
}

fn needs_quotes(text: &str) -> bool {
    text.is_empty()
        || text.starts_with('"')
        || text.trim() != text
        || text.contains("  ")
        || text.chars().any(char::is_control)
}

fn event_text(text: &str, json: bool) -> Cow<'_, str> {
    if needs_quotes(text)
        || matches!(text, "null" | "missing")
        || (json
            && (matches!(text, "true" | "false")
                || text.starts_with(['[', '{'])
                || (matches!(text.as_bytes().first(), Some(b'-' | b'0'..=b'9'))
                    && text.parse::<serde_json::Number>().is_ok())))
    {
        Cow::Owned(serde_json::to_string(text).unwrap())
    } else {
        Cow::Borrowed(text)
    }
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
        let by_id: HashMap<_, _> = source
            .meta
            .columns
            .iter()
            .map(|column| (column.id.as_str(), column))
            .collect();
        let fields = log
            .fields
            .iter()
            .map(|id| {
                by_id
                    .get(id.as_str())
                    .copied()
                    .ok_or_else(|| AppError::Message("Column not found.".into()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let labels = event_labels(&source.meta.columns, &fields);
        let incomplete = source.meta.incomplete_json_parents(&log.fields);
        let json = source.meta.is_json() && !fields.is_empty();
        let mut paths = HashMap::new();
        let mut projection = vec![time.id.clone()];
        if json {
            for (index, column) in fields.iter().enumerate() {
                paths.insert(column.source.as_str(), index);
            }
            projection.push(INTERNAL_ORIGINAL.to_owned());
        } else {
            projection.extend_from_slice(&log.fields);
        }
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
            let mut bindings = Vec::new();
            if !json {
                for column in &fields {
                    bindings.push((series(&column.id)?, incomplete.contains(&column.id)));
                }
            }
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
                let mut append = |index: usize, value: &dyn Display| -> Result<(), AppError> {
                    if !event.is_empty() {
                        event.push_str("  ");
                    }
                    write!(event, "{}={value}", labels[index]).unwrap();
                    if event.len() > remaining {
                        return Err(AppError::Message(LIMIT.message.into()));
                    }
                    Ok(())
                };
                if json {
                    let record = original_record_at(originals, row)
                        .context("Cannot read original JSON event")?;
                    let mut present = Vec::new();
                    visit_fields(&record, |path, value| {
                        if let Some(&index) = paths.get(path) {
                            if !value.is_object() || !incomplete.contains(&fields[index].id) {
                                present.push((index, value));
                            }
                        }
                        Ok(())
                    })?;
                    present.sort_unstable_by_key(|&(index, _)| index);
                    for (index, value) in present {
                        match value {
                            Value::String(text) => append(index, &event_text(text, true))?,
                            other => append(index, other)?,
                        }
                    }
                } else {
                    for (index, (field, parent)) in bindings.iter().enumerate() {
                        let value = field.get(row).context("Cannot read event field")?;
                        let text = anyvalue_text(&value);
                        if *parent
                            && text
                                .as_deref()
                                .is_some_and(|s| s.trim_start().starts_with('{'))
                        {
                            continue;
                        }
                        match text {
                            Some(text) => append(index, &event_text(&text, false))?,
                            None => append(index, &"null")?,
                        }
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
