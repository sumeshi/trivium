use std::collections::{BTreeMap, HashMap, HashSet};

mod event;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    analysis_data::AnalysisSource,
    derived_csv::{self, check_datetime_formats, open_csv, CsvOptions, GeneratedWorkspace},
    query::{QueryFilters, QuerySpec},
};
use crate::{
    analysis::{datetime::format_datetime_with_precision, temporal::datetime_value_nanos},
    condition::{Condition, Node, Op},
    error::AppError,
    export::sorted_runs::ExternalSorter,
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta, ProjectSummary, RowTarget},
    store::{ProjectsStore, RowOrigins},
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
    pub expected_datetime_formats: BTreeMap<String, Option<String>>,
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

// Flip the sign bit to preserve chronological order in the unsigned external sorter.
const TIME_SIGN: u64 = 1 << 63;

impl LogQuery {
    fn time_column<'a>(&self, meta: &'a ProjectMeta) -> Result<Option<&'a ColumnMeta>, AppError> {
        self.time
            .as_deref()
            .map(|id| meta.require_column(id))
            .transpose()
    }

    fn resolve(&self, store: &ProjectsStore, job: &JobContext) -> Result<AnalysisSource, AppError> {
        let spec = QuerySpec {
            filters: self.filters.clone(),
            ..Default::default()
        };
        // Skip invalid timestamps using the same datetime rules as the table.
        let valid_time = self.time.as_ref().map(|column| {
            Node::Condition(Condition {
                column: column.clone(),
                op: Op::Ge,
                values: vec![format_datetime_with_precision(i64::MIN, 9)],
                negated: false,
            })
        });
        AnalysisSource::open_matching(
            store,
            self.project_id,
            spec,
            &self.literal,
            valid_time,
            None,
            job,
        )
    }
}

pub fn count_log(
    store: &ProjectsStore,
    query: LogQuery,
    job: &JobContext,
) -> Result<LogCount, AppError> {
    let source = query.resolve(store, job)?;
    let time = query.time_column(&source.meta)?;
    Ok(LogCount {
        expected_count: source.ids.len(),
        expected_result_token: source.result_token,
        expected_datetime_formats: source
            .meta
            .datetime_patterns(time.map(|col| &col.id).into_iter()),
    })
}

pub fn open_logs_csv(
    store: &ProjectsStore,
    payload: OpenLogsPayload,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let logs = payload.logs;
    let mut counts = Vec::new();
    let workspace = GeneratedWorkspace::new(store)?;
    let mut events = ExternalSorter::new(&workspace.path.join("events"))?;
    let mut event_count = 0;
    let mut names = HashMap::new();
    let mut remaining = derived_csv::RESULT_BYTES;
    for log in &logs {
        let mut source = log.query.resolve(store, job)?;
        let time = log.query.time_column(&source.meta)?;
        if time
            .iter()
            .map(|col| &col.id)
            .ne(log.count.expected_datetime_formats.keys())
        {
            return Err(AppError::Message(
                "The time column changed. Preview the timeline again.".into(),
            ));
        }
        check_datetime_formats(&source.meta, &log.count.expected_datetime_formats)?;
        super::analysis_data::check_result(
            source.result_token.as_deref(),
            log.count.expected_result_token.as_deref(),
        )?;
        if source.ids.len() != log.count.expected_count {
            return Err(AppError::Message(
                "The matches changed. Run the search again.".into(),
            ));
        }
        let Some(time) = time else {
            if logs.len() != 1 {
                return Err(AppError::Message("Choose a timestamp for each log.".into()));
            }
            let flags = source.take_annotations(store, job)?;
            let description = format!("{} matches in {}", source.ids.len(), log.name);
            return super::nearby::open_source_rows(
                store,
                &source.meta,
                source.ids,
                flags,
                "matches",
                description,
                job,
            );
        };
        if source.ids.is_empty() {
            continue;
        }
        let parent = store.row_origins(&log.query.project_id);
        if parent.is_none() {
            names.insert(log.query.project_id, log.name.clone());
        }
        let format = source.meta.datetime_format(&time.id)?;
        let fields = event::Fields::new(&source.meta, time, &log.fields)?;
        let mut reader = source.selected_reader(&fields.projection)?;
        let mut pending = source.ids.as_slice();
        let start = event_count;
        while let Some((batch, selected)) = reader.next_selected(&mut pending, job)? {
            let times = batch
                .frame
                .column(&time.id)
                .context("Cannot read timestamp column")?;
            let cells = fields.bind(&batch.frame)?;
            for (position, &original) in selected.iter().enumerate() {
                if position.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                let row = original - batch.offset;
                let value = times.get(row).context("Cannot read timestamp")?;
                let Some(nanos) = datetime_value_nanos(&value, format.as_ref()) else {
                    continue;
                };
                let event = cells.render(row)?;
                let target = if let Some(parent) = &parent {
                    let target = parent.get(original)?;
                    names
                        .entry(target.project_id)
                        .or_insert_with(|| parent.names[&target.project_id].clone());
                    target
                } else {
                    RowTarget {
                        project_id: log.query.project_id,
                        row_index: original,
                    }
                };
                // Lower bound before sorting: fixed timestamp, delimiters and at least one row digit.
                let minimum = b"1970-01-01T00:00:00.000000000Z,,1,\n".len();
                remaining = remaining
                    .checked_sub((minimum + names[&target.project_id].len() + event.len()) as u64)
                    .ok_or_else(derived_csv::result_too_large)?;
                events.push(
                    nanos.cast_unsigned() ^ TIME_SIGN,
                    &event::pack(event, target),
                    job,
                )?;
                event_count += 1;
            }
        }
        if event_count - start != log.count.expected_count {
            return Err(AppError::Message(format!(
                "Results for {} changed. Check the counts and try again.",
                log.name
            )));
        }
        counts.push(format!("{} ({})", log.name, event_count - start));
    }
    if event_count == 0 {
        return Err(AppError::Message("No matching events.".into()));
    }
    distinguish_sources(&mut names);
    let mut origins = Vec::new();
    origins
        .try_reserve_exact(event_count)
        .context("Cannot allocate timeline row origins")?;
    let result = open_csv(
        store,
        "Unified timeline.csv",
        counts.join(", "),
        job,
        CsvOptions::default(),
        |csv| {
            let _workspace = workspace;
            let mut sorted = events.finish(job)?;
            let mut record = Vec::new();
            csv.write_record(["Timestamp", "Source", "Row", "Event"])
                .context("Cannot write log headers")?;
            while let Some(key) = sorted.write_next(&mut record, false, job)? {
                let time = (key ^ TIME_SIGN).cast_signed();
                let (event, target) = event::unpack(&record)?;
                origins.push(target);
                csv.write_record([
                    format_datetime_with_precision(time, 9).as_bytes(),
                    names[&target.project_id].as_bytes(),
                    (target.row_index + 1).to_string().as_bytes(),
                    event,
                ])
                .context("Cannot write event")?;
                record.clear();
            }
            Ok(None)
        },
    )?;
    store.attach_origins(&result.meta.id, RowOrigins::mapped(origins, names))?;
    Ok(result)
}

// Independent views can contain different projects with identical file names.
fn distinguish_sources(names: &mut HashMap<Uuid, String>) {
    let mut used = HashSet::new();
    let mut duplicates = HashSet::new();
    for name in names.values() {
        if !used.insert(name.clone()) {
            duplicates.insert(name.clone());
        }
    }
    for (id, name) in names {
        if duplicates.contains(name) {
            let suffix = format!(" [{id}]");
            name.push_str(&suffix);
            while !used.insert(name.clone()) {
                name.push_str(&suffix);
            }
        }
    }
}
