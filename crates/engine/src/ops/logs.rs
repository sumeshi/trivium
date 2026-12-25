use std::collections::{BTreeMap, HashMap, HashSet};

mod event;

use anyhow::Context;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    analysis_data::{AnalysisSource, MatchScope},
    derived_csv::{self, check_datetime_formats, open_csv, CsvOptions, GeneratedWorkspace},
    query::{QueryFilters, QuerySpec},
};
use crate::{
    analysis::{datetime::format_datetime_with_precision, temporal::datetime_value_nanos},
    condition::{Condition, Node, Op},
    error::AppError,
    export::sorted_runs::ExternalSorter,
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta, ProjectSummary},
    store::{ProjectsStore, RowOrigin, RowOrigins},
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

    fn resolve<T>(
        &self,
        store: &ProjectsStore,
        job: &JobContext,
        finish: impl FnOnce(AnalysisSource, rusqlite::Transaction<'_>) -> Result<T, AppError>,
    ) -> Result<T, AppError> {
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
            MatchScope::Log {
                literal: &self.literal,
            },
            valid_time,
            job,
            finish,
        )
    }
}

pub fn count_log(
    store: &ProjectsStore,
    query: LogQuery,
    job: &JobContext,
) -> Result<LogCount, AppError> {
    let source = query.resolve(store, job, |source, _| Ok(source))?;
    let time = query.time_column(&source.meta)?;
    source.verify_revision()?;
    Ok(LogCount {
        expected_count: source.rows.len(),
        expected_result_token: source.result_token,
        expected_datetime_formats: source
            .meta
            .datetime_patterns(time.map(|col| &col.id).into_iter()),
    })
}

impl LogInput {
    fn check_preview<'a>(
        &self,
        source: &'a AnalysisSource,
    ) -> Result<Option<&'a ColumnMeta>, AppError> {
        let time = self.query.time_column(&source.meta)?;
        if time
            .iter()
            .map(|col| &col.id)
            .ne(self.count.expected_datetime_formats.keys())
        {
            return Err(AppError::Message(
                "The time column changed. Preview the timeline again.".into(),
            ));
        }
        check_datetime_formats(&source.meta, &self.count.expected_datetime_formats)?;
        super::analysis_data::check_result(
            source.result_token.as_deref(),
            self.count.expected_result_token.as_deref(),
        )?;
        if source.rows.len() != self.count.expected_count {
            return Err(AppError::Message(
                "The matches changed. Run the search again.".into(),
            ));
        }
        Ok(time)
    }
}

pub fn open_logs_csv(
    store: &ProjectsStore,
    payload: OpenLogsPayload,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let logs = payload.logs;
    if let [log] = logs.as_slice() {
        if log.query.time.is_none() {
            return log.query.resolve(store, job, |source, tx| {
                log.check_preview(&source)?;
                if source.rows.len() == 0 {
                    source.verify_revision()?;
                    return Err(AppError::Message("No matching events.".into()));
                }
                let description = format!("{} matches in {}", source.rows.len(), log.name);
                super::nearby::open_source_rows(store, &source, tx, "matches", description, job)
            });
        }
    }
    let mut counts = Vec::new();
    let workspace = GeneratedWorkspace::new(store)?;
    let mut events = ExternalSorter::new(&workspace.path.join("events"))?;
    let mut event_count = 0;
    let mut sources = LogSourceTable::default();
    let mut remaining = derived_csv::RESULT_BYTES;
    for log in &logs {
        let source = log.query.resolve(store, job, |source, _| Ok(source))?;
        let Some(time) = log.check_preview(&source)? else {
            return Err(AppError::Message("Choose a timestamp for each log.".into()));
        };
        if source.rows.len() == 0 {
            source.verify_revision()?;
            continue;
        }
        let parent = store.row_origins(&log.query.project_id);
        let top_slot = if parent.is_none() {
            Some(sources.push(log.query.project_id, &log.name)?)
        } else {
            None
        };
        let format = source.meta.datetime_format(&time.id)?;
        let fields = event::Fields::new(&source.meta, time, &log.fields)?;
        let start = event_count;
        source.visit_batches(
            &fields.projection,
            source.rows.iter(),
            job,
            |frame, rows| {
                let times = frame
                    .column(&time.id)
                    .context("Cannot read timestamp column")?;
                let cells = fields.bind(frame)?;
                for (position, (row, original)) in rows.enumerate() {
                    if position.is_multiple_of(1024) {
                        job.check_cancelled()?;
                    }
                    let value = times.get(row).context("Cannot read timestamp")?;
                    let Some(nanos) = datetime_value_nanos(&value, format.as_ref()) else {
                        continue;
                    };
                    let event = cells.render(row)?;
                    let origin = if let Some(parent) = &parent {
                        let (target, label) = parent.resolve(original)?;
                        RowOrigin {
                            source: sources.intern_parent(target.project_id, label)?,
                            row_index: target.row_index,
                        }
                    } else {
                        RowOrigin {
                            source: top_slot.expect("top-level log source slot"),
                            row_index: original,
                        }
                    };
                    // Lower bound before sorting: fixed timestamp, delimiters and at least one row digit.
                    let minimum = b"1970-01-01T00:00:00.000000000Z,,1,\n".len();
                    let name = &sources.entries[origin.source as usize].1;
                    remaining = remaining
                        .checked_sub((minimum + name.len() + event.len()) as u64)
                        .ok_or_else(derived_csv::result_too_large)?;
                    events.push(
                        nanos.cast_unsigned() ^ TIME_SIGN,
                        &event::pack(event, origin),
                        job,
                    )?;
                    event_count += 1;
                }
                Ok(true)
            },
        )?;
        source.verify_revision()?;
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
    let mut sources = sources.entries;
    distinguish_sources(&mut sources);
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
                let (event, origin) = event::unpack(&record)?;
                let (_, source) = sources
                    .get(origin.source as usize)
                    .context("Missing timeline source label")?;
                origins.push(origin);
                csv.write_record([
                    format_datetime_with_precision(time, 9).as_bytes(),
                    source.as_bytes(),
                    (origin.row_index + 1).to_string().as_bytes(),
                    event,
                ])
                .context("Cannot write event")?;
                record.clear();
            }
            Ok(None)
        },
    )?;
    store.attach_origins(&result.meta.id, RowOrigins::mapped(sources, origins))?;
    Ok(result)
}

#[derive(Default)]
struct LogSourceTable {
    entries: Vec<(Uuid, String)>,
    parents: HashMap<Uuid, HashMap<String, u32>>,
}

impl LogSourceTable {
    fn push(&mut self, project: Uuid, name: &str) -> Result<u32, AppError> {
        let slot = u32::try_from(self.entries.len()).context("Too many timeline sources")?;
        self.entries.push((project, name.to_owned()));
        Ok(slot)
    }

    fn intern_parent(&mut self, project: Uuid, name: &str) -> Result<u32, AppError> {
        if let Some(slot) = self
            .parents
            .get(&project)
            .and_then(|names| names.get(name))
            .copied()
        {
            return Ok(slot);
        }
        let slot = self.push(project, name)?;
        self.parents
            .entry(project)
            .or_default()
            .insert(name.to_owned(), slot);
        Ok(slot)
    }
}

// Independent views can contain different projects with identical file names,
// and the same project can appear in more than one timeline log.
fn distinguish_sources(sources: &mut [(Uuid, String)]) {
    let mut used = HashSet::new();
    let mut duplicates = HashSet::new();
    for (_, name) in sources.iter() {
        if !used.insert(name.clone()) {
            duplicates.insert(name.clone());
        }
    }
    for (project, name) in sources {
        if duplicates.contains(name) {
            let base = format!("{name} [{project}]");
            let mut candidate = base.clone();
            let mut discriminator = 2;
            while !used.insert(candidate.clone()) {
                candidate = format!("{base} #{discriminator}");
                discriminator += 1;
            }
            *name = candidate;
        }
    }
}
