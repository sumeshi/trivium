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
    let mut sources = LogSourceTable::default();
    let mut remaining = derived_csv::RESULT_BYTES;
    for (log_index, log) in logs.iter().enumerate() {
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
        let top_slot = if parent.is_none() {
            Some(sources.intern_log(log_index, &log.name, log.query.project_id))
        } else {
            None
        };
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
                let (target, source_slot) = if let Some(parent) = &parent {
                    let target = parent.get(original)?;
                    let label = parent.source_name(original)?;
                    let slot = sources.intern_parent(target.project_id, &label);
                    (target, slot)
                } else {
                    (
                        RowTarget {
                            project_id: log.query.project_id,
                            row_index: original,
                        },
                        top_slot.expect("top-level log source slot"),
                    )
                };
                // Lower bound before sorting: fixed timestamp, delimiters and at least one row digit.
                let minimum = b"1970-01-01T00:00:00.000000000Z,,1,\n".len();
                remaining = remaining
                    .checked_sub((minimum + sources.names[source_slot].len() + event.len()) as u64)
                    .ok_or_else(derived_csv::result_too_large)?;
                events.push(
                    nanos.cast_unsigned() ^ TIME_SIGN,
                    &event::pack(event, target, source_slot as u32),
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
    distinguish_sources(&mut sources.names, &sources.projects);
    let mut names = HashMap::new();
    for (index, name) in sources.names.iter().enumerate() {
        names
            .entry(sources.projects[index])
            .or_insert_with(|| name.clone());
    }
    let mut origins = Vec::new();
    let mut origin_labels = Vec::new();
    origins
        .try_reserve_exact(event_count)
        .context("Cannot allocate timeline row origins")?;
    origin_labels
        .try_reserve_exact(event_count)
        .context("Cannot allocate timeline source labels")?;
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
                let (event, target, source_slot) = event::unpack(&record)?;
                let source = sources
                    .names
                    .get(source_slot as usize)
                    .context("Missing timeline source label")?;
                origins.push(target);
                origin_labels.push(source.clone());
                csv.write_record([
                    format_datetime_with_precision(time, 9).as_bytes(),
                    source.as_bytes(),
                    (target.row_index + 1).to_string().as_bytes(),
                    event,
                ])
                .context("Cannot write event")?;
                record.clear();
            }
            Ok(None)
        },
    )?;
    store.attach_origins(
        &result.meta.id,
        RowOrigins::mapped_labeled(origins, names, origin_labels),
    )?;
    Ok(result)
}

#[derive(Default)]
struct LogSourceTable {
    names: Vec<String>,
    projects: Vec<Uuid>,
    logs: HashMap<usize, usize>,
    parents: HashMap<Uuid, HashMap<String, usize>>,
}

impl LogSourceTable {
    fn push(&mut self, project: Uuid, name: String) -> usize {
        let slot = self.names.len();
        self.names.push(name);
        self.projects.push(project);
        slot
    }

    fn intern_log(&mut self, index: usize, name: &str, project: Uuid) -> usize {
        if let Some(&slot) = self.logs.get(&index) {
            return slot;
        }
        let slot = self.push(project, name.to_owned());
        self.logs.insert(index, slot);
        slot
    }

    fn intern_parent(&mut self, project: Uuid, name: &str) -> usize {
        if let Some(slot) = self
            .parents
            .get(&project)
            .and_then(|names| names.get(name))
            .copied()
        {
            return slot;
        }
        let slot = self.push(project, name.to_owned());
        self.parents
            .entry(project)
            .or_default()
            .insert(name.to_owned(), slot);
        slot
    }
}

// Independent views can contain different projects with identical file names,
// and the same project can appear in more than one timeline log.
fn distinguish_sources(names: &mut [String], projects: &[Uuid]) {
    debug_assert_eq!(names.len(), projects.len());
    let mut used = HashSet::new();
    let mut duplicates = HashSet::new();
    for name in names.iter() {
        if !used.insert(name.clone()) {
            duplicates.insert(name.clone());
        }
    }
    for (index, name) in names.iter_mut().enumerate() {
        if duplicates.contains(name) {
            let base = format!("{} [{}]", name, projects[index]);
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
