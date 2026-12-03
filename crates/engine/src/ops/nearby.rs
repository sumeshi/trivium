//! Nearby source events become an ordinary, independently annotated result case.
use std::{collections::HashMap, io::Write, path::Path};

use anyhow::Context;
use polars::prelude::DataFrame;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    analysis::temporal::datetime_value_nanos,
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, FlagEntry, ProjectMeta, ProjectSummary},
    project_io::{
        read_page_rows_dataframe_with_job, ProjectBatch, ProjectBatchReader, INTERNAL_ORIGINAL,
    },
    storage::{load_flag_snapshot, save_flags},
    store::ProjectsStore,
    value_utils::anyvalue_text,
};

use super::{
    cell::{get_cell_with_job, GetCellPayload},
    derived_csv,
    projects::{delete_project, ProjectRequest},
    query::cancellable_order,
};

const CSV_LIMIT: derived_csv::CsvLimit = derived_csv::CsvLimit {
    bytes: 64 * 1024 * 1024,
    message: "Nearby CSV exceeds 64 MiB. Choose a shorter time window.",
};
const JSONL_LIMIT: derived_csv::CsvLimit = derived_csv::CsvLimit {
    bytes: CSV_LIMIT.bytes,
    message: "Nearby JSONL exceeds 64 MiB. Choose a shorter time window.",
};
const OUTPUT_BATCH_ROWS: usize = 64;

#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OpenNearbyCsvPayload {
    pub project_id: Uuid,
    /// Zero-based original row in the source case, never a result position.
    pub row_index: usize,
    pub column_id: String,
    pub minutes: u32,
}

/// A result remains private until its data and annotations are both complete.
struct PendingResult<'a> {
    store: &'a ProjectsStore,
    id: Uuid,
    ready: bool,
}

impl Drop for PendingResult<'_> {
    fn drop(&mut self) {
        if self.ready {
            return;
        }
        if delete_project(
            self.store,
            ProjectRequest {
                project_id: self.id,
            },
        )
        .is_err()
        {
            // This newly generated directory is exclusively ours. A failed
            // annotation write may also leave its metadata unreadable.
            let _ = std::fs::remove_dir_all(self.store.project_dir(&self.id));
        }
    }
}

pub fn open_nearby_csv(
    store: &ProjectsStore,
    payload: OpenNearbyCsvPayload,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    job.check_cancelled()?;
    if payload.minutes == 0 {
        return Err(AppError::Message("Choose a positive time window.".into()));
    }
    let source = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;
    let anchor = get_cell_with_job(
        store,
        GetCellPayload {
            project_id: payload.project_id,
            row_index: payload.row_index,
            column_id: payload.column_id.clone(),
        },
        job,
    )?
    .datetime_nanos
    .and_then(|value| value.parse::<i64>().ok())
    .ok_or_else(|| {
        AppError::Message("This row has no valid datetime in the chosen column.".into())
    })?;
    let radius = i128::from(payload.minutes) * 60_000_000_000;
    let lower = (i128::from(anchor) - radius).max(i128::from(i64::MIN)) as i64;
    let upper = (i128::from(anchor) + radius).min(i128::from(i64::MAX)) as i64;
    let path = store.project_dir(&source.id).join("data.parquet");
    // A source case is immutable; only its independent annotations are mutable.
    let (flags, _) =
        load_flag_snapshot(&store.database_path(&source.id)).map_err(AppError::from)?;
    let rows = nearby_rows(&path, &payload.column_id, lower, upper, job)?;
    let mut remapped = HashMap::new();
    for (position, original) in rows.ids.iter().enumerate() {
        if position.is_multiple_of(1024) {
            job.check_cancelled()?;
        }
        if let Some(entry) = flags.get(original) {
            remapped.insert(position, entry.clone());
        }
    }
    drop(flags);
    let source_row = payload.row_index + 1;
    let json = matches!(
        source.source_format.as_deref(),
        Some("json" | "jsonl" | "ndjson")
    );
    let extension = if json { "jsonl" } else { "csv" };
    let filename = format!(
        "nearby-{}m-{}-{}.{extension}",
        payload.minutes,
        source_row,
        derived_csv::safe_name(&source.name)
    );
    let timestamp_label = source
        .columns
        .iter()
        .find(|column| column.id == payload.column_id)
        .map_or(payload.column_id.as_str(), |column| column.label.as_str());
    let description = format!(
        "Nearby events from {} around source row {} ({} · ±{} minutes)",
        source.source_file_name.as_deref().unwrap_or(&source.name),
        source_row,
        timestamp_label,
        payload.minutes,
    );
    let trace = source_row_label(&source, json);
    let result = if json {
        let columns = json_columns(&source, &trace);
        let key =
            serde_json::to_string(&trace).context("failed to encode nearby source row label")?;
        derived_csv::open_jsonl(
            store,
            &filename,
            description,
            job,
            JSONL_LIMIT,
            &columns,
            |output| {
                for_nearby_rows(
                    &path,
                    &[INTERNAL_ORIGINAL.to_owned()],
                    &rows,
                    job,
                    "Preparing nearby JSONL",
                    |frame, index, original| {
                        write_json_record(output, &key, frame, index, original)
                    },
                )
            },
        )?
    } else {
        derived_csv::open_csv(
            store,
            &filename,
            description,
            job,
            derived_csv::CsvOptions {
                byte_limit: Some(CSV_LIMIT),
                max_columns: source.columns.len() + 1,
                allow_short_rows: true,
                ..Default::default()
            },
            |csv| write_csv_rows(csv, &source, &trace, &path, &rows, job),
        )?
    };
    finish_result(store, result, remapped, job)
}

struct NearbyRows {
    ids: Vec<usize>,
    descending_source: bool,
}

fn nearby_rows(
    path: &Path,
    column: &str,
    lower: i64,
    upper: i64,
    job: &JobContext,
) -> Result<NearbyRows, AppError> {
    let mut reader =
        ProjectBatchReader::open(path, &[column.to_owned()]).map_err(AppError::from)?;
    let total = reader.total_rows();
    let mut matches = Vec::new();
    let mut descending_source = true;
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let series = batch
            .frame
            .column(column)
            .context("failed to read nearby datetime column")?;
        for index in 0..batch.frame.height() {
            if index.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            let value = series
                .get(index)
                .context("failed to read nearby datetime value")?;
            if let Some(nanos) =
                datetime_value_nanos(&value).filter(|n| (lower..=upper).contains(n))
            {
                descending_source &= matches
                    .last()
                    .is_none_or(|&(previous, _)| previous >= nanos);
                matches.push((nanos, batch.offset + index));
            }
        }
        job.report_progress(
            (batch.offset + batch.frame.height()) as u64,
            Some(total as u64),
            Some("Finding nearby events".into()),
        );
    }
    let order = cancellable_order(
        matches.len(),
        |a, b| matches[a].cmp(&matches[b]),
        || job.check_cancelled(),
    )?;
    Ok(NearbyRows {
        ids: order.into_iter().map(|index| matches[index].1).collect(),
        descending_source,
    })
}

fn source_row_label(source: &ProjectMeta, json: bool) -> String {
    let mut trace = "Source row".to_string();
    let mut suffix = 2;
    while source.columns.iter().any(|column| {
        column.label.eq_ignore_ascii_case(&trace)
            || (json
                && column
                    .source
                    .split('/')
                    .nth(1)
                    .is_some_and(|key| key.eq_ignore_ascii_case(&trace)))
    }) {
        trace = format!("Source row ({suffix})");
        suffix += 1;
    }
    trace
}

fn json_columns(source: &ProjectMeta, trace: &str) -> Vec<ColumnMeta> {
    let provenance = ColumnMeta {
        id: String::new(),
        label: trace.to_owned(),
        source: format!("/{trace}"),
        order: 0,
    };
    std::iter::once(provenance)
        .chain(source.columns.iter().cloned())
        .enumerate()
        .map(|(order, column)| ColumnMeta {
            id: crate::import::column_id(order),
            order,
            ..column
        })
        .collect()
}

fn write_json_record(
    output: &mut impl Write,
    key: &str,
    frame: &DataFrame,
    index: usize,
    original: usize,
) -> Result<(), AppError> {
    let value = frame
        .column(INTERNAL_ORIGINAL)
        .context("failed to read nearby original records")?
        .get(index)
        .context("failed to read nearby original record")?;
    let text = anyvalue_text(&value);
    // The JSON import stores a compact original object. Splice only its outer
    // braces so nested values and original number spellings survive verbatim.
    let contents = text
        .as_deref()
        .and_then(|text| text.strip_prefix('{'))
        .and_then(|text| text.strip_suffix('}'))
        .context("nearby original record is not a JSON object")?;
    write!(output, "{{{key}:{}", original + 1).context("failed to write nearby JSONL row")?;
    if !contents.is_empty() {
        write!(output, ",{contents}").context("failed to write nearby JSONL row")?;
    }
    writeln!(output, "}}").context("failed to write nearby JSONL row")?;
    Ok(())
}

fn write_csv_rows(
    csv: &mut csv::Writer<impl Write>,
    source: &ProjectMeta,
    trace: &str,
    path: &Path,
    rows: &NearbyRows,
    job: &JobContext,
) -> Result<(), AppError> {
    let headers =
        std::iter::once(trace).chain(source.columns.iter().map(|column| column.source.as_str()));
    csv.write_record(headers)
        .context("failed to write nearby CSV headers")?;
    let columns = source
        .columns
        .iter()
        .map(|column| column.id.clone())
        .collect::<Vec<_>>();
    let mut record = csv::StringRecord::new();
    for_nearby_rows(
        path,
        &columns,
        rows,
        job,
        "Preparing nearby CSV",
        |frame, index, original| {
            write_csv_record(csv, frame, &columns, index, original, &mut record)
        },
    )
}

fn for_nearby_rows(
    path: &Path,
    columns: &[String],
    selection: &NearbyRows,
    job: &JobContext,
    progress: &str,
    mut write: impl FnMut(&DataFrame, usize, usize) -> Result<(), AppError>,
) -> Result<(), AppError> {
    let rows = &selection.ids;
    if rows.is_sorted() {
        // Time-ordered logs are normally already in source order. Keep one
        // projected reader rather than decoding their row groups per page.
        let mut reader =
            ProjectBatchReader::for_rows(path, columns, rows).map_err(AppError::from)?;
        let mut next = 0;
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch.map_err(AppError::from)?;
            let end = batch.offset + batch.frame.height();
            while let Some(&original) = rows.get(next).filter(|&&original| original < end) {
                job.check_cancelled()?;
                let index = original.checked_sub(batch.offset).ok_or_else(|| {
                    AppError::Message("Nearby source rows changed while reading.".into())
                })?;
                write(&batch.frame, index, original)?;
                next += 1;
            }
            job.report_progress(next as u64, Some(rows.len() as u64), Some(progress.into()));
            if next == rows.len() {
                break;
            }
            if rows[next] >= reader.current_row_group_end() {
                reader.skip_current_row_group();
            }
        }
        if next != rows.len() {
            return Err(AppError::Message(
                "Nearby source rows changed while reading.".into(),
            ));
        }
        return Ok(());
    }
    if selection.descending_source {
        // Traverse projected batches near the requested rows on newest-first
        // logs. Exact-time ties can still require ascending source row IDs.
        let mut reader =
            ProjectBatchReader::for_rows(path, columns, rows).map_err(AppError::from)?;
        let mut cached: Option<ProjectBatch> = None;
        for (position, &original) in rows.iter().enumerate() {
            job.check_cancelled()?;
            if cached.as_ref().is_none_or(|batch| {
                !(batch.offset..batch.offset + batch.frame.height()).contains(&original)
            }) {
                drop(cached.take());
                cached = Some(reader.batch_at_row(original, job).map_err(AppError::from)?);
            }
            let batch = cached.as_ref().expect("projected row batch");
            write(&batch.frame, original - batch.offset, original)?;
            let written = position + 1;
            if written.is_multiple_of(OUTPUT_BATCH_ROWS) || written == rows.len() {
                job.report_progress(
                    written as u64,
                    Some(rows.len() as u64),
                    Some(progress.into()),
                );
            }
        }
        return Ok(());
    }
    for (batch_index, ids) in rows.chunks(OUTPUT_BATCH_ROWS).enumerate() {
        job.check_cancelled()?;
        let frame =
            read_page_rows_dataframe_with_job(path, columns, ids, job).map_err(AppError::from)?;
        for (index, original) in ids.iter().enumerate() {
            job.check_cancelled()?;
            write(&frame, index, *original)?;
        }
        job.report_progress(
            (batch_index * OUTPUT_BATCH_ROWS + ids.len()) as u64,
            Some(rows.len() as u64),
            Some(progress.into()),
        );
    }
    Ok(())
}

fn write_csv_record(
    csv: &mut csv::Writer<impl Write>,
    frame: &DataFrame,
    columns: &[String],
    index: usize,
    original: usize,
    record: &mut csv::StringRecord,
) -> Result<(), AppError> {
    record.clear();
    record.push_field(&(original + 1).to_string());
    let mut present_fields = record.len();
    for column in columns {
        let value = frame
            .column(column)
            .context("failed to read nearby output column")?
            .get(index)
            .context("failed to read nearby output value")?;
        let text = anyvalue_text(&value);
        record.push_field(text.as_deref().unwrap_or_default());
        if text.is_some() {
            present_fields = record.len();
        }
    }
    // A recovered CSV row represents missing cells by ending early. An
    // explicit empty value still occupies a field and extends the record.
    record.truncate(present_fields);
    csv.write_record(&*record)
        .context("failed to write nearby CSV row")?;
    Ok(())
}

fn finish_result(
    store: &ProjectsStore,
    result: ProjectSummary,
    flags: HashMap<usize, FlagEntry>,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let mut pending = PendingResult {
        store,
        id: result.meta.id,
        ready: false,
    };
    // Final progress is emitted even for a quick operation. A close/cancel
    // received after import must still remove the unpublished result case.
    job.report_progress(1, Some(1), Some("Copying annotations".into()));
    job.check_cancelled()?;
    if !flags.is_empty() {
        save_flags(&store.database_path(&pending.id), &flags).map_err(AppError::from)?;
    }
    job.check_cancelled()?;
    let meta = store
        .try_find(&pending.id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Nearby result is unavailable.".into()))?;
    pending.ready = true;
    Ok(ProjectSummary { meta })
}
