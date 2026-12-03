//! Nearby source events become an ordinary, independently annotated CSV case.
use std::{collections::HashMap, path::Path};

use anyhow::Context;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    analysis::temporal::datetime_value_nanos,
    error::AppError,
    jobs::JobContext,
    models::{FlagEntry, ProjectMeta, ProjectSummary},
    project_io::{read_page_rows_dataframe_with_job, ProjectBatchReader},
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
    for (position, original) in rows.iter().enumerate() {
        if position.is_multiple_of(1024) {
            job.check_cancelled()?;
        }
        if let Some(entry) = flags.get(original) {
            remapped.insert(position, entry.clone());
        }
    }
    drop(flags);
    let source_row = payload.row_index + 1;
    let filename = format!(
        "nearby-{}m-{}-{}.csv",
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
    let result = derived_csv::open_csv(
        store,
        &filename,
        description,
        job,
        derived_csv::CsvOptions {
            byte_limit: Some(CSV_LIMIT),
            // The owned CSV preserves the source schema and adds one column.
            max_columns: source.columns.len() + 1,
            ..Default::default()
        },
        |csv| write_rows(csv, &source, &path, &rows, job),
    )?;
    finish_result(store, result, remapped, job)
}

fn nearby_rows(
    path: &Path,
    column: &str,
    lower: i64,
    upper: i64,
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    let mut reader =
        ProjectBatchReader::open(path, &[column.to_owned()]).map_err(AppError::from)?;
    let total = reader.total_rows();
    let mut matches = Vec::new();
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
    Ok(order.into_iter().map(|index| matches[index].1).collect())
}

fn write_rows(
    csv: &mut csv::Writer<derived_csv::CsvOutput>,
    source: &ProjectMeta,
    path: &Path,
    rows: &[usize],
    job: &JobContext,
) -> Result<(), AppError> {
    let mut trace = "Source row".to_string();
    let mut suffix = 2;
    while source
        .columns
        .iter()
        .any(|column| column.label.eq_ignore_ascii_case(&trace))
    {
        trace = format!("Source row ({suffix})");
        suffix += 1;
    }
    let headers = std::iter::once(trace.as_str())
        .chain(source.columns.iter().map(|column| column.label.as_str()));
    csv.write_record(headers)
        .context("failed to write nearby CSV headers")?;
    let columns = source
        .columns
        .iter()
        .map(|column| column.id.clone())
        .collect::<Vec<_>>();
    let mut record = csv::StringRecord::new();
    if rows.is_sorted() {
        // Time-ordered logs are normally already in source order. Keep one
        // projected reader rather than decoding their row groups per page.
        let mut reader =
            ProjectBatchReader::for_rows(path, &columns, rows).map_err(AppError::from)?;
        let mut next = 0;
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch.map_err(AppError::from)?;
            let end = batch.offset + batch.frame.height();
            while let Some(&original) = rows.get(next).filter(|&&original| original < end) {
                job.check_cancelled()?;
                let index = original.checked_sub(batch.offset).ok_or_else(|| {
                    AppError::Message("Nearby source rows changed while reading.".into())
                })?;
                write_record(csv, &batch.frame, &columns, index, original, &mut record)?;
                next += 1;
            }
            job.report_progress(
                next as u64,
                Some(rows.len() as u64),
                Some("Preparing nearby CSV".into()),
            );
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
    for (batch_index, ids) in rows.chunks(OUTPUT_BATCH_ROWS).enumerate() {
        job.check_cancelled()?;
        let frame =
            read_page_rows_dataframe_with_job(path, &columns, ids, job).map_err(AppError::from)?;
        for (index, original) in ids.iter().enumerate() {
            job.check_cancelled()?;
            write_record(csv, &frame, &columns, index, *original, &mut record)?;
        }
        job.report_progress(
            (batch_index * OUTPUT_BATCH_ROWS + ids.len()) as u64,
            Some(rows.len() as u64),
            Some("Preparing nearby CSV".into()),
        );
    }
    Ok(())
}

fn write_record(
    csv: &mut csv::Writer<derived_csv::CsvOutput>,
    frame: &polars::prelude::DataFrame,
    columns: &[String],
    index: usize,
    original: usize,
    record: &mut csv::StringRecord,
) -> Result<(), AppError> {
    record.clear();
    record.push_field(&(original + 1).to_string());
    for column in columns {
        let value = frame
            .column(column)
            .context("failed to read nearby output column")?
            .get(index)
            .context("failed to read nearby output value")?;
        record.push_field(anyvalue_text(&value).as_deref().unwrap_or_default());
    }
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
