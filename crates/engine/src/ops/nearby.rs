//! Nearby source events become an ordinary, independently annotated result case.
use std::{
    collections::{BTreeMap, HashMap},
    io::Write,
    path::Path,
};

use anyhow::Context;
use polars::prelude::DataFrame;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    analysis::{datetime::DateTimeFormat, temporal::datetime_value_nanos},
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, FlagEntry, ProjectMeta, ProjectSummary},
    project_io::{
        read_page_rows_dataframe_with_job, ProjectBatch, ProjectBatchReader, INTERNAL_ORIGINAL,
    },
    store::ProjectsStore,
    value_utils::{anyvalue_text, json_kind},
};

use super::{cell::get_cell_with_meta, derived_csv, query::cancellable_order};

const CSV_LIMIT: derived_csv::CsvLimit = derived_csv::CsvLimit {
    bytes: 64 * 1024 * 1024,
    message: "Result CSV exceeds 64 MiB. Narrow the selection.",
};
const JSONL_LIMIT: derived_csv::CsvLimit = derived_csv::CsvLimit {
    bytes: CSV_LIMIT.bytes,
    message: "Result JSONL exceeds 64 MiB. Narrow the selection.",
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
    #[serde(default)]
    #[ts(as = "Option<BTreeMap<String, Option<String>>>", optional)]
    pub expected_datetime_formats: BTreeMap<String, Option<String>>,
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
    let (source, _) = store.project_data(&payload.project_id)?;
    derived_csv::check_datetime_formats(&source, &payload.expected_datetime_formats)?;
    let column = source.require_column(&payload.column_id)?;
    let datetime_format = source.datetime_format(&column.id)?;
    let anchor = get_cell_with_meta(store, &source, payload.row_index, &column.id, job)?
        .datetime_nanos
        .and_then(|value| value.parse::<i64>().ok())
        .ok_or_else(|| {
            AppError::Message("This row has no valid datetime in the chosen column.".into())
        })?;
    let radius = i128::from(payload.minutes) * 60_000_000_000;
    let lower = (i128::from(anchor) - radius).max(i128::from(i64::MIN)) as i64;
    let upper = (i128::from(anchor) + radius).min(i128::from(i64::MAX)) as i64;
    let path = store.project_dir(&source.id).join("data.parquet");
    let rows = nearby_rows(
        &path,
        &column.id,
        datetime_format.as_ref(),
        lower,
        upper,
        job,
    )?;
    let source_row = payload.row_index + 1;
    let timestamp_label = &column.label;
    let description = format!(
        "Nearby events from {} around source row {} ({}, ±{} minutes)",
        source.source_file_name.as_deref().unwrap_or(&source.name),
        source_row,
        timestamp_label,
        payload.minutes,
    );
    open_source_rows(
        store,
        &source,
        &rows,
        super::analysis_data::selected_annotations(store, &source, &rows, None, job)?,
        &format!("nearby-{}m-{}", payload.minutes, source_row),
        description,
        job,
    )
}

pub(super) fn open_source_rows(
    store: &ProjectsStore,
    source: &ProjectMeta,
    rows: &[usize],
    mut flags: HashMap<usize, FlagEntry>,
    prefix: &str,
    description: String,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let path = store.project_dir(&source.id).join("data.parquet");
    let mut remapped = HashMap::new();
    for (position, original) in rows.iter().enumerate() {
        if position.is_multiple_of(1024) {
            job.check_cancelled()?;
        }
        if let Some(entry) = flags.remove(original) {
            remapped.insert(position, entry);
        }
    }
    drop(flags);
    let json = source.is_json();
    let extension = if json { "jsonl" } else { "csv" };
    let filename = format!(
        "{prefix}-{}.{extension}",
        derived_csv::safe_name(&source.name)
    );
    let trace = source_row_label(source, json);
    // The first output field is the source row number.
    let source_columns = std::iter::once(derived_csv::Field::Computed)
        .chain(source.columns.iter().map(derived_csv::Field::Original))
        .collect::<Vec<_>>();
    let result = if json {
        let columns = json_columns(source, &trace);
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
                    rows,
                    job,
                    "Preparing result JSONL",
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
                fields: &source_columns,
                byte_limit: Some(CSV_LIMIT),
                max_columns: source.columns.len() + 1,
                allow_short_rows: true,
                ..Default::default()
            },
            |csv| write_csv_rows(csv, source, &trace, &path, rows, job),
        )?
    };
    derived_csv::finish_result(store, source, result, source_columns, Some(&remapped), job)
}

fn nearby_rows(
    path: &Path,
    column: &str,
    datetime_format: Option<&DateTimeFormat>,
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
            if let Some(nanos) = datetime_value_nanos(&value, datetime_format)
                .filter(|n| (lower..=upper).contains(n))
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

fn source_row_label(source: &ProjectMeta, json: bool) -> String {
    use crate::search::fold_case;
    let mut reserved = std::collections::HashSet::new();
    for c in &source.columns {
        reserved.insert(fold_case(&c.label));
        reserved.insert(fold_case(&c.source));
        if json {
            if let Some(key) = c.source.split('/').nth(1) {
                reserved.insert(fold_case(key));
            }
        }
    }
    let mut trace = "Source row".to_string();
    let mut suffix = 2;
    while reserved.contains(&fold_case(&trace))
        || (json && reserved.contains(&fold_case(&format!("/{trace}"))))
    {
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
        source_position: None,
        source_occurrence: None,
        origin: Some(crate::models::ColumnOrigin::Computed),
        alias: None,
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
    rows: &[usize],
    job: &JobContext,
) -> Result<derived_csv::RowTypes, AppError> {
    let headers =
        std::iter::once(trace).chain(source.columns.iter().map(|column| column.source.as_str()));
    csv.write_record(headers)
        .context("failed to write nearby CSV headers")?;
    let mut columns = source
        .columns
        .iter()
        .map(|column| column.id.clone())
        .collect::<Vec<_>>();
    let mut types = json_kind::column(source).map(|column| {
        columns.push(column.to_owned());
        Vec::new()
    });
    let mut record = crate::export::CsvRecord::default();
    for_nearby_rows(
        path,
        &columns,
        rows,
        job,
        "Preparing nearby CSV",
        |frame, index, original| {
            if let Some(rows) = &mut types {
                let mut tags = vec![json_kind::CSV];
                tags.extend_from_slice(json_kind::stored(frame, index, source.columns.len())?);
                rows.push(tags);
            }
            write_csv_record(
                csv,
                frame,
                &columns[..source.columns.len()],
                index,
                original,
                &mut record,
            )
        },
    )?;
    Ok(types)
}

fn for_nearby_rows(
    path: &Path,
    columns: &[String],
    rows: &[usize],
    job: &JobContext,
    progress: &str,
    mut write: impl FnMut(&DataFrame, usize, usize) -> Result<(), AppError>,
) -> Result<(), AppError> {
    if rows.is_sorted() {
        // Time-ordered logs are normally already in source order. Keep one
        // projected reader rather than decoding their row groups per page.
        let mut reader =
            ProjectBatchReader::for_rows(path, columns, rows).map_err(AppError::from)?;
        let mut pending = rows;
        while let Some((batch, selected)) = reader.next_selected(&mut pending, job)? {
            for &original in selected {
                job.check_cancelled()?;
                write(&batch.frame, original - batch.offset, original)?;
            }
            job.report_progress(
                (rows.len() - pending.len()) as u64,
                Some(rows.len() as u64),
                Some(progress.into()),
            );
        }
        return Ok(());
    }
    // The page path reads at least one batch per chunk. Keep a single cached
    // batch when the actual output order can meet that budget, including logs
    // with a few out-of-order events or equal-time rows near a batch boundary.
    let chunk_count = rows.len().div_ceil(OUTPUT_BATCH_ROWS);
    let cached_reader = if chunk_count > 1 {
        let reader = ProjectBatchReader::for_rows(path, columns, rows).map_err(AppError::from)?;
        reader
            .batch_visits_at_most(rows, chunk_count, job)
            .map_err(AppError::from)?
            .then_some(reader)
    } else {
        None
    };
    if let Some(mut reader) = cached_reader {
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
    record: &mut crate::export::CsvRecord,
) -> Result<(), AppError> {
    record.clear();
    record.push(Some(&(original + 1).to_string()));
    for column in columns {
        let value = frame
            .column(column)
            .context("failed to read nearby output column")?
            .get(index)
            .context("failed to read nearby output value")?;
        let text = anyvalue_text(&value);
        record.push(text.as_deref());
    }
    csv.write_record(record.finish())
        .context("failed to write nearby CSV row")?;
    Ok(())
}
