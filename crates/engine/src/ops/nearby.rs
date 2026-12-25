//! Nearby source events become an ordinary, independently annotated result case.
use std::{collections::BTreeMap, io::Write};

use anyhow::Context;
use polars::prelude::DataFrame;
use serde::Deserialize;
use uuid::Uuid;

use crate::{
    error::AppError,
    export::{
        headers::GeneratedHeaders, ranks::RowRanks, record_sink::RecordSink,
        sorted_runs::ExternalSorter,
    },
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta, ProjectSummary},
    project_io::{ProjectBatch, ProjectBatchReader, INTERNAL_ORIGINAL},
    store::{ProjectsStore, RowOrigins},
    value_utils::{anyvalue_text, json_kind},
};

use super::{
    analysis_data::{AnalysisSource, MatchScope},
    derived_csv,
    query::QuerySpec,
    surround::{surrounding_indices, SurroundMode},
};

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
    AnalysisSource::open_matching(
        store,
        payload.project_id,
        QuerySpec::default(),
        MatchScope::Table { expected: None },
        None,
        job,
        |mut snapshot, tx| {
            let source = &snapshot.meta;
            derived_csv::check_datetime_formats(source, &payload.expected_datetime_formats)?;
            let column = source.require_column(&payload.column_id)?;
            let rows = surrounding_indices(
                store,
                source,
                column,
                payload.row_index,
                SurroundMode::Window,
                u64::from(payload.minutes) * 60,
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
            snapshot.rows = rows.into();
            open_source_rows(
                store,
                &snapshot,
                tx,
                &format!("nearby-{}m-{}", payload.minutes, source_row),
                description,
                job,
            )
        },
    )
}

pub(super) fn open_source_rows(
    store: &ProjectsStore,
    snapshot: &AnalysisSource,
    tx: rusqlite::Transaction<'_>,
    prefix: &str,
    description: String,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let source = &snapshot.meta;
    crate::import::check_generated_columns(source.columns.len() + 1)?;
    let rows = snapshot.rows.clone().into_ids();
    let input = store.row_origins(&source.id);
    let mut origins = Vec::new();
    if let Some(parent) = &input {
        for (position, original) in rows.iter().enumerate() {
            if position.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            origins.push(parent.row(*original)?);
        }
    }
    let json = source.is_json();
    let extension = if json { "jsonl" } else { "csv" };
    let filename = format!(
        "{prefix}-{}.{extension}",
        derived_csv::safe_name(&source.name)
    );
    let trace = GeneratedHeaders::source_row(source);
    // The first output field is the source row number.
    let source_columns = std::iter::once(derived_csv::Field::Computed)
        .chain(source.columns.iter().map(derived_csv::Field::Original))
        .collect::<Vec<_>>();
    let selected = SourceRows {
        store,
        snapshot,
        rows: &rows,
        job,
    };
    let result = if json {
        let columns = json_columns(source, &trace);
        let key =
            serde_json::to_string(&trace).context("failed to encode nearby source row label")?;
        derived_csv::open_jsonl(store, &filename, description, job, &columns, |output| {
            selected.write(
                output,
                &[INTERNAL_ORIGINAL.to_owned()],
                |writer, batch, ranks| {
                    for &rank in ranks {
                        job.check_cancelled()?;
                        let id = rows[rank];
                        write_json_record(writer, &key, &batch.frame, id - batch.offset, id)?;
                    }
                    Ok(())
                },
            )
        })?
    } else {
        derived_csv::open_encoded_csv(
            store,
            &filename,
            description,
            job,
            derived_csv::CsvOptions {
                fields: &source_columns,
                allow_short_rows: true,
                ..Default::default()
            },
            |output, builder| selected.write_csv(output, builder, &trace),
        )?
    };
    let result = derived_csv::finish_result(
        store,
        source,
        result,
        source_columns,
        |id| {
            crate::storage::copy_annotations(&tx, &rows, &store.database_path(id), job)?;
            snapshot.verify_revision()
        },
        job,
    )?;
    let origins = if let Some(parent) = input {
        parent.remap(origins)
    } else {
        RowOrigins::selection(source, rows)
    };
    store.attach_origins(&result.meta.id, origins)?;
    Ok(result)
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
    output: &mut dyn Write,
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

struct SourceRows<'a> {
    store: &'a ProjectsStore,
    snapshot: &'a AnalysisSource,
    rows: &'a [usize],
    job: &'a JobContext,
}

impl SourceRows<'_> {
    fn write_csv(
        &self,
        output: &mut dyn Write,
        builder: &csv::WriterBuilder,
        trace: &str,
    ) -> Result<derived_csv::RowTypes, AppError> {
        let source = &self.snapshot.meta;
        let mut header = builder.from_writer(&mut *output);
        header
            .write_record(
                std::iter::once(trace).chain(source.columns.iter().map(|c| c.source.as_str())),
            )
            .context("failed to write nearby CSV headers")?;
        header
            .flush()
            .context("failed to flush nearby CSV headers")?;
        drop(header);
        let mut columns = source.column_ids();
        let mut types = json_kind::column(source).map(|column| {
            columns.push(column.to_owned());
            vec![Vec::new(); self.rows.len()]
        });
        let mut record = crate::export::CsvRecord::default();
        self.write(output, &columns, |writer, batch, ranks| {
            let mut csv = builder.from_writer(writer);
            for &rank in ranks {
                self.job.check_cancelled()?;
                let original = self.rows[rank];
                let index = original - batch.offset;
                if let Some(rows) = &mut types {
                    rows[rank].push(json_kind::CSV);
                    rows[rank].extend_from_slice(json_kind::stored(
                        &batch.frame,
                        index,
                        source.columns.len(),
                    )?);
                }
                write_csv_record(
                    &mut csv,
                    &batch.frame,
                    &source.columns,
                    index,
                    original,
                    &mut record,
                )?;
            }
            csv.flush().context("failed to flush nearby CSV rows")?;
            Ok(())
        })?;
        Ok(types)
    }

    fn write(
        &self,
        output: &mut dyn Write,
        columns: &[String],
        mut encode: impl FnMut(&mut dyn Write, &ProjectBatch, &[usize]) -> Result<(), AppError>,
    ) -> Result<(), AppError> {
        let rows = self.rows;
        let job = self.job;
        let mut reader = ProjectBatchReader::for_rows(&self.snapshot.revision.path, columns, rows)?;
        let progress = |written: usize| {
            job.report_progress(
                written as u64,
                Some(rows.len() as u64),
                Some("Preparing result rows".into()),
            );
        };
        let mut positions = Vec::new();
        let mut written = 0;
        if rows.is_sorted() || reader.can_stream_in_order(rows, job)? {
            while let Some(&first) = rows.get(written) {
                let batch = reader.batch_at_row(first, job)?;
                let range = batch.offset..batch.offset + batch.frame.height();
                positions.clear();
                while rows.get(written).is_some_and(|row| range.contains(row)) {
                    positions.push(written);
                    written += 1;
                }
                encode(output, &batch, &positions)?;
                progress(written);
            }
            return Ok(());
        }
        // Interleaved timestamps would repeatedly decode the same batches.
        // Encode in source order, then merge the records by their output positions.
        let workspace = derived_csv::GeneratedWorkspace::new(self.store)?;
        let mut ranks = RowRanks::new(
            reader.total_rows(),
            rows,
            &workspace.path.join("ranks"),
            job,
        )?;
        let mut sorter = ExternalSorter::new(&workspace.path.join("records"))?;
        let mut remaining = derived_csv::RESULT_BYTES;
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch?;
            positions.clear();
            for id in batch.offset..batch.offset + batch.frame.height() {
                if let Some(rank) = ranks.get(id, job)? {
                    positions.push(rank);
                }
            }
            if positions.is_empty() {
                continue;
            }
            let mut sink = RecordSink::new(&mut sorter, &positions, job);
            if self.snapshot.meta.is_json() {
                sink = sink.json_lines();
            }
            let bytes = sink.encode(|writer| encode(writer, &batch, &positions))?;
            remaining = remaining
                .checked_sub(bytes)
                .ok_or_else(derived_csv::result_too_large)?;
            written += positions.len();
            progress(written);
        }
        drop(ranks);
        drop(reader);
        sorter.finish(job)?.write_in_order(output, rows.len(), job)
    }
}

fn write_csv_record(
    csv: &mut csv::Writer<impl Write>,
    frame: &DataFrame,
    columns: &[ColumnMeta],
    index: usize,
    original: usize,
    record: &mut crate::export::CsvRecord,
) -> Result<(), AppError> {
    record.clear();
    record.push(Some(&(original + 1).to_string()));
    for column in columns {
        let value = frame
            .column(&column.id)
            .context("failed to read nearby output column")?
            .get(index)
            .context("failed to read nearby output value")?;
        let text = anyvalue_text(&value);
        record.push(text.as_deref().or_else(|| column.group_missing_label()));
    }
    csv.write_record(record.finish())
        .context("failed to write nearby CSV row")?;
    Ok(())
}
