use super::{
    annotations,
    atomic::PreparedOutput,
    csv_fields::{CsvRecord, MissingFields},
    csv_record_limit::write_checked_csv,
    headers::data_headers,
    ranks::RowRanks,
    record_sink::RecordSink,
    sorted_runs::ExternalSorter,
};
use crate::{
    annotation_columns::leading_annotation_width,
    error::AppError,
    import::csv::validate_width,
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta},
    ops::{
        analysis_data::{AnalysisInput, AnalysisSource, MatchScope},
        query::{scope_rows, QuerySpec, ResultRequest},
    },
    project_io::{INTERNAL_SOURCE_RECORD, PROJECT_BATCH_ROWS},
    storage::AnnotationPages,
    store::ProjectsStore,
    value_utils::{anyvalue_text, json_kind},
};
use anyhow::Context;
use polars::prelude::{Column, CsvWriter, DataFrame, SerWriter};
use serde::{Deserialize, Serialize};
use std::{io::Write, path::Path};
use uuid::Uuid;

/// Export selection.
///
/// `filtered` (default) exports the query result and `all` exports every row.
/// `selected` and `filteredExcept` include or exclude IDs in query order.
/// Output columns are independent of `QuerySpec.searchColumns`.
///
/// `includeAnnotations = true` (default) adds the independent `trivium-*`
/// columns. `false` writes only data columns.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct ExportProjectPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub destination: String,
    #[serde(default, rename = "allowOverwrite")]
    #[ts(as = "Option<bool>", optional)]
    pub allow_overwrite: bool,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(flatten)]
    pub spec: QuerySpec,
    /// Output only these base columns (derived trivium columns are kept).
    #[serde(default)]
    pub columns: Option<Vec<String>>,
    /// Included source IDs for "selected" or exclusions for "filteredExcept".
    #[serde(default, rename = "rowIndices")]
    pub row_indices: Option<Vec<usize>>,
    /// Whether to add the derived annotation columns.
    #[serde(default, rename = "includeAnnotations")]
    pub include_annotations: Option<bool>,
}

/// Result of one export.
#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct ExportResult {
    /// Number of data rows written (excluding the header).
    pub rows: usize,
    /// CSV header labels in output order, including leading annotation columns.
    pub columns: Vec<String>,
    /// Project column IDs for the data columns in `columns`, in output order.
    /// Pass these to an export's `columns` field to select the same data columns.
    #[serde(rename = "columnIds")]
    pub column_ids: Vec<String>,
    /// Non-fatal notes, such as an annotation column renamed to avoid a
    /// collision with a data column.
    pub warnings: Vec<String>,
}

/// Export projected source batches, preserving the shared query's display order.
pub fn export_project(
    store: &ProjectsStore,
    payload: ExportProjectPayload,
) -> Result<ExportResult, AppError> {
    export_project_with_job(store, payload, &JobContext::none())
}

pub fn export_project_with_job(
    store: &ProjectsStore,
    request: impl Into<ResultRequest<ExportProjectPayload>>,
    job: &JobContext,
) -> Result<ExportResult, AppError> {
    let request = request.into();
    let payload = request.action;
    payload.spec.validate_filter()?;
    let scope = payload.scope.as_deref().unwrap_or("filtered");
    let expected = request.expected_result_token.as_deref();
    let rows = scope_rows(scope, payload.row_indices, expected)?;
    job.report_progress(0, Some(3), Some("Resolving export rows".into()));
    let mut spec = payload.spec;
    let include_annotations = payload.include_annotations.unwrap_or(true);
    let (target, excluded) = match scope {
        "selected" => (MatchScope::Selected(expected, rows), None),
        "filteredExcept" => (MatchScope::Table(expected), Some(rows)),
        "filtered" => (MatchScope::Table(expected), None),
        "all" => {
            spec.filters = Default::default();
            (MatchScope::Table(None), None)
        }
        other => {
            return Err(AppError::InvalidInput(format!(
                "Unknown export scope: {other}."
            )))
        }
    };
    let input = AnalysisInput::open(store, payload.project_id, job)?;
    let meta = input.meta.clone();
    let output = plan_columns(&meta, payload.columns.as_deref(), include_annotations)?;
    let destination = PreparedOutput::prepare(
        Path::new(&payload.destination),
        store,
        payload.allow_overwrite,
        job,
    )?;
    input.with_matches(spec, target, None, |mut source, read| {
        if let Some(rows) = excluded {
            source.exclude_rows(rows, job)?;
        }
        write_source(
            &source,
            include_annotations.then_some(read.tx),
            output,
            destination,
            job,
        )
    })
}

struct ExportColumns<'a> {
    fields: Vec<&'a ColumnMeta>,
    columns: Vec<String>,
    headers: Vec<String>,
    plan: Vec<annotations::PlannedColumn>,
    warnings: Vec<String>,
}

fn plan_columns<'a>(
    meta: &'a ProjectMeta,
    requested: Option<&[String]>,
    include_annotations: bool,
) -> Result<ExportColumns<'a>, AppError> {
    let (fields, data_headers): (Vec<_>, Vec<_>) =
        data_headers(meta, requested)?.into_iter().unzip();
    let columns: Vec<_> = fields.iter().map(|field| field.id.clone()).collect();
    if columns.is_empty() && !include_annotations {
        return Err(AppError::InvalidInput(
            "Select at least one output column.".into(),
        ));
    }
    let mut warnings = Vec::new();
    if !include_annotations {
        let annotations = crate::annotation_columns::annotation_sources(meta);
        if annotations.known.iter().any(|id| columns.contains(id)) {
            warnings.push("Original Trivium annotation columns are still included. They may contain previous memos, flags, tags or bookmarks. Exclude those columns to omit them.".into());
        }
        if annotations.possible.iter().any(|id| columns.contains(id)) {
            warnings.push("Some included columns may contain older Trivium annotations. Review these columns before sharing.".into());
        }
    }
    if !columns.is_empty() && meta.is_json() {
        warnings.push("CSV does not preserve JSON types. Nulls, missing fields and empty strings all export as empty fields.".into());
    }
    if !meta
        .incomplete_json_parents(&columns.iter().map(String::as_str).collect())
        .is_empty()
    {
        warnings.push("Excluded fields may still appear inside exported JSON parent columns. Review those columns before sharing.".into());
    }
    let plan = if include_annotations {
        annotations::plan_annotation_columns(meta, &columns, &mut warnings)
    } else {
        Vec::new()
    };
    let headers = plan
        .iter()
        .map(|column| column.header.clone())
        .chain(data_headers.into_iter().map(str::to_owned))
        .collect::<Vec<_>>();
    validate_width(
        headers.len(),
        leading_annotation_width(headers.iter().map(String::as_str)),
        format_args!("Exported CSV header"),
    )
    .map_err(|error| {
        AppError::InvalidInput(format!(
            "{error} Select fewer columns or keep existing leading Trivium annotation blocks intact."
        ))
    })?;
    Ok(ExportColumns {
        fields,
        columns,
        headers,
        plan,
        warnings,
    })
}

fn write_source(
    source: &AnalysisSource,
    tx: Option<rusqlite::Transaction<'_>>,
    output: ExportColumns<'_>,
    destination: PreparedOutput<'_>,
    job: &JobContext,
) -> Result<ExportResult, AppError> {
    let ExportColumns {
        fields,
        columns,
        headers,
        plan,
        mut warnings,
    } = output;
    let mut projection = columns.clone();
    let typed_width = json_kind::typed_width(&source.meta)
        .filter(|_| !source.meta.is_json() && !columns.is_empty());
    if typed_width.is_some() {
        projection.push(crate::project_io::INTERNAL_JSON_TYPES.to_owned());
    }
    // Both Parquet and SQLite can stream monotonically selected IDs in either direction.
    let unordered = source.rows.interleaved();
    let preserve_missing = source.meta.source_format.as_deref() == Some("csv");
    let mut missing = MissingFields::default();
    let verify = || source.verify_revision();
    let rows = destination.write(job, verify, |workspace, writer| {
        write_headers(writer, &headers)?;
        job.report_progress(1, Some(3), Some("Writing CSV".into()));
        // Above one annotation per eight rows, sequential reads and the existing
        // CSV sorter are cheaper than random SQLite reads in display order.
        let index_limit = unordered
            .filter(|_| columns.is_empty())
            .map(|ids| ids.len() / 8);
        let pages = tx
            .as_ref()
            .map(|tx| AnnotationPages::new(tx, index_limit, job))
            .transpose()?;
        if columns.is_empty()
            && (unordered.is_none_or(|ids| ids.len() <= PROJECT_BATCH_ROWS)
                || pages.as_ref().is_some_and(AnnotationPages::is_sparse))
        {
            let mut written = 0;
            while written < source.rows.len() {
                job.check_cancelled()?;
                let end = (written + PROJECT_BATCH_ROWS).min(source.rows.len());
                let ids = source.rows.page(written..end);
                let (count, output) = annotations::read_columns(pages.as_ref(), &ids, &plan, job)?;
                write_columns(writer, output, None, None, job)?;
                written += count;
            }
            return Ok(written);
        }
        if projection.is_empty() {
            projection.push(INTERNAL_SOURCE_RECORD.to_owned());
        }
        let mut reader = source.selected_reader(&projection, job)?;
        let mut pending = source.rows.iter().peekable();
        let mut ranks = unordered
            .map(|ids| {
                RowRanks::new(
                    source.meta.total_records,
                    ids,
                    &workspace.join("ranks"),
                    job,
                )
            })
            .transpose()?;
        let mut sorter = unordered
            .map(|_| ExternalSorter::new(&workspace.join("records")))
            .transpose()?;
        let mut written = 0usize;
        loop {
            let mut ids = Vec::new();
            let mut batch_ranks = Vec::new();
            let batch = if let Some(ranks) = &mut ranks {
                let Some(batch) = reader.next_with_job(job).transpose()? else {
                    break;
                };
                for id in batch.offset..batch.offset + batch.frame.height() {
                    if let Some(rank) = ranks.get(id, job)? {
                        ids.push(id);
                        batch_ranks.push(rank);
                    }
                }
                batch
            } else {
                let Some(first) = pending.next() else { break };
                let batch = reader.batch_at_row(first, job)?;
                ids.extend(batch.ordered_ids(first, &mut pending));
                batch
            };
            let mut start = 0;
            while start < ids.len() {
                let (count, mut output) =
                    annotations::read_columns(pages.as_ref(), &ids[start..], &plan, job)?;
                let end = start + count;
                let rows = &ids[start..end];
                let (&first, &last) = rows
                    .first()
                    .zip(rows.last())
                    .context("empty export batch")?;
                let selected = if last >= first && last - first + 1 == count {
                    batch.frame.slice((first - batch.offset) as i64, count)
                } else {
                    batch
                        .take_rows(rows)
                        .context("failed to select export batch")?
                };
                let types = json_kind::Types::bind(&selected, typed_width)?;
                for field in &fields {
                    output.push(super::csv_fields::export_column(&selected, field, types)?);
                }
                let ordered = sorter
                    .as_mut()
                    .map(|sorter| (sorter, &batch_ranks[start..end]));
                write_columns(
                    writer,
                    output,
                    ordered,
                    preserve_missing.then_some(&mut missing),
                    job,
                )?;
                start = end;
                job.check_cancelled()?;
            }
            written += ids.len();
        }
        if written != source.rows.len() {
            return Err(AppError::Conflict(
                "Export rows changed while reading source data.".into(),
            ));
        }
        drop(tx);
        if let Some(sorter) = sorter {
            job.report_progress(2, Some(3), Some("Ordering CSV".into()));
            sorter.finish(job)?.write_in_order(writer, written, job)?;
        }
        Ok(written)
    })?;
    if missing.shortened {
        warnings.push("Trailing missing fields were omitted. Reimport with Recover readable records to preserve them.".into());
    }
    if missing.converted_to_empty {
        warnings.push("CSV cannot distinguish missing interior fields or entirely missing rows from empty text. Those fields were exported as empty. For trailing missing fields, export the columns in source order.".into());
    }
    job.report_progress(3, Some(3), Some("Export complete".into()));
    Ok(ExportResult {
        rows,
        columns: headers,
        column_ids: columns,
        warnings,
    })
}

fn write_headers(writer: &mut impl Write, headers: &[String]) -> Result<(), AppError> {
    let mut builder = csv::WriterBuilder::new();
    // At byte zero an unquoted U+FEFF would be consumed as an encoding marker.
    if headers
        .first()
        .is_some_and(|name| name.starts_with('\u{feff}'))
        || matches!(headers, [name] if name.is_empty())
    {
        builder.quote_style(csv::QuoteStyle::Always);
    }
    write_checked_csv(writer, |writer| {
        let mut csv = builder.from_writer(writer);
        csv.write_record(headers)
            .context("failed to write CSV header")?;
        csv.flush().context("failed to flush CSV header")?;
        Ok(())
    })
}

fn write_columns(
    writer: &mut impl Write,
    columns: Vec<Column>,
    ordered: Option<(&mut ExternalSorter, &[usize])>,
    missing: Option<&mut MissingFields>,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut frame = DataFrame::new_infer_height(columns).context("failed to build export batch")?;
    if let Some((sorter, ranks)) = ordered {
        RecordSink::new(sorter, ranks, job).encode(|sink| {
            write_batch(
                sink,
                &mut frame,
                missing,
                job,
                "failed to encode sorted CSV batch",
            )
        })?;
    } else {
        write_checked_csv(writer, |writer| {
            write_batch(
                writer,
                &mut frame,
                missing,
                job,
                "failed to write CSV batch",
            )
        })?;
    }
    Ok(())
}

fn write_batch(
    writer: impl Write,
    frame: &mut DataFrame,
    missing: Option<&mut MissingFields>,
    job: &JobContext,
    error_context: &'static str,
) -> Result<(), AppError> {
    if let Some(missing) =
        missing.filter(|_| frame.columns().iter().any(|column| column.null_count() > 0))
    {
        let mut csv = csv::WriterBuilder::new().flexible(true).from_writer(writer);
        let mut record = CsvRecord::default();
        for row in 0..frame.height() {
            if row.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            record.clear();
            for column in frame.columns() {
                let value = column.get(row).context(error_context)?;
                record.push(anyvalue_text(&value).as_deref());
            }
            let row_missing = record.missing_fields();
            missing.shortened |= row_missing.shortened;
            missing.converted_to_empty |= row_missing.converted_to_empty;
            csv.write_record(record.finish()).context(error_context)?;
        }
        csv.flush().context(error_context)?;
        return Ok(());
    }
    let mut csv = CsvWriter::new(writer).include_header(false);
    if frame.width() == 1 {
        // A missing single field must encode an empty cell. A bare newline
        // would instead be skipped as a blank line by CSV readers.
        csv = csv.with_null_value("\"\"".into());
    }
    csv.finish(frame).context(error_context)?;
    Ok(())
}
