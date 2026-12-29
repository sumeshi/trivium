use super::{
    annotations,
    atomic::{validate_destination, write_atomically, PublishMode},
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
    ops::{
        analysis_data::{AnalysisSource, MatchScope},
        query::{scope_rows, QuerySpec, ResultRequest},
        row_set::SelectionMode,
    },
    project_io::{INTERNAL_SOURCE_RECORD, PROJECT_BATCH_ROWS},
    store::ProjectsStore,
    value_utils::{anyvalue_text, json_kind},
};
use anyhow::Context;
use polars::prelude::{Column, CsvWriter, DataFrame, IdxCa, IdxSize, NewChunkedArray, SerWriter};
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
    let selection = match scope {
        "selected" => Some(SelectionMode::include(&spec)),
        "filteredExcept" => Some(SelectionMode::Exclude),
        "filtered" => None,
        "all" => {
            spec.filters = Default::default();
            None
        }
        other => {
            return Err(AppError::InvalidInput(format!(
                "Unknown export scope: {other}."
            )))
        }
    };
    let destination = Path::new(&payload.destination);
    AnalysisSource::open_matching(
        store,
        payload.project_id,
        spec,
        MatchScope::Table { expected },
        None,
        job,
        |mut source, read| {
            if let Some(mode) = selection {
                source.rows.select(rows, mode, job)?;
            }
            write_source(
                &source,
                include_annotations.then_some(read.tx),
                payload.columns.as_deref(),
                destination,
                || {
                    let mode = validate_destination(destination, store, payload.allow_overwrite)?;
                    source.verify_revision()?;
                    Ok(mode)
                },
                job,
            )
        },
    )
}

fn write_source(
    source: &AnalysisSource,
    tx: Option<rusqlite::Transaction<'_>>,
    requested: Option<&[String]>,
    destination: &Path,
    validate: impl Fn() -> Result<PublishMode, AppError>,
    job: &JobContext,
) -> Result<ExportResult, AppError> {
    let include_annotations = tx.is_some();
    let (columns, data_headers): (Vec<_>, Vec<_>) = data_headers(&source.meta, requested)?
        .into_iter()
        .map(|(column, header)| (column.id.clone(), header.to_owned()))
        .unzip();
    if columns.is_empty() && !include_annotations {
        return Err(AppError::InvalidInput(
            "Select at least one output column.".into(),
        ));
    }
    let mut warnings = Vec::new();
    if !include_annotations {
        let annotations = crate::annotation_columns::annotation_sources(&source.meta);
        if annotations.known.iter().any(|id| columns.contains(id)) {
            warnings.push("Original Trivium annotation columns are still included. They may contain previous memos, flags, tags or bookmarks. Exclude those columns to omit them.".into());
        }
        if annotations.possible.iter().any(|id| columns.contains(id)) {
            warnings.push("Some included columns may contain older Trivium annotations. Review these columns before sharing.".into());
        }
    }
    if !columns.is_empty() && source.meta.is_json() {
        warnings.push("CSV does not preserve JSON types. Nulls, missing fields and empty strings all export as empty fields.".into());
    }
    if !source
        .meta
        .incomplete_json_parents(&columns.iter().map(String::as_str).collect())
        .is_empty()
    {
        warnings.push("Excluded fields may still appear inside exported JSON parent columns. Review those columns before sharing.".into());
    }
    let plan = if include_annotations {
        annotations::plan_annotation_columns(&source.meta, &columns, &mut warnings)
    } else {
        Vec::new()
    };
    let headers = plan
        .iter()
        .map(|column| column.header.clone())
        .chain(data_headers)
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
    let mut projection = if columns.is_empty() {
        vec![INTERNAL_SOURCE_RECORD.to_owned()]
    } else {
        columns.clone()
    };
    let typed_width = json_kind::typed_width(&source.meta)
        .filter(|_| !source.meta.is_json() && !columns.is_empty());
    if typed_width.is_some() {
        projection.push(crate::project_io::INTERNAL_JSON_TYPES.to_owned());
    }
    let fields = columns
        .iter()
        .map(|id| source.meta.require_column(id))
        .collect::<Result<Vec<_>, _>>()?;
    let reordered = source.rows.reordered();
    let preserve_missing = source.meta.source_format.as_deref() == Some("csv");
    let mut missing = MissingFields::default();
    let rows = write_atomically(destination, job, validate, |workspace, writer| {
        write_headers(writer, &headers)?;
        job.report_progress(1, Some(3), Some("Writing CSV".into()));
        // SQLite can scan annotations in either direction. Keep arbitrary orders on
        // the source-order scan to avoid one indexed lookup per output row.
        if columns.is_empty() && reordered.is_none_or(|ids| ids.is_sorted_by(|a, b| a > b)) {
            let mut written = 0;
            while written < source.rows.len() {
                job.check_cancelled()?;
                let end = (written + PROJECT_BATCH_ROWS).min(source.rows.len());
                let ids = source.rows.page(written..end);
                let (count, output) = annotations::read_columns(tx.as_ref(), &ids, &plan, job)?;
                write_columns(writer, output, None, None, job)?;
                written += count;
            }
            return Ok(written);
        }
        let mut reader = source.selected_reader(&projection)?;
        let mut pending = source.rows.iter().enumerate().peekable();
        let mut ranks = reordered
            .map(|ids| {
                RowRanks::new(
                    source.meta.total_records,
                    ids,
                    &workspace.join("ranks"),
                    job,
                )
            })
            .transpose()?;
        let mut sorter = reordered
            .map(|_| ExternalSorter::new(&workspace.join("records")))
            .transpose()?;
        let mut written = 0usize;
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch.map_err(AppError::from)?;
            let mut ids = Vec::new();
            let mut batch_ranks = Vec::new();
            for row in 0..batch.frame.height() {
                let id = batch.offset + row;
                let rank = if let Some(ranks) = &mut ranks {
                    ranks.get(id, job)?
                } else {
                    pending
                        .next_if(|(_, selected)| *selected == id)
                        .map(|(rank, _)| rank)
                };
                if let Some(rank) = rank {
                    ids.push(id);
                    batch_ranks.push(rank);
                }
            }
            let mut start = 0;
            while start < ids.len() {
                let (count, mut output) =
                    annotations::read_columns(tx.as_ref(), &ids[start..], &plan, job)?;
                let end = start + count;
                let rows = &ids[start..end];
                let (&first, &last) = rows
                    .first()
                    .zip(rows.last())
                    .context("empty export batch")?;
                // The scan collects unique IDs in source order even for sorted exports.
                let selected = if last - first + 1 == count {
                    batch.frame.slice((first - batch.offset) as i64, count)
                } else {
                    let indices = IdxCa::from_iter_values(
                        "".into(),
                        rows.iter().map(|id| (id - batch.offset) as IdxSize),
                    );
                    batch
                        .frame
                        .take(&indices)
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
