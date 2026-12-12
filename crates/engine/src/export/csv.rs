use super::{
    annotations,
    atomic::{validate_destination, write_atomically},
    csv_fields::{CsvRecord, MissingFields},
    csv_record_limit::write_checked_csv,
    ranks::RowRanks,
    record_sink::RecordSink,
    sorted_runs::ExternalSorter,
};
use crate::{
    annotation_columns::leading_annotation_width,
    error::AppError,
    import::csv::{validate_width, MAX_CSV_COLUMNS},
    jobs::JobContext,
    ops::{
        analysis_data::AnalysisSource,
        query::{QuerySpec, ResultRequest},
    },
    project_io::{ProjectColumns, INTERNAL_ROW_ID},
    store::ProjectsStore,
    value_utils::anyvalue_text,
};
use anyhow::Context;
use polars::prelude::{CsvWriter, DataFrame, IdxCa, IdxSize, SerWriter};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, io::Write, path::PathBuf, sync::Arc};
use uuid::Uuid;

/// Export selection.
///
/// `scope = "filtered"` (default) exports the rows selected by the flattened
/// `QuerySpec`; `"all"` exports every row in the requested sort order;
/// `"selected"` requires every selected row to belong to the `QuerySpec` result
/// and keeps the result order. Input/output column restriction is `columns`; search scope
/// is `QuerySpec.searchColumns`.
///
/// `includeAnnotations = true` (default) adds the independent `trivium-*`
/// columns. `false` writes only data columns.
#[derive(Debug, Deserialize)]
pub struct ExportProjectPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub destination: String,
    #[serde(default, rename = "allowOverwrite")]
    pub allow_overwrite: bool,
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(flatten)]
    pub spec: crate::ops::query::QuerySpec,
    /// Output only these base columns (derived trivium columns are kept).
    #[serde(default)]
    pub columns: Option<Vec<String>>,
    /// Required when `scope = "selected"`. Duplicates are ignored and ids are
    /// emitted in the applied `QuerySpec` order.
    #[serde(default, rename = "rowIndices")]
    pub row_indices: Option<Vec<usize>>,
    /// Whether to add the derived annotation columns.
    #[serde(default, rename = "includeAnnotations")]
    pub include_annotations: Option<bool>,
}

/// Result of one export.
#[derive(Debug, Clone, Serialize)]
pub struct ExportResult {
    /// Number of data rows written (excluding the header).
    pub rows: usize,
    /// Header labels in output order.
    pub columns: Vec<String>,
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
    if payload.scope.is_none()
        && payload
            .row_indices
            .as_ref()
            .is_some_and(|ids| !ids.is_empty())
    {
        return Err(AppError::Message(
            "Specify an export scope when providing rowIndices. Use 'selected' to export those rows.".into(),
        ));
    }
    let scope = payload.scope.as_deref().unwrap_or("filtered");
    let all_spec;
    let spec = if scope == "all" {
        all_spec = QuerySpec {
            sort_key: payload.spec.sort_key.clone(),
            sort_direction: payload.spec.sort_direction.clone(),
            ..Default::default()
        };
        &all_spec
    } else {
        &payload.spec
    };
    job.report_progress(0, Some(3), Some("Resolving export rows".into()));
    let mut source = AnalysisSource::open(store, payload.project_id, spec, job)?;
    if scope == "filtered" {
        source
            .target
            .check_result(request.expected_result_token.as_deref())?;
    }
    source.target.ids = export_ids(
        scope,
        &payload,
        source.target.total_rows,
        &source.target.ids,
    )?;
    let destination = PathBuf::from(&payload.destination);
    let validate = || validate_destination(&destination, store, payload.allow_overwrite);
    let columns = match &payload.columns {
        Some(requested) => {
            let mut seen = HashSet::new();
            for name in requested {
                if !source.target.columns.contains(name) {
                    return Err(AppError::Message(format!(
                        "Unknown export column '{}'. Choose columns from the current project.",
                        name
                    )));
                }
                if !seen.insert(name) {
                    return Err(AppError::Message(format!(
                        "Duplicate export column '{name}'."
                    )));
                }
            }
            requested.clone()
        }
        None => source.target.columns.clone(),
    };
    let include_annotations = payload.include_annotations.unwrap_or(true);
    if columns.is_empty() && !include_annotations {
        return Err(AppError::Message(
            "Select at least one output column.".into(),
        ));
    }
    let project_columns = ProjectColumns::from_meta(&source.meta);
    let data_headers: Vec<String> = columns
        .iter()
        .map(|id| {
            project_columns
                .columns()
                .iter()
                .find(|column| &column.id == id)
                .map(|column| {
                    // The importer gives an unnamed CSV column a display
                    // label while keeping its empty source header.
                    if column.source.is_empty() {
                        String::new()
                    } else {
                        column.label.clone()
                    }
                })
                .unwrap_or_else(|| id.clone())
        })
        .collect();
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
    if !columns.is_empty()
        && matches!(
            source.meta.source_format.as_deref(),
            Some("json" | "jsonl" | "ndjson")
        )
    {
        warnings.push("CSV does not preserve JSON types. Nulls, missing fields and empty strings all export as empty fields.".into());
        if includes_json_parent(&project_columns, &columns) {
            warnings.push("Excluded fields may still appear inside exported JSON parent columns. Review those columns before sharing.".into());
        }
    }
    let plan = if include_annotations {
        annotations::plan_annotation_columns(&data_headers, &columns, &mut warnings)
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
        MAX_CSV_COLUMNS,
        format_args!("Exported CSV header"),
    )
    .map_err(|error| {
        AppError::Message(format!(
            "{error} Select fewer columns or keep existing leading Trivium annotation blocks intact."
        ))
    })?;
    let projection = if columns.is_empty() {
        vec![source
            .target
            .columns
            .first()
            .cloned()
            .unwrap_or_else(|| INTERNAL_ROW_ID.to_string())]
    } else {
        columns.clone()
    };
    let reader = source.selected_reader(&projection)?;
    let source_order = source.target.ids.windows(2).all(|ids| ids[0] < ids[1]);
    let preserve_missing = source.meta.source_format.as_deref() == Some("csv");
    let mut missing = MissingFields::default();
    let rows = write_atomically(&destination, job, validate, |workspace, writer| {
        write_headers(writer, &headers)?;
        job.report_progress(1, Some(3), Some("Writing CSV".into()));
        let mut reader = reader;
        let mut ordinal = 0usize;
        let mut ranks = (!source_order)
            .then(|| {
                RowRanks::new(
                    source.target.total_rows,
                    &source.target.ids,
                    &workspace.join("ranks"),
                    job,
                )
            })
            .transpose()?;
        let mut sorter = (!source_order)
            .then(|| ExternalSorter::new(&workspace.join("records")))
            .transpose()?;
        let mut written = 0usize;
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch.map_err(AppError::from)?;
            let mut local = Vec::new();
            let mut ids = Vec::new();
            let mut batch_ranks = Vec::new();
            for row in 0..batch.frame.height() {
                let id = batch.offset + row;
                let rank = if let Some(ranks) = &mut ranks {
                    ranks.get(id, job)?
                } else {
                    while ordinal < source.target.ids.len() && source.target.ids[ordinal] < id {
                        ordinal += 1;
                    }
                    if source.target.ids.get(ordinal) == Some(&id) {
                        let rank = ordinal;
                        ordinal += 1;
                        Some(rank)
                    } else {
                        None
                    }
                };
                if let Some(rank) = rank {
                    local.push(row as IdxSize);
                    ids.push(id);
                    batch_ranks.push(rank);
                }
            }
            if ids.is_empty() {
                continue;
            }
            let selected = batch
                .frame
                .take(&IdxCa::from_vec("".into(), local))
                .context("failed to select export batch")?;
            let mut output = if include_annotations {
                annotations::annotation_series(
                    annotations::build_annotations(&ids, &source.target.flags)
                        .context("failed to encode annotation tags")?,
                    &plan,
                )
            } else {
                Vec::new()
            };
            output.extend(columns.iter().map(|name| {
                selected
                    .column(name)
                    .expect("projected export column")
                    .clone()
            }));
            let mut frame =
                DataFrame::new_infer_height(output).context("failed to build export batch")?;
            let missing = preserve_missing.then_some(&mut missing);
            if let Some(sorter) = &mut sorter {
                let mut sink = RecordSink::new(sorter, &batch_ranks, job);
                let encoded = write_batch(
                    &mut sink,
                    &mut frame,
                    missing,
                    job,
                    "failed to encode sorted CSV batch",
                );
                // Polars wraps errors from its writer, including native
                // cancellation from the disk-backed sort sink.
                job.check_cancelled()?;
                encoded?;
                if !sink.complete() {
                    return Err(AppError::Message("Incomplete encoded CSV batch.".into()));
                }
            } else {
                write_batch(
                    &mut *writer,
                    &mut frame,
                    missing,
                    job,
                    "failed to write CSV batch",
                )?;
            }
            written += ids.len();
            job.check_cancelled()?;
        }
        if written != source.target.ids.len() {
            return Err(AppError::Message(
                "Export rows changed while reading source data.".into(),
            ));
        }
        if let Some(sorter) = sorter {
            job.report_progress(2, Some(3), Some("Ordering CSV".into()));
            let mut records = sorter.finish(job)?;
            let mut expected = 0u64;
            while let Some(rank) = records.write_next(writer, false, job)? {
                if rank != expected {
                    return Err(AppError::Message("Invalid export row order.".into()));
                }
                expected += 1;
            }
            if expected as usize != written {
                return Err(AppError::Message("Missing sorted export rows.".into()));
            }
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
        warnings,
    })
}

fn includes_json_parent(project: &ProjectColumns, columns: &[String]) -> bool {
    if project.columns().len() == columns.len() {
        return false;
    }
    let selected: HashSet<_> = columns.iter().collect();
    let paths: HashSet<_> = project
        .columns()
        .iter()
        .filter(|column| selected.contains(&column.id))
        .map(|column| column.source.as_str())
        .collect();
    project.columns().iter().any(|column| {
        !selected.contains(&column.id)
            && column
                .source
                .match_indices('/')
                .any(|(index, _)| paths.contains(&column.source[..index]))
    })
}

fn export_ids(
    scope: &str,
    payload: &ExportProjectPayload,
    total: usize,
    ids: &Arc<Vec<usize>>,
) -> Result<Arc<Vec<usize>>, AppError> {
    match scope {
        "all" | "filtered" => Ok(ids.clone()),
        "selected" => {
            let requested = payload
                .row_indices
                .as_ref()
                .ok_or_else(|| AppError::Message("Selected export requires row indices.".into()))?;
            if requested.is_empty() {
                return Err(AppError::Message(
                    "Select at least one row to export.".into(),
                ));
            }
            if let Some(invalid) = requested.iter().find(|id| **id >= total) {
                return Err(AppError::Message(format!(
                    "Selected row id {invalid} is out of range."
                )));
            }
            let mut remaining: HashSet<usize> = requested.iter().copied().collect();
            let result = ids
                .iter()
                .copied()
                .filter(|id| remaining.remove(id))
                .collect::<Vec<_>>();
            if !remaining.is_empty() {
                return Err(AppError::Message(
                    "Selected rows are no longer in the current result. Select again.".into(),
                ));
            }
            Ok(Arc::new(result))
        }
        other => Err(AppError::Message(format!("Unknown export scope: {other}."))),
    }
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

fn write_batch(
    writer: impl Write,
    frame: &mut DataFrame,
    missing: Option<&mut MissingFields>,
    job: &JobContext,
    error_context: &'static str,
) -> Result<(), AppError> {
    write_checked_csv(writer, |writer| {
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
    })
}
