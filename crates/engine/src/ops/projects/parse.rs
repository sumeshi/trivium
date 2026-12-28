use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
};

use polars::prelude::{NamedFrom, Series};

use super::profile::KindAccumulator;
use crate::{
    error::AppError,
    import::{
        csv,
        diagnostics::IssueSink,
        jsonl,
        options::{ImportOptions, ImportReport},
    },
    jobs::JobContext,
    models::ColumnMeta,
    ops::derived_csv::{CsvOptions, Field, GeneratedColumns},
    project_io::{BatchDataWriter, ProjectLayout, INTERNAL_JSON_TYPES},
};

pub(super) struct ImportedSource {
    pub has_json_types: bool,
    pub columns: Vec<ColumnMeta>,
    pub total_records: usize,
    pub flagged_records: usize,
    pub column_max_chars: HashMap<String, usize>,
    pub datetime_formats: Option<BTreeMap<String, String>>,
    pub column_kinds: HashMap<String, String>,
    pub report: ImportReport,
}

pub(super) struct ParseOptions<'a> {
    pub project_id: uuid::Uuid,
    pub format: &'a str,
    pub delimiter: Option<&'a str>,
    pub restore_annotations: bool,
    pub options: &'a ImportOptions,
    pub diagnostics: Option<IssueSink>,
    pub columns: Option<GeneratedColumns<'a>>,
}

pub(super) fn import_batches(
    source: &Path,
    parquet_path: &Path,
    config: ParseOptions<'_>,
    job: &JobContext,
) -> Result<ImportedSource, AppError> {
    if config.format == "csv" {
        return import_csv(source, parquet_path, config, job);
    }
    let format = if config.format == "json" {
        jsonl::RecordFormat::Json
    } else {
        jsonl::RecordFormat::JsonLines
    };
    let generated = config.columns.is_some();
    let rows = match config.columns {
        Some(GeneratedColumns::Json(rows)) => Some(rows),
        Some(GeneratedColumns::Csv { .. }) => {
            return Err(AppError::InvalidInput(
                "An explicit CSV schema requires CSV input.".into(),
            ))
        }
        None => None,
    };
    let importer = jsonl::JsonImporter::open_with_columns(
        source,
        format,
        jsonl::BatchLimits::default(),
        config.options,
        job,
        config.diagnostics,
        rows,
    )?;
    let mut writer = BatchDataWriter::create(
        parquet_path,
        importer.columns(),
        config.project_id,
        ProjectLayout::Json,
    )
    .map_err(AppError::from)?;
    let mut kinds = KindAccumulator::for_import(importer.columns(), generated);
    let summary = importer.write_batches(job, |batch, columns| {
        kinds.observe(batch, columns, job)?;
        writer.write_batch(batch).map_err(AppError::from)
    })?;
    writer.finish().map_err(AppError::from)?;
    Ok(ImportedSource {
        has_json_types: true,
        datetime_formats: kinds.datetime_formats(),
        column_kinds: kinds.finish(&summary.columns),
        columns: summary.columns,
        total_records: summary.rows,
        flagged_records: 0,
        column_max_chars: summary.column_max_chars,
        report: summary.report,
    })
}

fn import_csv(
    source: &Path,
    parquet_path: &Path,
    config: ParseOptions<'_>,
    job: &JobContext,
) -> Result<ImportedSource, AppError> {
    let generated = config.columns.is_some();
    let (options, json_types) = match config.columns {
        None => (CsvOptions::default(), None),
        Some(GeneratedColumns::Csv {
            options,
            json_types,
        }) => (options, json_types),
        Some(GeneratedColumns::Json(_)) => {
            return Err(AppError::InvalidInput(
                "An explicit JSON schema requires JSON input.".into(),
            ))
        }
    };
    let mut importer = csv::CsvImporter::open_with_columns(
        source,
        csv::build_delimiter(config.delimiter)?,
        csv::BatchLimits::default(),
        config.options,
        job,
        config.diagnostics,
        csv::ColumnOptions {
            restore_annotations: config.restore_annotations,
            allow_short_rows: options.allow_short_rows,
        },
    )?;
    if generated {
        for (i, column) in importer.columns_mut().iter_mut().enumerate() {
            column.origin = options
                .fields
                .get(i)
                .copied()
                .unwrap_or(Field::Computed(None))
                .origin();
        }
    }
    let has_json_types = json_types.is_some();
    let mut writer = BatchDataWriter::create(
        parquet_path,
        importer.columns(),
        config.project_id,
        ProjectLayout::csv(has_json_types),
    )
    .map_err(AppError::from)?;
    let mut kinds = KindAccumulator::for_import(importer.columns(), generated);
    let mut flagged_records = 0;
    let mut offset = 0;
    while let Some(mut batch) = importer.next_batch(job)? {
        if let Some(types) = &json_types {
            let end = offset + batch.height();
            let rows = types
                .get(offset..end)
                .filter(|rows| {
                    rows.iter()
                        .all(|types| types.len() == importer.columns().len())
                })
                .ok_or_else(|| AppError::Message("Missing generated row types.".into()))?;
            batch
                .with_column(Series::new(INTERNAL_JSON_TYPES.into(), rows).into())
                .map_err(anyhow::Error::from)?;
            offset = end;
        }
        kinds.observe(&batch, importer.columns(), job)?;
        writer.write_batch(&batch).map_err(AppError::from)?;
        flagged_records += crate::storage::stage_annotations(
            parquet_path.parent().expect("staged parquet directory"),
            importer.annotations(),
            job,
        )?;
    }
    if json_types.is_some_and(|types| types.len() != offset) {
        return Err(AppError::Message("Unexpected generated row count.".into()));
    }
    writer.finish().map_err(AppError::from)?;
    let mut summary = importer.into_summary();
    for (field, column) in options.fields.iter().zip(&summary.columns) {
        if let Field::Computed(Some(history)) = field {
            history.record(&mut summary.report, column.id.clone());
        }
    }
    Ok(ImportedSource {
        has_json_types,
        datetime_formats: kinds.datetime_formats(),
        column_kinds: kinds.finish(&summary.columns),
        columns: summary.columns,
        total_records: summary.rows,
        flagged_records,
        column_max_chars: summary.column_max_chars,
        report: summary.report,
    })
}
