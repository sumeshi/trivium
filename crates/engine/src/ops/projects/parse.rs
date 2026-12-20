use std::{collections::HashMap, path::Path};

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
    project_io::{BatchDataWriter, INTERNAL_JSON_TYPES},
};

pub(super) struct ImportedSource {
    pub storage_version: u32,
    pub columns: Vec<ColumnMeta>,
    pub total_records: usize,
    pub flagged_records: usize,
    pub column_max_chars: HashMap<String, usize>,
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
    pub columns: super::ImportColumns<'a>,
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
    let json_columns = match config.columns {
        super::ImportColumns::Discover { .. } => None,
        super::ImportColumns::Json(columns) => Some(columns),
    };
    let importer = jsonl::JsonImporter::open_with_columns(
        source,
        format,
        jsonl::BatchLimits::default(),
        config.options,
        job,
        config.diagnostics,
        json_columns,
    )?;
    let columns = importer.columns().to_vec();
    let mut writer = BatchDataWriter::create(parquet_path, &columns, config.project_id, true)
        .map_err(AppError::from)?;
    let ids = columns
        .iter()
        .map(|column| column.id.clone())
        .collect::<Vec<_>>();
    let mut kinds = KindAccumulator::default();
    let summary = importer.write_batches(job, |batch| {
        kinds.observe(batch, &ids, job)?;
        writer.write_batch(batch).map_err(AppError::from)
    })?;
    let storage_version = writer.finish().map_err(AppError::from)?;
    Ok(ImportedSource {
        storage_version,
        columns: summary.columns,
        total_records: summary.rows,
        flagged_records: 0,
        column_max_chars: summary.column_max_chars,
        column_kinds: kinds.finish(&ids),
        report: summary.report,
    })
}

fn import_csv(
    source: &Path,
    parquet_path: &Path,
    config: ParseOptions<'_>,
    job: &JobContext,
) -> Result<ImportedSource, AppError> {
    let super::ImportColumns::Discover {
        max_columns,
        allow_short_rows,
        json_types,
    } = config.columns
    else {
        return Err(AppError::Message(
            "An explicit JSON schema requires JSON input.".into(),
        ));
    };
    let mut importer = csv::CsvImporter::open_with_column_limit(
        source,
        csv::build_delimiter(config.delimiter)?,
        csv::BatchLimits::default(),
        config.options,
        job,
        config.diagnostics,
        csv::ColumnOptions {
            max_columns,
            restore_annotations: config.restore_annotations,
            allow_short_rows,
        },
    )?;
    let columns = importer.columns().to_vec();
    let mut writer = BatchDataWriter::create(
        parquet_path,
        &columns,
        config.project_id,
        json_types.is_some(),
    )
    .map_err(AppError::from)?;
    let ids = columns
        .iter()
        .map(|column| column.id.clone())
        .collect::<Vec<_>>();
    let mut kinds = KindAccumulator::default();
    let mut flagged_records = 0;
    let mut offset = 0;
    while let Some(mut batch) = importer.next_batch(job)? {
        if let Some(types) = &json_types {
            let end = offset + batch.height();
            let rows = types
                .get(offset..end)
                .filter(|rows| rows.iter().all(|types| types.len() == columns.len()))
                .ok_or_else(|| AppError::Message("Missing generated row types.".into()))?;
            batch
                .with_column(Series::new(INTERNAL_JSON_TYPES.into(), rows).into())
                .map_err(anyhow::Error::from)?;
            offset = end;
        }
        kinds.observe(&batch, &ids, job)?;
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
    let storage_version = writer.finish().map_err(AppError::from)?;
    let summary = importer.into_summary();
    Ok(ImportedSource {
        storage_version,
        columns: summary.columns,
        total_records: summary.rows,
        flagged_records,
        column_max_chars: summary.column_max_chars,
        column_kinds: kinds.finish(&ids),
        report: summary.report,
    })
}
