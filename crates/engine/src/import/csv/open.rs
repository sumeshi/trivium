use super::{reader, AppError, BatchLimits, CsvImporter, IssueSink, JobContext, MAX_CSV_COLUMNS};
use std::{collections::HashMap, path::Path};

use crate::import::options::ImportOptions;
use crate::storage::COLUMN_WIDTH_SAMPLE_ROWS;

#[derive(Clone, Copy)]
pub(crate) struct ColumnOptions {
    pub max_columns: usize,
    pub restore_annotations: bool,
    /// Generated CSV can encode trailing nulls as absent fields.
    pub allow_short_rows: bool,
}

impl CsvImporter {
    /// Open a prepared UTF-8 CSV source with default import options.
    pub fn open(path: &Path, delimiter: Option<u8>, limits: BatchLimits) -> Result<Self, AppError> {
        Self::open_with_options(
            path,
            delimiter,
            limits,
            &ImportOptions::default(),
            false,
            &JobContext::none(),
        )
    }

    /// Open a prepared UTF-8 CSV source. Annotation restoration is selected
    /// here because it affects schema discovery and how rows are validated.
    pub fn open_with_options(
        path: &Path,
        delimiter: Option<u8>,
        limits: BatchLimits,
        options: &ImportOptions,
        restore_annotations: bool,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        Self::open_with_column_limit(
            path,
            delimiter,
            limits,
            options,
            job,
            None,
            ColumnOptions {
                max_columns: MAX_CSV_COLUMNS,
                restore_annotations,
                allow_short_rows: false,
            },
        )
    }

    pub(crate) fn open_with_column_limit(
        path: &Path,
        delimiter: Option<u8>,
        limits: BatchLimits,
        options: &ImportOptions,
        job: &JobContext,
        diagnostics: Option<IssueSink>,
        columns: ColumnOptions,
    ) -> Result<Self, AppError> {
        let limits = limits.normalized();
        let mut prepared = reader::prepare(
            path,
            delimiter,
            limits,
            options,
            job,
            diagnostics.as_ref(),
            columns,
        )?;
        let source_width = prepared.columns.len();
        let source_indices =
            options.select_columns(&mut prepared.columns, prepared.header_width)?;
        let column_max_chars = prepared
            .columns
            .iter()
            .map(|column| (column.id.clone(), column.id.chars().count()))
            .collect();
        Ok(Self {
            reader: prepared.reader,
            positions: prepared.positions,
            pending: None,
            columns: prepared.columns,
            source_indices,
            source_width,
            restore_annotations: prepared.restore_annotations,
            recover: options.recover,
            strict_min_fields: prepared.strict_min_fields,
            header_line: prepared.header_line,
            limits,
            rows_read: 0,
            flags: HashMap::new(),
            column_max_chars,
            sample_rows: COLUMN_WIDTH_SAMPLE_ROWS,
            finished: false,
            report: prepared.report,
            diagnostics,
        })
    }
}
