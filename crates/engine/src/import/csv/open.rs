use super::{
    reader, AppError, BatchLimits, CsvImporter, FlagColumns, ImportOptions, IssueSink, JobContext,
    MAX_CSV_COLUMNS,
};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use crate::storage::COLUMN_WIDTH_SAMPLE_ROWS;

#[derive(Clone, Copy)]
pub(crate) struct ColumnOptions {
    pub max_columns: usize,
    pub restore_annotations: bool,
    /// Generated CSV can encode trailing nulls as absent fields.
    pub allow_short_rows: bool,
}

pub(super) struct AnnotationInput {
    path: PathBuf,
    delimiter: Option<u8>,
    options: ImportOptions,
    columns: ColumnOptions,
}

impl CsvImporter {
    pub fn open(path: &Path, delimiter: Option<u8>, limits: BatchLimits) -> Result<Self, AppError> {
        Self::open_with_options(
            path,
            delimiter,
            limits,
            &ImportOptions::default(),
            &JobContext::none(),
        )
    }

    pub fn open_with_options(
        path: &Path,
        delimiter: Option<u8>,
        limits: BatchLimits,
        options: &ImportOptions,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        Self::open_with_diagnostics(path, delimiter, limits, options, job, None)
    }

    pub fn open_with_diagnostics(
        path: &Path,
        delimiter: Option<u8>,
        limits: BatchLimits,
        options: &ImportOptions,
        job: &JobContext,
        diagnostics: Option<IssueSink>,
    ) -> Result<Self, AppError> {
        Self::open_with_column_limit(
            path,
            delimiter,
            limits,
            options,
            job,
            diagnostics,
            ColumnOptions {
                max_columns: MAX_CSV_COLUMNS,
                restore_annotations: false,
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
        let prepared = reader::prepare(
            path,
            delimiter,
            limits,
            options,
            job,
            diagnostics.as_ref(),
            columns,
        )?;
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
            flag_columns: Ok(prepared.flag_columns),
            recover: options.recover,
            strict_min_fields: prepared.strict_min_fields,
            annotation_input: (options.recover || prepared.has_leading_annotations).then(|| {
                AnnotationInput {
                    path: path.to_owned(),
                    delimiter,
                    options: options.clone(),
                    columns,
                }
            }),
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

    pub fn with_annotations(mut self, restore_annotations: bool) -> Self {
        // Before reading, a new annotation mode can change the recovered
        // schema or allow the trailing missing fields in annotated exports.
        if let Some(input) = self.annotation_input.as_ref() {
            if input.columns.restore_annotations == restore_annotations {
                if !restore_annotations {
                    self.flag_columns = Ok(FlagColumns::default());
                }
                return self;
            }
            return match Self::open_with_column_limit(
                &input.path,
                input.delimiter,
                self.limits,
                &input.options,
                &JobContext::none(),
                self.diagnostics.clone(),
                ColumnOptions {
                    restore_annotations,
                    ..input.columns
                },
            ) {
                Ok(importer) => importer,
                Err(error) => {
                    self.flag_columns = Err(error.to_string());
                    self
                }
            };
        }
        self.flag_columns = if restore_annotations {
            FlagColumns::from_headers(self.columns.iter().map(|column| column.source.as_str()))
        } else {
            Ok(FlagColumns::default())
        };
        self
    }
}
