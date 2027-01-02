use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use polars::prelude::*;

use crate::error::AppError;
use crate::import::diagnostics::IssueSink;
use crate::import::json_source::{for_each_record, value_to_cell, visit_fields, visit_leaves};
use crate::import::options::{ImportOptions, ImportReport, TextEncoding};
use crate::jobs::JobContext;
use crate::models::ColumnMeta;
use crate::storage::COLUMN_WIDTH_SAMPLE_ROWS;
use crate::value_utils::json_kind;

pub use crate::import::json_source::RecordFormat;
mod batch;
mod parent_cells;
use batch::{Batch, Record};
use parent_cells::ParentCells;

/// Maximum number of records in one import batch.
pub const DEFAULT_BATCH_ROWS: usize = 50_000;
/// Retained batch buffer budget, including missing-cell slots, vector capacity
/// and string capacity. Parsing, schema and the emitted Polars frame use extra
/// memory. A single oversized record still forms a batch of its own.
pub const DEFAULT_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// Bound dense schema overhead before any row-by-column buffers are allocated.
pub const MAX_JSON_COLUMNS: usize = crate::import::MAX_DATA_COLUMNS;
/// Total UTF-8 bytes of distinct escaped column paths, including shared prefixes.
const MAX_JSON_PATH_BYTES: usize = 8 * 1024 * 1024;
/// How many scanned records pass between progress reports during pass 1.
const PROGRESS_RECORD_INTERVAL: usize = 1_024;

/// Batch sizing for one JSON/JSONL import.
#[derive(Debug, Clone, Copy)]
pub struct BatchLimits {
    pub max_rows: usize,
    pub max_bytes: usize,
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            max_rows: DEFAULT_BATCH_ROWS,
            max_bytes: DEFAULT_BATCH_BYTES,
        }
    }
}

impl BatchLimits {
    fn normalized(self) -> Self {
        Self {
            max_rows: self.max_rows.max(1),
            max_bytes: self.max_bytes.max(1),
        }
    }
}

/// Tracks distinct escaped JSON Pointer paths in first-seen order for both
/// schema discovery and bounded import previews.
pub(crate) struct JsonColumnPaths {
    index: HashMap<String, usize>,
    remaining_path_bytes: usize,
}

impl Default for JsonColumnPaths {
    fn default() -> Self {
        Self {
            index: HashMap::new(),
            remaining_path_bytes: MAX_JSON_PATH_BYTES,
        }
    }
}

impl JsonColumnPaths {
    fn from_columns(columns: &[ColumnMeta]) -> Result<Self, AppError> {
        crate::import::check_generated_columns(columns.len())?;
        let remaining_path_bytes = columns
            .iter()
            .try_fold(MAX_JSON_PATH_BYTES, |bytes, column| {
                bytes.checked_sub(column.source.len())
            })
            .ok_or_else(|| Self::path_budget_error(1))?;
        Ok(Self {
            index: columns
                .iter()
                .enumerate()
                .map(|(index, column)| (column.source.clone(), index))
                .collect(),
            remaining_path_bytes,
        })
    }

    fn path_budget_error(record: usize) -> AppError {
        AppError::InvalidImportSource(format!(
            "JSON record {record} exceeds the {MAX_JSON_PATH_BYTES}-byte limit for total flattened column paths. No columns were discarded."
        ))
    }

    pub(crate) fn collect(
        &mut self,
        value: &serde_json::Value,
        record: usize,
        mut new_column: impl FnMut(&str, usize),
    ) -> Result<(), AppError> {
        visit_leaves(value, |pointer, _| {
            if self.index.contains_key(pointer) {
                return Ok(());
            }
            let order = self.index.len();
            if order == MAX_JSON_COLUMNS {
                return Err(AppError::InvalidImportSource(format!(
                    "JSON record {record} exceeds the limit of {MAX_JSON_COLUMNS} flattened columns. No columns were discarded."
                )));
            }
            self.remaining_path_bytes = self
                .remaining_path_bytes
                .checked_sub(pointer.len())
                .ok_or_else(|| Self::path_budget_error(record))?;
            self.index.insert(pointer.to_owned(), order);
            new_column(pointer, order);
            Ok(())
        })
    }
}

/// Summary of a completed streaming JSON import.
pub struct JsonImportSummary {
    pub columns: Vec<ColumnMeta>,
    pub rows: usize,
    pub column_max_chars: HashMap<String, usize>,
    pub report: ImportReport,
}

/// Generated JSONL retains the original schema even if some fields are
/// absent from every selected record.
pub(crate) struct GeneratedRows {
    pub columns: Vec<ColumnMeta>,
    pub rows: usize,
}

/// Two-pass JSON/JSONL importer. Generated JSONL already has a fixed schema and count.
///
/// Pass 1 scans the file to collect the JSON Pointer column union in first
/// appearance order and counts records. Pass 2 re-reads the same file and fills
/// bounded batches against that fixed schema. Neither pass keeps the parsed
/// records. `create_project_with_job` hashes and stages the source before this
/// importer runs; the size check before pass 2 rejects a changed snapshot.
pub struct JsonImporter {
    path: PathBuf,
    format: RecordFormat,
    columns: Vec<ColumnMeta>,
    column_index: HashMap<String, usize>,
    excluded_columns: usize,
    limits: BatchLimits,
    expected_size: u64,
    column_max_chars: HashMap<String, usize>,
    sample_rows: usize,
    recover: bool,
    encoding: TextEncoding,
    report: ImportReport,
}

impl JsonImporter {
    /// Runs pass 1 and fixes the column set.
    pub fn open(
        path: &Path,
        format: RecordFormat,
        limits: BatchLimits,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        Self::open_with_options(path, format, limits, &ImportOptions::default(), job)
    }

    pub fn open_with_options(
        path: &Path,
        format: RecordFormat,
        limits: BatchLimits,
        options: &ImportOptions,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        Self::open_with_diagnostics(path, format, limits, options, job, None)
    }

    pub fn open_with_diagnostics(
        path: &Path,
        format: RecordFormat,
        limits: BatchLimits,
        options: &ImportOptions,
        job: &JobContext,
        diagnostics: Option<IssueSink>,
    ) -> Result<Self, AppError> {
        Self::open_with_columns(path, format, limits, options, job, diagnostics, None)
    }

    /// Internally generated subsets can retain source columns absent from all
    /// selected records. The ordinary import still discovers and limits its schema.
    pub(crate) fn open_with_columns(
        path: &Path,
        format: RecordFormat,
        limits: BatchLimits,
        options: &ImportOptions,
        job: &JobContext,
        diagnostics: Option<IssueSink>,
        generated: Option<GeneratedRows>,
    ) -> Result<Self, AppError> {
        job.check_cancelled()?;
        let metadata = fs::metadata(path)
            .map_err(|e| AppError::Message(format!("Failed to read file metadata: {}", e)))?;
        let (mut columns, mut paths, report) =
            if let Some(GeneratedRows { columns, rows }) = generated {
                let paths = JsonColumnPaths::from_columns(&columns)?;
                let report = ImportReport {
                    source_records: rows,
                    imported_records: rows,
                    ..Default::default()
                };
                (columns, paths, report)
            } else {
                let mut pointers = Vec::new();
                let mut paths = JsonColumnPaths::default();
                let mut rows = 0usize;
                let report = for_each_record(
                    path,
                    format,
                    options.recover,
                    options.encoding,
                    job,
                    diagnostics.as_ref(),
                    |record_no, value| {
                        rows += 1;
                        paths.collect(&value, record_no, |pointer, _| {
                            pointers.push(pointer.to_owned())
                        })?;
                        if rows.is_multiple_of(PROGRESS_RECORD_INTERVAL) {
                            job.report_progress(rows as u64, None, Some("Scanning JSON".into()));
                        }
                        job.check_cancelled()
                    },
                )?;
                (super::columns::identify(&pointers, true), paths, report)
            };
        job.check_cancelled()?;
        let excluded_columns = options.excluded_columns.len();
        if options.has_column_selection() {
            options.select_columns(&mut columns, None)?;
        }
        if excluded_columns > 0 {
            paths.index = columns
                .iter()
                .map(|c| (c.source.clone(), c.order))
                .collect();
        }
        let column_max_chars = columns
            .iter()
            .map(|column| (column.id.clone(), column.id.chars().count()))
            .collect();

        Ok(Self {
            path: path.to_path_buf(),
            format,
            columns,
            column_index: paths.index,
            excluded_columns,
            limits: limits.normalized(),
            expected_size: metadata.len(),
            column_max_chars,
            sample_rows: COLUMN_WIDTH_SAMPLE_ROWS,
            recover: options.recover,
            encoding: options.encoding,
            report,
        })
    }

    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    /// Runs pass 2 and hands each bounded frame to `write`.
    ///
    /// Values follow the existing JSONL rules: numbers keep their source text,
    /// booleans become `true`/`false`, null and an absent key stay null, arrays
    /// and objects stay JSON text in one cell, and `__original` keeps the
    /// retained fields. Cancellation is checked per record, so a request made from the
    /// previous batch's progress callback stops at the next boundary.
    pub fn write_batches<F>(
        self,
        job: &JobContext,
        mut write: F,
    ) -> Result<JsonImportSummary, AppError>
    where
        F: FnMut(&DataFrame, &[ColumnMeta]) -> Result<(), AppError>,
    {
        let JsonImporter {
            path,
            format,
            columns,
            column_index,
            excluded_columns,
            limits,
            expected_size,
            mut column_max_chars,
            sample_rows,
            recover,
            encoding,
            report,
        } = self;

        job.check_cancelled()?;
        let current_size = fs::metadata(&path)
            .map_err(|e| AppError::Message(format!("Failed to read file metadata: {}", e)))?
            .len();
        if current_size != expected_size {
            return Err(AppError::Message(
                "Input file changed between import passes. Try again.".into(),
            ));
        }

        let mut batch = Batch::new(columns.len());
        let mut rows_read = 0usize;

        let second_report = for_each_record(
            &path,
            format,
            recover,
            encoding,
            job,
            None,
            |record_no, mut value| {
                job.check_cancelled()?;
                if excluded_columns > 0 {
                    retain_columns(&mut value, &column_index);
                }
                let mut cells = Vec::new();
                let mut types = vec![json_kind::MISSING; columns.len()];
                let mut parents = ParentCells::new(DEFAULT_BATCH_BYTES);
                visit_fields(&value, |pointer, field| {
                    if let Some(index) = column_index.get(pointer) {
                        // Mixed schemas also materialize parent objects as cells.
                        let cell = if field.as_object().is_some_and(|map| !map.is_empty()) {
                            Some(parents.serialize(field, record_no)?)
                        } else {
                            value_to_cell(field)
                        };
                        types[*index] = json_kind::of(field);
                        cells.push((*index, cell));
                    }
                    Ok(())
                })?;
                let record = Record {
                    cells,
                    types,
                    original: value.to_string(),
                    // Physical JSONL line or 1-based JSON array element.
                    source_record: record_no as i64,
                };

                // The initial table layout only needs a leading sample, matching
                // the CSV importer.
                if rows_read < sample_rows {
                    for (position, text) in &record.cells {
                        if let (Some(current), Some(text)) = (
                            column_max_chars.get_mut(&columns[*position].id),
                            text.as_ref(),
                        ) {
                            *current = (*current).max(text.chars().count());
                        }
                    }
                }

                if batch.len() > 0 && batch.would_exceed(&record, limits.max_bytes) {
                    let frame = batch.take_frame(&columns)?;
                    write(&frame, &columns)?;
                    job.report_progress(rows_read as u64, None, Some("Reading JSON".into()));
                    job.check_cancelled()?;
                }
                batch.push(record)?;
                rows_read += 1;
                if batch.len() >= limits.max_rows || batch.allocated_bytes() >= limits.max_bytes {
                    let frame = batch.take_frame(&columns)?;
                    write(&frame, &columns)?;
                    job.report_progress(rows_read as u64, None, Some("Reading JSON".into()));
                    job.check_cancelled()?;
                }
                Ok(())
            },
        )?;

        if batch.len() > 0 {
            let frame = batch.take_frame(&columns)?;
            write(&frame, &columns)?;
            job.report_progress(rows_read as u64, None, Some("Reading JSON".into()));
        }

        if rows_read != report.imported_records || second_report != report {
            return Err(AppError::Message(
                "The JSON record count changed between import passes.".into(),
            ));
        }

        Ok(JsonImportSummary {
            columns,
            rows: rows_read,
            column_max_chars,
            report: report.with_options(recover, excluded_columns),
        })
    }
}

pub(crate) fn retain_columns(value: &mut serde_json::Value, columns: &HashMap<String, usize>) {
    super::retain_fields(value, &mut String::new(), &|path, field| {
        matches!(field, super::JsonField::Branch) || columns.contains_key(path)
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn generated_jsonl_checks_contents_and_row_count_while_writing_batches() {
        let source = tempfile::NamedTempFile::new().unwrap();
        let job = JobContext::none();
        for (record, expected) in [("invalid", "JSONL line 1"), ("{}", "record count")] {
            fs::write(source.path(), record).unwrap();
            let importer = JsonImporter::open_with_columns(
                source.path(),
                RecordFormat::JsonLines,
                BatchLimits::default(),
                &ImportOptions::default(),
                &job,
                None,
                Some(GeneratedRows {
                    columns: crate::import::columns::identify(&["/id".into()], true),
                    rows: 2,
                }),
            )
            .unwrap();
            let error = importer.write_batches(&job, |_, _| Ok(())).err().unwrap();
            assert!(error.to_string().contains(expected), "{error}");
        }
    }

    #[test]
    fn generated_json_columns_obey_the_width_and_path_budgets() {
        let sources: Vec<_> = (0..=MAX_JSON_COLUMNS)
            .map(|index| format!("/key{index}"))
            .collect();
        let mut columns = crate::import::columns::identify(&sources, true);
        assert!(JsonColumnPaths::from_columns(&columns).is_err());
        columns.pop();
        assert_eq!(
            JsonColumnPaths::from_columns(&columns).unwrap().index.len(),
            MAX_JSON_COLUMNS
        );
        columns[0].source = "x".repeat(MAX_JSON_PATH_BYTES);
        assert!(JsonColumnPaths::from_columns(&columns).is_err());
    }

    #[test]
    fn path_budget_counts_distinct_escaped_paths_across_records() {
        let mut columns = Vec::new();
        let mut paths = JsonColumnPaths {
            remaining_path_bytes: "/p~1/猫".len() + "/p~1/~0".len(),
            ..JsonColumnPaths::default()
        };
        for (i, value) in [json!({"p/":{"猫":1}}), json!({"p/":{"猫":2,"~":false}})]
            .into_iter()
            .enumerate()
        {
            paths
                .collect(&value, i + 1, |pointer, _| columns.push(pointer.to_owned()))
                .unwrap();
        }
        assert_eq!(paths.remaining_path_bytes, 0);
        let error = paths
            .collect(&json!({"p/":{"x":null}}), 3, |pointer, _| {
                columns.push(pointer.to_owned());
            })
            .unwrap_err();
        assert!(error.to_string().contains("JSON record 3"));
        assert!(error.to_string().contains("total flattened column paths"));
        assert_eq!(columns, ["/p~1/猫", "/p~1/~0"]);
        assert_eq!(paths.index.len(), 2);
    }
}
