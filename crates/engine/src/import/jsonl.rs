use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use polars::prelude::*;

use crate::error::AppError;
use crate::import::diagnostics::IssueSink;
use crate::import::json_source::{for_each_record, value_to_cell, visit_fields, visit_leaves};
use crate::import::options::{ImportOptions, ImportReport, TextEncoding};
use crate::import::{column_id, empty_frame};
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, FlagEntry, ImportedData};
use crate::storage::COLUMN_WIDTH_SAMPLE_ROWS;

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
pub const MAX_JSON_COLUMNS: usize = 4_096;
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

/// Display label derived from an absolute JSON Pointer. The leading slash is
/// dropped, but escapes are kept so `/a.b` and `/a/b` stay distinguishable.
fn pointer_label(pointer: &str) -> String {
    pointer.strip_prefix('/').unwrap_or(pointer).to_string()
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
            self.remaining_path_bytes = self.remaining_path_bytes.checked_sub(pointer.len()).ok_or_else(|| {
                AppError::InvalidImportSource(format!("JSON record {record} exceeds the {MAX_JSON_PATH_BYTES}-byte limit for total flattened column paths. No columns were discarded."))
            })?;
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
    pub flags: HashMap<usize, FlagEntry>,
    pub column_max_chars: HashMap<String, usize>,
    pub report: ImportReport,
}

/// Two-pass JSON/JSONL importer.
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
    limits: BatchLimits,
    expected_size: u64,
    expected_rows: usize,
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
        source_columns: Option<&[ColumnMeta]>,
    ) -> Result<Self, AppError> {
        job.check_cancelled()?;
        let metadata = fs::metadata(path)
            .map_err(|e| AppError::Message(format!("Failed to read file metadata: {}", e)))?;
        let mut columns = source_columns.unwrap_or_default().to_vec();
        let mut paths = JsonColumnPaths {
            index: columns
                .iter()
                .enumerate()
                .map(|(index, column)| (column.source.clone(), index))
                .collect(),
            ..JsonColumnPaths::default()
        };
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
                if source_columns.is_none() {
                    paths.collect(&value, record_no, |pointer, order| {
                        columns.push(ColumnMeta {
                            id: column_id(order),
                            label: pointer_label(pointer),
                            source: pointer.to_owned(),
                            order,
                        });
                    })?;
                }
                if rows.is_multiple_of(PROGRESS_RECORD_INTERVAL) {
                    job.report_progress(rows as u64, None, Some("Scanning JSON".into()));
                }
                job.check_cancelled()?;
                Ok(())
            },
        )?;
        job.check_cancelled()?;

        let column_max_chars = columns
            .iter()
            .map(|column| (column.id.clone(), column.id.chars().count()))
            .collect();

        Ok(Self {
            path: path.to_path_buf(),
            format,
            columns,
            column_index: paths.index,
            limits: limits.normalized(),
            expected_size: metadata.len(),
            expected_rows: rows,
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
    /// and objects stay JSON text in one cell, and `__original` keeps the whole
    /// record. Cancellation is checked per record, so a request made from the
    /// previous batch's progress callback stops at the next boundary.
    pub fn write_batches<F>(
        self,
        job: &JobContext,
        mut write: F,
    ) -> Result<JsonImportSummary, AppError>
    where
        F: FnMut(&DataFrame) -> Result<(), AppError>,
    {
        let JsonImporter {
            path,
            format,
            columns,
            column_index,
            limits,
            expected_size,
            expected_rows,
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
            |record_no, value| {
                job.check_cancelled()?;
                let mut cells = Vec::new();
                let mut parents = ParentCells::new(DEFAULT_BATCH_BYTES);
                visit_fields(&value, |pointer, field| {
                    if let Some(index) = column_index.get(pointer) {
                        // Mixed schemas also materialize parent objects as cells.
                        let cell = if field.as_object().is_some_and(|map| !map.is_empty()) {
                            Some(parents.serialize(field, record_no)?)
                        } else {
                            value_to_cell(field)
                        };
                        cells.push((*index, cell));
                    }
                    Ok(())
                })?;
                let record = Record {
                    cells,
                    original: value.to_string(),
                    row_id: rows_read as i64,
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
                    write(&frame)?;
                    job.report_progress(rows_read as u64, None, Some("Reading JSON".into()));
                    job.check_cancelled()?;
                }
                batch.push(record)?;
                rows_read += 1;
                if batch.len() >= limits.max_rows || batch.allocated_bytes() >= limits.max_bytes {
                    let frame = batch.take_frame(&columns)?;
                    write(&frame)?;
                    job.report_progress(rows_read as u64, None, Some("Reading JSON".into()));
                    job.check_cancelled()?;
                }
                Ok(())
            },
        )?;

        if batch.len() > 0 {
            let frame = batch.take_frame(&columns)?;
            write(&frame)?;
            job.report_progress(rows_read as u64, None, Some("Reading JSON".into()));
        }

        if rows_read != expected_rows || second_report != report {
            return Err(AppError::Message(
                "The JSON record count changed between import passes.".into(),
            ));
        }

        Ok(JsonImportSummary {
            columns,
            rows: rows_read,
            flags: HashMap::new(),
            column_max_chars,
            report,
        })
    }
}

/// Reads a whole JSONL file into one frame.
///
/// Production import uses [`JsonImporter`] and writes each batch, so this
/// convenience path exists for direct callers and tests.
pub fn load(path: &Path) -> Result<ImportedData, AppError> {
    load_with_format(path, RecordFormat::JsonLines)
}

/// Shared frame-loading wrapper for `json::load` and `jsonl::load`.
pub(crate) fn load_with_format(
    path: &Path,
    format: RecordFormat,
) -> Result<ImportedData, AppError> {
    let job = JobContext::none();
    let importer = JsonImporter::open(path, format, BatchLimits::default(), &job)?;
    let mut frame: Option<DataFrame> = None;
    let summary = importer.write_batches(&job, |batch| {
        frame = Some(match frame.take() {
            None => batch.clone(),
            Some(mut accumulated) => {
                accumulated.vstack_mut(batch).map_err(|_| {
                    AppError::Message(
                        "The JSON record count changed while building the dataset.".into(),
                    )
                })?;
                accumulated
            }
        });
        Ok(())
    })?;

    let frame = match frame {
        Some(frame) => frame,
        None => empty_frame(&summary.columns)?,
    };

    Ok(ImportedData {
        frame,
        columns: summary.columns,
        flags: summary.flags,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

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
