use std::collections::{HashMap, HashSet};
use std::io::Read;

use polars::prelude::*;

use crate::error::AppError;
use crate::import::diagnostics::{self, IssueSink};
use crate::import::options::{ImportIssueAction, ImportReport};
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, FlagEntry};
use crate::project_io::{INTERNAL_ORIGINAL, INTERNAL_ROW_ID, INTERNAL_SOURCE_RECORD};

mod annotations;
mod batch_budget;
mod open;
mod reader;
pub(crate) use annotations::{check_annotation_headers, flag_entry};
pub(crate) use open::ColumnOptions;
pub(crate) use reader::{
    complete_prefix, strict_min_fields, unreadable_tail, validate_recovery_record, validate_width,
    PhysicalPositions, QuoteCheckedReader,
};

/// Maximum number of records in one import batch. The byte limit can stop a
/// batch earlier; the row limit keeps narrow tables from growing the batch
/// bookkeeping without bound.
pub const DEFAULT_BATCH_ROWS: usize = 50_000;
/// Retained batch buffers, including cell slots, vector capacity and text.
/// Parsing, the incoming record and Polars conversion use extra memory. One
/// oversized record still forms its own batch because it cannot be split.
pub const DEFAULT_BATCH_BYTES: usize = 8 * 1024 * 1024;
/// Source columns, excluding up to 16 recognized leading Trivium annotation blocks.
pub const MAX_CSV_COLUMNS: usize = crate::import::MAX_DATA_COLUMNS;
/// Read buffer for the CSV reader.
pub const DEFAULT_READ_BUFFER_BYTES: usize = 64 * 1024;
pub(crate) const NO_READABLE_COLUMNS: &str = "The CSV data has no readable columns.";

pub(crate) fn duplicate_headers<'a>(headers: impl Iterator<Item = &'a str>) -> HashSet<&'a str> {
    let mut seen = HashSet::new();
    headers.filter(|name| !seen.insert(*name)).collect()
}

/// Batch and buffer sizing for one CSV import.
#[derive(Debug, Clone, Copy)]
pub struct BatchLimits {
    pub max_rows: usize,
    pub max_bytes: usize,
    pub read_buffer: usize,
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            max_rows: DEFAULT_BATCH_ROWS,
            max_bytes: DEFAULT_BATCH_BYTES,
            read_buffer: DEFAULT_READ_BUFFER_BYTES,
        }
    }
}

impl BatchLimits {
    fn normalized(self) -> Self {
        Self {
            max_rows: self.max_rows.max(1),
            max_bytes: self.max_bytes.max(1),
            read_buffer: self.read_buffer.max(1),
        }
    }
}

/// Maps a delimiter option string to a single-byte CSV separator.
/// An omitted or empty option uses a comma.
pub fn build_delimiter(delimiter: Option<&str>) -> Result<Option<u8>, AppError> {
    let Some(text) = delimiter else {
        return Ok(Some(b','));
    };
    if text.is_empty() {
        return Ok(Some(b','));
    }
    let bytes = text.as_bytes();
    if bytes.len() == 1 && valid_delimiter(bytes[0]) {
        Ok(Some(bytes[0]))
    } else {
        Err(invalid_delimiter())
    }
}

fn valid_delimiter(byte: u8) -> bool {
    byte.is_ascii() && !matches!(byte, b'\r' | b'\n' | b'"')
}

fn invalid_delimiter() -> AppError {
    AppError::InvalidImportSource(
        "Invalid delimiter. Use one ASCII character other than CR, LF, or a double quote.".into(),
    )
}

/// Summary of a completed streaming import.
pub struct CsvImportSummary {
    pub columns: Vec<ColumnMeta>,
    pub rows: usize,
    pub column_max_chars: HashMap<String, usize>,
    pub report: ImportReport,
}

/// Pull-based CSV importer.
///
/// The parser owns only the CSV reader; it never holds the source file, a
/// decoded copy of it, and the completed frame at the same time. Each
/// [`next_batch`](Self::next_batch) call returns one bounded frame, so the
/// caller can write the batch and drop it before reading the next one.
pub struct CsvImporter {
    reader: csv::Reader<Box<dyn Read>>,
    positions: reader::PhysicalPositions,
    pending: Option<csv::StringRecord>,
    columns: Vec<ColumnMeta>,
    source_indices: Vec<usize>,
    source_width: usize,
    restore_annotations: bool,
    recover: bool,
    strict_min_fields: usize,
    header_line: Option<usize>,
    report: ImportReport,
    diagnostics: Option<IssueSink>,
    limits: BatchLimits,
    rows_read: usize,
    flags: Vec<(usize, FlagEntry)>,
    column_max_chars: HashMap<String, usize>,
    sample_rows: usize,
    finished: bool,
}

impl CsvImporter {
    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    pub(crate) fn columns_mut(&mut self) -> &mut [ColumnMeta] {
        &mut self.columns
    }

    /// Restored annotations for the most recently returned batch.
    pub fn annotations(&self) -> &[(usize, FlagEntry)] {
        &self.flags
    }

    /// Reads at most one batch. The batch stops at the row or estimated-byte
    /// limit, checks cancellation at the boundary, and reports the global row
    /// count through the job context. `None` means the input is exhausted.
    pub fn next_batch(&mut self, job: &JobContext) -> Result<Option<DataFrame>, AppError> {
        // Cancel is observed at the batch boundary, including a request made
        // from the previous batch's progress callback.
        job.check_cancelled()?;
        self.flags.clear();
        if self.finished {
            return Ok(None);
        }
        self.record_generated_columns();

        let Self {
            reader,
            positions,
            pending,
            columns: column_meta,
            source_indices,
            source_width,
            restore_annotations,
            recover,
            strict_min_fields,
            report,
            diagnostics,
            limits,
            rows_read,
            flags,
            column_max_chars,
            sample_rows,
            finished,
            ..
        } = self;

        let mut cells: Vec<Vec<Option<String>>> = vec![Vec::new(); column_meta.len()];
        let mut originals: Vec<String> = Vec::new();
        let mut row_ids: Vec<i64> = Vec::new();
        let mut source_records: Vec<i64> = Vec::new();
        let mut text_bytes = 0usize;
        let mut batch_rows = 0usize;
        let mut exhausted = false;

        {
            let mut records = reader.records();
            loop {
                job.check_cancelled()?;
                let record = match pending.take() {
                    Some(record) => record,
                    None => match records.next() {
                        None => {
                            exhausted = true;
                            break;
                        }
                        Some(Err(err)) => {
                            job.check_cancelled()?;
                            if *recover {
                                if let Some(line) = reader::unreadable_tail(&err) {
                                    report.unreadable_tail = true;
                                    diagnostics::issue(
                                        report,
                                        diagnostics.as_ref(),
                                        Some(line),
                                        ImportIssueAction::UnreadableTail,
                                        err.to_string(),
                                    );
                                    exhausted = true;
                                    break;
                                }
                                if matches!(err.kind(), csv::ErrorKind::Utf8 { .. }) {
                                    let start = positions.record(err.position())?;
                                    diagnostics::skipped_record_with_preview(
                                        report,
                                        diagnostics.as_ref(),
                                        start.line,
                                        positions.error(&err),
                                        positions.preview(start),
                                    );
                                    continue;
                                }
                            }
                            return Err(positions.parse_error("CSV data", &err));
                        }
                        Some(Ok(record)) => record,
                    },
                };
                let start = positions.record(record.position())?;
                let source_line = start.line;
                if let Some(error) = start.quote_error() {
                    if !*recover {
                        return Err(error);
                    }
                    diagnostics::skipped_record_with_preview(
                        report,
                        diagnostics.as_ref(),
                        source_line,
                        error.to_string(),
                        positions.preview(start),
                    );
                    continue;
                }
                if !*recover && !(*strict_min_fields..=*source_width).contains(&record.len()) {
                    return Err(AppError::InvalidImportSource(format!(
                        "Failed to parse the CSV data: CSV record at line {source_line} has {} fields; expected {}.",
                        record.len(), source_width
                    )));
                }
                let row_index = *rows_read;
                let annotation = if *restore_annotations {
                    match flag_entry(&record) {
                        Ok(entry) => entry,
                        Err(error) if *recover => {
                            diagnostics::skipped_record_with_preview(
                                report,
                                diagnostics.as_ref(),
                                source_line,
                                format!("Invalid restored annotation: {error}"),
                                positions.preview(start),
                            );
                            continue;
                        }
                        Err(error) => {
                            return Err(AppError::InvalidImportSource(format!(
                                "Invalid annotation at CSV record {} (line {}): {}",
                                row_index + 1,
                                source_line,
                                error
                            )))
                        }
                    }
                } else {
                    None
                };
                if record.len() > *source_width {
                    return Err(AppError::InvalidImportSource(
                        "Failed to parse the CSV data: unequal record length.".into(),
                    ));
                }
                let original_cells: Vec<&str> = source_indices
                    .iter()
                    .map_while(|&index| record.get(index))
                    .collect();
                let original = serde_json::to_string(&original_cells).map_err(|_| {
                    AppError::Message("Failed to store the original CSV record.".into())
                })?;
                let incoming_bytes = original_cells
                    .iter()
                    .fold(original.capacity(), |bytes, value| {
                        bytes.saturating_add(value.len())
                    });
                let incoming_bytes =
                    incoming_bytes.saturating_add(annotation.as_ref().map_or(0, |entry| {
                        std::mem::size_of::<(usize, FlagEntry)>()
                            + entry.flag.capacity()
                            + entry.memo.as_ref().map_or(0, String::capacity)
                            + entry.tags.capacity() * std::mem::size_of::<String>()
                            + entry.tags.iter().map(String::capacity).sum::<usize>()
                    }));
                if batch_rows > 0
                    && batch_budget::retained_bytes(
                        &cells,
                        &originals,
                        &row_ids,
                        &source_records,
                        text_bytes.saturating_add(incoming_bytes),
                        true,
                    ) > limits.max_bytes
                {
                    *pending = Some(record);
                    break;
                }

                // The initial table layout only needs a leading sample. The
                // full input is never scanned just to size the columns.
                if row_index < *sample_rows {
                    for (order, cell) in original_cells.iter().enumerate() {
                        let length = cell.chars().count();
                        if let Some(current) = column_max_chars.get_mut(&column_meta[order].id) {
                            if length > *current {
                                *current = length;
                            }
                        }
                    }
                }

                let mut values = original_cells.into_iter().map(str::to_owned);
                for column in &mut cells {
                    batch_budget::reserve_next(column)?;
                    column.push(values.next());
                }
                batch_budget::reserve_next(&mut originals)?;
                batch_budget::reserve_next(&mut row_ids)?;
                batch_budget::reserve_next(&mut source_records)?;
                text_bytes = text_bytes.saturating_add(incoming_bytes);
                originals.push(original);
                row_ids.push(row_index as i64);
                // Physical line of the record's first field. The csv reader
                // accounts for quotes and embedded newlines.
                source_records.push(source_line as i64);

                if let Some(entry) = annotation {
                    flags.push((row_index, entry));
                }

                report.source_records += 1;
                report.imported_records += 1;
                if *recover && record.len() < *source_width {
                    report.repaired_records += 1;
                    diagnostics::issue(report, diagnostics.as_ref(), Some(source_line), ImportIssueAction::Repaired,
                        format!("Record has {} fields; {} missing trailing fields were retained as null.", record.len(), *source_width - record.len()));
                }
                *rows_read += 1;
                batch_rows += 1;
                if batch_rows >= limits.max_rows {
                    break;
                }
            }
        }

        if exhausted {
            *finished = true;
            if *rows_read == 0 && (report.skipped_records > 0 || report.unreadable_tail) {
                return Err(AppError::InvalidImportSource(
                    "No readable CSV records were found; no project was created.".into(),
                ));
            }
        }
        if batch_rows == 0 {
            return Ok(None);
        }

        let mut series: Vec<Series> = Vec::with_capacity(column_meta.len() + 3);
        for (column, mut values) in column_meta.iter().zip(cells) {
            // Only generated columns reserve a collision-free marker in their CSV.
            if let Some(marker) = column.group_missing_label() {
                for value in &mut values {
                    if value.as_deref() == Some(marker) {
                        *value = None;
                    }
                }
            }
            series.push(Series::new(column.id.as_str().into(), values));
        }
        series.push(Series::new(INTERNAL_ORIGINAL.into(), originals));
        series.push(Series::new(INTERNAL_ROW_ID.into(), row_ids));
        series.push(Series::new(INTERNAL_SOURCE_RECORD.into(), source_records));
        let frame = DataFrame::new_infer_height(series.into_iter().map(Into::into).collect())
            .map_err(|_| AppError::Message("Failed to build the dataset.".into()))?;

        job.report_progress(*rows_read as u64, None, Some("Reading CSV".into()));
        Ok(Some(frame))
    }

    pub fn into_summary(mut self) -> CsvImportSummary {
        self.record_generated_columns();
        CsvImportSummary {
            columns: self.columns,
            rows: self.rows_read,
            column_max_chars: self.column_max_chars,
            report: self.report,
        }
    }

    fn record_generated_columns(&mut self) {
        let generated = self.report.generated_columns;
        if generated > 0 && self.report.issue_count == 0 {
            diagnostics::issue(
                &mut self.report,
                self.diagnostics.as_ref(),
                self.header_line,
                ImportIssueAction::Repaired,
                if generated == 1 {
                    "Generated a name for one column.".into()
                } else {
                    format!("Generated names for {generated} columns.")
                },
            );
        }
    }
}
