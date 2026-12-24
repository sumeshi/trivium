//! UTF-8 and selected legacy/Unicode JSONL share exactly the same physical-line
//! traversal in schema discovery and batch writing. No replacement text or
//! placeholder records are fed into the source JSON.
use std::{
    io::{Read, Seek, SeekFrom},
    path::Path,
};

use serde_json::Value;

use crate::{
    error::AppError,
    import::{
        blank_json_line,
        diagnostics::{self, IssueSink, SkippedRecordPreview},
        options::{ImportIssueAction, ImportReport, TextEncoding},
        record_limit::{RecordBudget, MAX_RECORD_BYTES},
        strict_json,
        text_encoding::{label, resolve_encoding},
    },
    jobs::JobContext,
};

mod decode;
mod reader;
use decode::DecodeError;

pub(super) fn for_each_line<F>(
    path: &Path,
    requested: TextEncoding,
    recover: bool,
    job: &JobContext,
    sink: Option<&IssueSink>,
    visit: &mut F,
) -> Result<ImportReport, AppError>
where
    F: FnMut(usize, Value) -> Result<(), AppError>,
{
    job.check_cancelled()?;
    let mut file = crate::source_file::open_regular(path)
        .map_err(|error| AppError::Message(format!("Failed to open file: {error}")))?;
    let (encoding, skip, _) = resolve_encoding(&mut file, requested)?;
    file.seek(SeekFrom::Start(skip))
        .map_err(|error| AppError::Message(format!("Failed to read file: {error}")))?;
    let (report, _) = scan_lines(file, encoding, recover, job, sink, None, visit)?;
    Ok(report)
}

/// Bounds for a preview of an already byte-limited source prefix.
pub(crate) struct SampleLimits {
    pub complete: bool,
    pub max_lines: usize,
    pub max_rows: usize,
    pub decoded_bytes: usize,
}

pub(crate) fn scan_lines(
    input: impl Read,
    encoding: TextEncoding,
    recover: bool,
    job: &JobContext,
    sink: Option<&IssueSink>,
    mut sample: Option<SampleLimits>,
    mut visit: impl FnMut(usize, Value) -> Result<(), AppError>,
) -> Result<(ImportReport, bool), AppError> {
    let (width, big_endian) = match encoding {
        TextEncoding::Utf16Le => (2, false),
        TextEncoding::Utf16Be => (2, true),
        TextEncoding::Utf32Le => (4, false),
        TextEncoding::Utf32Be => (4, true),
        _ => (1, false),
    };
    let mut reader = reader::Lines::new(input, width, big_endian, MAX_RECORD_BYTES);
    // Project creation records the original encoding/BOM once, independently
    // from parser diagnostics (which must match across both import passes).
    let mut report = ImportReport::default();
    let mut line = 0usize;
    while let Some(raw) = reader.next(job, recover)? {
        line += 1;
        job.check_cancelled()?;
        // A complete, byte-bounded preview can decide whether recovery found
        // any readable record without scanning the same lines a second time.
        let seek_first =
            report.imported_records == 0 && sample.as_ref().is_some_and(|s| s.complete);
        if sample.as_ref().is_some_and(|limit| {
            (line > limit.max_lines && !seek_first)
                || report.imported_records == limit.max_rows
                || (!limit.complete && !reader.ends_at_newline(&raw.bytes))
        }) {
            return Ok((report, true));
        }
        if line.is_multiple_of(1_024) {
            job.report_progress(line as u64, None, Some("Scanning JSON".into()));
        }
        if raw.incomplete_unit && recover {
            report.unreadable_tail = true;
            diagnostics::issue(&mut report, sink, Some(line), ImportIssueAction::UnreadableTail,
                format!("Incomplete {} unit at end of source. The unreadable remainder was not imported.", label(encoding)));
            break;
        }
        let decoded = if raw.oversized {
            Err(DecodeError::Record(format!(
                "JSONL record exceeds the {MAX_RECORD_BYTES}-byte record limit."
            )))
        } else {
            decode::decode(&raw.bytes, encoding, MAX_RECORD_BYTES, job)
        };
        let text = match decoded {
            Ok(text) => text,
            Err(DecodeError::Fatal(error)) => return Err(error),
            Err(DecodeError::Record(reason)) => {
                reject(&mut report, sink, line, reason, recover, || {
                    decode::preview_encoded(&raw.bytes, encoding, raw.oversized)
                })?;
                continue;
            }
        };
        if let Some(limit) = &mut sample {
            if text.len() > limit.decoded_bytes && !seek_first {
                return Ok((report, true));
            }
            limit.decoded_bytes = limit.decoded_bytes.saturating_sub(text.len());
        }
        if blank_json_line(&text) {
            continue;
        }
        let budget = RecordBudget::new(job);
        let parsed = strict_json::from_reader(budget.reader(text.as_bytes()));
        // An interrupted parse is an operation failure, never a skipped row.
        job.check_cancelled()?;
        let value = match parsed {
            Ok(value) if value.is_object() => value,
            Ok(_) => {
                if !recover {
                    return Err(AppError::InvalidImportSource(format!(
                        "JSONL line {line} is not a JSON object."
                    )));
                }
                reject(
                    &mut report,
                    sink,
                    line,
                    "Record is not a JSON object.".into(),
                    recover,
                    || decode::preview_text(&text, false),
                )?;
                continue;
            }
            Err(error) => {
                reject(&mut report, sink, line, error.to_string(), recover, || {
                    decode::preview_text(&text, false)
                })?;
                continue;
            }
        };
        report.source_records += 1;
        visit(line, value)?;
        report.imported_records += 1;
    }
    job.check_cancelled()?;
    if report.imported_records == 0
        && report.issue_count > 0
        && sample.is_none_or(|limit| limit.complete)
    {
        let first = &report.issues[0];
        let position = first
            .source_record
            .map(|record| format!(" at source record {record}"))
            .unwrap_or_default();
        return Err(AppError::InvalidImportSource(format!(
            "No readable JSON records were found. No project was created. First issue{position}: {}", first.reason
        )));
    }
    Ok((report, false))
}

fn reject(
    report: &mut ImportReport,
    sink: Option<&IssueSink>,
    line: usize,
    reason: String,
    recover: bool,
    preview: impl FnOnce() -> SkippedRecordPreview,
) -> Result<(), AppError> {
    if !recover {
        return Err(AppError::InvalidImportSource(format!(
            "Failed to parse JSONL line {line}: {reason}"
        )));
    }
    diagnostics::skipped_record_with_preview(report, sink, line, reason, sink.map(|_| preview()));
    Ok(())
}
