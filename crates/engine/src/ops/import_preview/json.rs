use std::{collections::HashMap, fmt, io};

use serde::de::{Deserializer as _, SeqAccess, Visitor};
use serde_json::{value::RawValue, Value};

use super::{ImportPreview, MAX_COLUMNS, MAX_PREVIEW_BYTES, MAX_ROWS, MAX_SAMPLE_RECORDS};
use crate::{
    error::AppError,
    import::{
        array_object,
        jsonl::{retain_columns, JsonColumnPaths},
        options::{ImportOptions, TextEncoding},
        parse_json_value, scan_json_lines, value_to_cell, visit_fields, JsonLineSample,
    },
    jobs::JobContext,
};

fn is_sample_cut(error: &serde_json::Error, complete: bool) -> bool {
    !complete && (error.is_eof() || error.io_error_kind() == Some(io::ErrorKind::UnexpectedEof))
}

fn warn_parse_error(preview: &mut ImportPreview, error: serde_json::Error, complete: bool) {
    if !is_sample_cut(&error, complete) {
        preview.warning(format!("JSON sample: {error}"));
    }
}

fn parse_error(error: serde_json::Error) -> AppError {
    AppError::InvalidImportSource(format!("Failed to parse JSON: {error}"))
}

pub(super) fn lines(
    bytes: &[u8],
    encoding: TextEncoding,
    complete: bool,
    options: &ImportOptions,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut values = Vec::new();
    let sample = JsonLineSample {
        complete,
        max_lines: MAX_SAMPLE_RECORDS,
        max_rows: MAX_ROWS,
        decoded_bytes: MAX_PREVIEW_BYTES,
    };
    match scan_json_lines(
        bytes,
        encoding,
        options.recover,
        job,
        None,
        Some(sample),
        |line, value| {
            values.push((line, value));
            Ok(())
        },
    ) {
        Ok((report, truncated)) => {
            preview.truncated |= truncated || report.unreadable_tail;
            let readable_records = if complete
                && report.imported_records == 0
                && report.issue_count > 0
                && truncated
            {
                let (full, _) =
                    scan_json_lines(bytes, encoding, options.recover, job, None, None, |_, _| {
                        Ok(())
                    })?;
                full.imported_records
            } else {
                report.imported_records
            };
            if complete && readable_records == 0 && report.issue_count > 0 {
                let first = &report.issues[0];
                let position = first
                    .source_record
                    .map(|record| format!(" at source record {record}"))
                    .unwrap_or_default();
                return Err(AppError::InvalidImportSource(format!(
                    "No readable JSON records were found. No project was created. First issue{position}: {}",
                    first.reason
                )));
            }
            for issue in report.issues {
                if let Some(line) = issue.source_record {
                    preview.warning(format!("JSONL line {line}: {}", issue.reason));
                }
            }
        }
        Err(error) => return Err(error),
    }
    display(values, options, preview, job)
}

struct Array<'a> {
    values: &'a mut Vec<(usize, Value)>,
    preview: &'a mut ImportPreview,
    job: &'a JobContext,
    recover: bool,
    stopped: &'a mut bool,
    fatal: &'a mut Option<AppError>,
}

impl<'de> Visitor<'de> for Array<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("an array of JSON objects")
    }
    fn visit_seq<A>(self, mut sequence: A) -> Result<(), A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut index = 0;
        loop {
            if let Err(error) = self.job.check_cancelled() {
                *self.fatal = Some(error);
                return Err(serde::de::Error::custom("preview cancelled"));
            }
            let Some(raw) = sequence.next_element::<Box<RawValue>>()? else {
                return Ok(());
            };
            index += 1;
            if self.values.len() == MAX_ROWS || index > MAX_SAMPLE_RECORDS {
                self.preview.truncated = true;
                *self.stopped = true;
                return Err(serde::de::Error::custom("preview sample complete"));
            }
            match array_object(&raw, index - 1, self.job) {
                Ok(value) => self.values.push((index, value)),
                Err(error) => {
                    if !self.recover {
                        *self.fatal = Some(AppError::InvalidImportSource(format!(
                            "JSON array element {index}: {error}"
                        )));
                        *self.stopped = true;
                        return Err(serde::de::Error::custom("invalid sampled record"));
                    }
                    self.preview
                        .warning(format!("JSON array element {index}: {error}"));
                }
            }
        }
    }
}

// RawValue reports a number cut short at EOF as invalid syntax. Keep the byte
// limit distinct from a real end of file.
struct ArraySample<'a> {
    bytes: &'a [u8],
    truncated: bool,
}

impl io::Read for ArraySample<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.truncated && self.bytes.is_empty() && !buf.is_empty() {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.bytes.read(buf)
    }
}

fn array(
    text: &str,
    recover: bool,
    complete: bool,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<Vec<(usize, Value)>, AppError> {
    let mut values = Vec::new();
    let mut stopped = false;
    let mut fatal = None;
    let mut parser = serde_json::Deserializer::from_reader(ArraySample {
        bytes: text.as_bytes(),
        truncated: !complete,
    });
    let parsed = parser.deserialize_seq(Array {
        values: &mut values,
        preview,
        job,
        recover,
        stopped: &mut stopped,
        fatal: &mut fatal,
    });
    if let Some(error) = fatal {
        return Err(error);
    }
    if !stopped {
        if let Err(error) = parsed.and_then(|()| parser.end()) {
            if is_sample_cut(&error, complete) {
                preview.truncated = true;
            } else if recover {
                warn_parse_error(preview, error, complete);
                preview.truncated = true;
            } else {
                return Err(parse_error(error));
            }
        }
    }
    Ok(values)
}

pub(super) fn preview(
    text: &str,
    options: &ImportOptions,
    complete: bool,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<(), AppError> {
    let values = if text.trim_start().starts_with('[') {
        array(text, options.recover, complete, preview, job)?
    } else {
        match parse_json_value(text.as_bytes()) {
            Ok(value) if value.is_object() => vec![(1, value)],
            Ok(_) => {
                return Err(AppError::InvalidImportSource(
                    "The JSON file must contain an object or an array of objects.".into(),
                ))
            }
            Err(error) => {
                if is_sample_cut(&error, complete) {
                    preview.truncated = true;
                    Vec::new()
                } else {
                    return Err(parse_error(error));
                }
            }
        }
    };
    if options.recover && complete && values.is_empty() && !preview.warnings.is_empty() {
        let first = preview.warnings[0].clone();
        return Err(AppError::InvalidImportSource(format!(
            "No readable JSON records were found. No project was created. First issue: {first}"
        )));
    }
    display(values, options, preview, job)
}

fn display(
    values: Vec<(usize, Value)>,
    options: &ImportOptions,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut pointers = Vec::new();
    let mut paths = JsonColumnPaths::default();
    for (record, value) in &values {
        job.check_cancelled()?;
        paths.collect(value, *record, |pointer, _| {
            pointers.push(pointer.to_owned());
        })?;
    }
    if preview.columns_only {
        preview.column_sources = pointers;
        return Ok(());
    }
    let selected = options.selected_indices(&pointers, String::as_str)?;
    preview.truncated |= selected.len() > MAX_COLUMNS;
    preview.columns = selected
        .iter()
        .take(MAX_COLUMNS)
        .map(|&index| &pointers[index])
        .map(|pointer| preview.clip(pointer.strip_prefix('/').unwrap_or(pointer), 80))
        .collect();
    let columns: HashMap<_, _> = selected
        .into_iter()
        .enumerate()
        .map(|(index, position)| (pointers[position].clone(), index))
        .collect();
    preview.column_sources = pointers;
    for (_, mut value) in values {
        if !options.excluded_columns.is_empty() {
            retain_columns(&mut value, &columns);
        }
        let mut row = vec![None; preview.columns.len()];
        let mut present = vec![false; row.len()];
        let mut quoted = Vec::new();
        // Use the importer's object-field traversal. Arrays occupy a single cell.
        visit_fields(&value, |pointer, field| {
            if let Some(&index) = columns.get(pointer).filter(|&&index| index < row.len()) {
                row[index] = value_to_cell(field);
                present[index] = true;
                if field
                    .as_str()
                    .is_some_and(crate::value_utils::json_kind::quote_string)
                {
                    quoted.push(index);
                }
            }
            Ok(())
        })?;
        if !preview.add_row(row) {
            break;
        }
        let row_index = preview.rows.len() - 1;
        if !quoted.is_empty() {
            quoted.sort_unstable();
            preview.quoted_columns.insert(row_index, quoted);
        }
        let missing: Vec<_> = (0..present.len()).filter(|&i| !present[i]).collect();
        if !missing.is_empty() {
            preview.missing_columns.insert(row_index, missing);
        }
    }
    Ok(())
}
