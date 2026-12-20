//! Record streaming shared by the JSON and JSONL importers.
//!
//! Both passes use this module so the column union from pass 1 and the values
//! written in pass 2 see the same records, paths, and error messages.

use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;

use serde::de::{Deserializer as _, SeqAccess, Visitor};
use serde_json::{Deserializer, Value};

use crate::error::AppError;
use crate::import::strict_json::{self, NumberCapture, ValueSeed};
use crate::import::{
    diagnostics::IssueSink,
    options::{ImportReport, TextEncoding},
    record_limit::RecordBudget,
};
use crate::jobs::JobContext;

pub(super) mod lines;
mod recovery;
pub(crate) use recovery::array_object;

/// Record layout of a JSON source. `Json` accepts a single object or one
/// object per array element; `JsonLines` accepts one object per physical line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordFormat {
    Json,
    JsonLines,
}

/// Reuse the path buffer while visiting a child. Escaping is per JSON Pointer.
pub(super) fn with_pointer_token<T>(
    path: &mut String,
    token: &str,
    visit: impl FnOnce(&mut String) -> T,
) -> T {
    let start = path.len();
    path.push('/');
    for ch in token.chars() {
        match ch {
            '~' => path.push_str("~0"),
            '/' => path.push_str("~1"),
            _ => path.push(ch),
        }
    }
    let result = visit(path);
    path.truncate(start);
    result
}

pub(crate) enum JsonField {
    Leaf,
    Branch,
    Emptied,
}

/// Prune in one pass, distinguishing original empty objects from emptied branches.
pub(crate) fn retain_fields(
    value: &mut Value,
    path: &mut String,
    keep: &impl Fn(&str, JsonField) -> bool,
) -> bool {
    let Some(object) = value.as_object_mut().filter(|object| !object.is_empty()) else {
        return keep(path, JsonField::Leaf);
    };
    object.retain(|key, field| {
        with_pointer_token(path, key, |path| retain_fields(field, path, keep))
    });
    keep(
        path,
        if object.is_empty() {
            JsonField::Emptied
        } else {
            JsonField::Branch
        },
    )
}

/// Arrays, scalars and nested empty objects are leaves. An empty root
/// object is still a record but contributes no data columns.
pub(crate) fn visit_leaves(
    value: &Value,
    mut visit: impl FnMut(&str, &Value) -> Result<(), AppError>,
) -> Result<(), AppError> {
    visit_fields(value, |pointer, field| {
        if field.as_object().is_some_and(|map| !map.is_empty()) {
            Ok(())
        } else {
            visit(pointer, field)
        }
    })
}

/// Visits object fields, including nonempty parent objects, without expanding arrays.
pub(crate) fn visit_fields<'a>(
    value: &'a Value,
    mut visit: impl FnMut(&str, &'a Value) -> Result<(), AppError>,
) -> Result<(), AppError> {
    fn walk<'a>(
        value: &'a Value,
        path: &mut String,
        visit: &mut impl FnMut(&str, &'a Value) -> Result<(), AppError>,
    ) -> Result<(), AppError> {
        if let Value::Object(map) = value {
            for (key, child) in map {
                with_pointer_token(path, key, |path| {
                    visit(path, child)?;
                    walk(child, path, visit)
                })?;
            }
        }
        Ok(())
    }
    walk(value, &mut String::new(), &mut visit)
}

/// Converts a present JSON value into its display cell text. Null is kept as
/// a Polars null, not an empty string.
pub(crate) fn value_to_cell(value: &Value) -> Option<String> {
    match value {
        Value::Null => None,
        Value::String(text) => Some(text.clone()),
        other => Some(other.to_string()),
    }
}

/// Pulls values from a top-level JSON array one element at a time.
struct ArrayVisitor<'a, F> {
    visit: &'a mut F,
    error: &'a mut Option<AppError>,
    failed_record: &'a mut Option<usize>,
    element: usize,
    job: &'a JobContext,
    budget: &'a RecordBudget,
    numbers: &'a NumberCapture,
}

impl<'de, 'a, F> Visitor<'de> for ArrayVisitor<'a, F>
where
    F: FnMut(usize, Value) -> Result<(), AppError>,
{
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("an array of JSON objects")
    }

    fn visit_seq<A>(mut self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        loop {
            if let Err(err) = self.job.check_cancelled() {
                *self.error = Some(err);
                return Err(serde::de::Error::custom("import cancelled"));
            }
            self.budget.reset();
            let record_no = self.element + 1;
            let value = seq
                .next_element_seed(ValueSeed::new(
                    &mut format!("/{}", self.element),
                    self.numbers,
                ))
                .inspect_err(|_| {
                    *self.failed_record = Some(record_no);
                })?;
            let Some(value) = value else { break };
            self.element = record_no;
            if !value.is_object() {
                *self.error = Some(AppError::InvalidImportSource(format!(
                    "Record {} in the JSON array is not an object.",
                    record_no
                )));
                return Err(serde::de::Error::custom("array element is not an object"));
            }
            if let Err(err) = (self.visit)(record_no, value) {
                *self.error = Some(err);
                return Err(serde::de::Error::custom("record visitor failed"));
            }
        }
        Ok(())
    }
}

/// Calls `visit` once per record without keeping previous records.
///
/// JSONL is read line by line and keeps the physical line number (blank lines
/// included) for errors. A JSON array is streamed through `deserialize_seq`,
/// so each element is dropped before the next one is parsed. A single JSON
/// object is one record.
pub(crate) fn for_each_record<F>(
    path: &Path,
    format: RecordFormat,
    recover: bool,
    encoding: TextEncoding,
    job: &JobContext,
    sink: Option<&IssueSink>,
    mut visit: F,
) -> Result<ImportReport, AppError>
where
    F: FnMut(usize, Value) -> Result<(), AppError>,
{
    if format == RecordFormat::JsonLines {
        return lines::for_each_line(path, encoding, recover, job, sink, &mut visit);
    }
    if recover {
        return recovery::for_each_record(path, job, sink, visit);
    }
    let mut report = ImportReport::default();
    for_each_strict_record(path, job, |record_no, value| {
        visit(record_no, value)?;
        report.source_records += 1;
        report.imported_records += 1;
        Ok(())
    })?;
    Ok(report)
}

fn for_each_strict_record<F>(path: &Path, job: &JobContext, mut visit: F) -> Result<(), AppError>
where
    F: FnMut(usize, Value) -> Result<(), AppError>,
{
    job.check_cancelled()?;

    let mut reader = BufReader::new(
        File::open(path).map_err(|e| AppError::Message(format!("Failed to open file: {}", e)))?,
    );
    strip_utf8_bom(&mut reader)?;
    let is_array = starts_with_array(&mut reader, job)?;
    let budget = RecordBudget::new(job);

    if is_array {
        let mut error = None;
        let mut failed_record = None;
        let mut visit = visit;
        let numbers = NumberCapture::default();
        let visitor = ArrayVisitor {
            visit: &mut visit,
            error: &mut error,
            failed_record: &mut failed_record,
            element: 0,
            job,
            budget: &budget,
            numbers: &numbers,
        };
        let mut deserializer = Deserializer::from_reader(numbers.reader(budget.reader(reader)));
        let result = deserializer.deserialize_seq(visitor);
        job.check_cancelled()?;
        if let Some(error) = error {
            return Err(error);
        }
        result.map_err(|error| json_parse_error(error, failed_record))?;
        budget.reset();
        deserializer
            .end()
            .map_err(|error| json_parse_error(error, None))?;
        Ok(())
    } else {
        let value = strict_json::from_reader(budget.reader(reader));
        job.check_cancelled()?;
        let value = value.map_err(|error| json_parse_error(error, None))?;
        if !value.is_object() {
            return Err(AppError::InvalidImportSource(
                "The JSON file must contain an object or an array of objects.".into(),
            ));
        }
        visit(1, value)
    }
}

fn json_parse_error(error: serde_json::Error, record: Option<usize>) -> AppError {
    let message = match record {
        Some(record) => format!("Failed to parse JSON: record {record} in the JSON array: {error}"),
        None => format!("Failed to parse JSON: {error}"),
    };
    if error.is_io() {
        AppError::Message(message)
    } else {
        AppError::InvalidImportSource(message)
    }
}

/// Looks past arbitrarily long leading whitespace without retaining it.
/// Rewind before parsing so syntax errors keep their original line/column.
fn starts_with_array(reader: &mut BufReader<File>, job: &JobContext) -> Result<bool, AppError> {
    let read_error = |error| AppError::Message(format!("Failed to read file: {}", error));
    let start = reader.stream_position().map_err(read_error)?;
    let is_array = loop {
        job.check_cancelled()?;
        let buffer = reader.fill_buf().map_err(read_error)?;
        if let Some(byte) = buffer.iter().find(|byte| !byte.is_ascii_whitespace()) {
            break *byte == b'[';
        }
        let consumed = buffer.len();
        if consumed == 0 {
            break false;
        }
        reader.consume(consumed);
    };
    reader.seek(SeekFrom::Start(start)).map_err(read_error)?;
    Ok(is_array)
}

/// Drops only a file-prefix UTF-8 BOM. Physical JSONL lines keep their numbering.
fn strip_utf8_bom(reader: &mut BufReader<File>) -> Result<(), AppError> {
    let buffer = reader
        .fill_buf()
        .map_err(|e| AppError::Message(format!("Failed to read file: {}", e)))?;
    if buffer.starts_with(&[0xEF, 0xBB, 0xBF]) {
        reader.consume(3);
    }
    Ok(())
}
