use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Mutex, OnceLock};

use chrono::{DateTime, Utc};
use polars::prelude::{AnyValue, DataFrame, Series, TimeUnit};
use serde_json::Value;

use crate::analysis::{
    datetime::DateTimeFormat,
    temporal::{datetime_text_with_precision, datetime_value_nanos},
};
use crate::error::AppError;
use crate::models::{Cell, ColumnMeta, ProjectMeta};
use crate::project_io::INTERNAL_ORIGINAL;

pub(crate) mod bounded_text;

/// Test instrumentation: how many times each column was converted to text
/// during condition/search evaluation.
///
/// This exists so tests can assert that a condition on one column does not
/// stringify unrelated columns. Production code only records into it from the
/// query evaluation path.
static STRINGIFIED_COLUMNS: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

fn stringified_columns() -> &'static Mutex<HashMap<String, u64>> {
    STRINGIFIED_COLUMNS.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Batch recording keeps instrumentation allocation/locking out of hot loops.
pub fn record_stringified_column_count(column: &str, count: u64) {
    if count == 0 {
        return;
    }
    let mut counts = stringified_columns()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *counts.entry(column.to_string()).or_insert(0) += count;
}

/// Test instrumentation: stringifications recorded for one column.
pub fn stringified_column_count(column: &str) -> u64 {
    stringified_columns()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(column)
        .copied()
        .unwrap_or(0)
}

/// Clears the test-instrumentation counters.
pub fn reset_stringified_columns() {
    stringified_columns()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
}

pub fn anyvalue_to_json(value: &AnyValue) -> Value {
    match value {
        AnyValue::Null => Value::Null,
        AnyValue::Boolean(v) => Value::Bool(*v),
        AnyValue::Int8(v) => Value::from(*v),
        AnyValue::Int16(v) => Value::from(*v),
        AnyValue::Int32(v) => Value::from(*v),
        AnyValue::Int64(v) => Value::from(*v),
        AnyValue::UInt8(v) => Value::from(*v),
        AnyValue::UInt16(v) => Value::from(*v),
        AnyValue::UInt32(v) => Value::from(*v),
        AnyValue::UInt64(v) => Value::from(*v),
        AnyValue::Float32(v) => Value::from(f64::from(*v)),
        AnyValue::Float64(v) => Value::from(*v),
        AnyValue::String(v) => Value::String(v.to_string()),
        AnyValue::StringOwned(v) => Value::String(v.to_string()),
        AnyValue::Date(v) => Value::String(v.to_string()),
        AnyValue::Datetime(v, _, _) | AnyValue::DatetimeOwned(v, _, _) => {
            Value::String(v.to_string())
        }
        AnyValue::Time(v) => Value::String(v.to_string()),
        AnyValue::List(series) => {
            let values: Vec<Value> = series.iter().map(|v| anyvalue_to_json(&v)).collect();
            Value::Array(values)
        }
        other => Value::String(other.to_string()),
    }
}

/// Comparison text and the representative key returned by grouping and diff.
pub(crate) fn analysis_key(value: &AnyValue) -> (String, Value) {
    let text = anyvalue_to_search_string(value).unwrap_or_default();
    let key = match value {
        // A bare physical date/timestamp number would lose its storage unit.
        AnyValue::Date(_)
        | AnyValue::Datetime(_, _, _)
        | AnyValue::DatetimeOwned(_, _, _)
        | AnyValue::Time(_) => Value::String(text.clone()),
        // JSON numbers cannot represent these three distinct comparison keys.
        AnyValue::Float32(n) if !n.is_finite() => Value::String(text.clone()),
        AnyValue::Float64(n) if !n.is_finite() => Value::String(text.clone()),
        _ => anyvalue_to_json(value),
    };
    (text, key)
}

pub fn value_display_length(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::String(text) => text.chars().count(),
        Value::Number(number) => number.to_string().chars().count(),
        Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Array(_) | Value::Object(_) => serde_json::to_string(value)
            .map(|text| text.chars().count())
            .unwrap_or(0),
    }
}

/// Number of characters kept in a list-response cell preview.
///
/// The page DTO carries this many characters plus the original length; the
/// full value is fetched on demand by `ops::cell::get_cell`. Truncation is by
/// `char`, so a multi-byte character is never split.
pub const CELL_PREVIEW_CHARS: usize = 256;

/// Column bindings for cells built from this exact frame.
///
/// Original CSV headers / JSON Pointers distinguish absent JSON keys from
/// explicit nulls and retain per-value source types without scanning the page.
pub struct CellColumns<'a> {
    columns: Vec<CellColumn<'a>>,
    original: Option<&'a Series>,
}

struct CellColumn<'a> {
    id: &'a str,
    series: Option<&'a Series>,
    path: Option<Vec<String>>,
    datetime_format: Option<DateTimeFormat>,
}

impl<'a> CellColumns<'a> {
    pub fn new(df: &'a DataFrame, columns: &'a [ColumnMeta]) -> Self {
        let original = df
            .column(INTERNAL_ORIGINAL)
            .ok()
            .map(|column| column.as_materialized_series());
        let columns = columns
            .iter()
            .map(|column| CellColumn {
                id: &column.id,
                series: df
                    .column(&column.id)
                    .ok()
                    .map(|column| column.as_materialized_series()),
                path: original.and_then(|_| decode_json_path(&column.source)),
                datetime_format: None,
            })
            .collect();
        Self { columns, original }
    }

    pub(crate) fn for_project(
        df: &'a DataFrame,
        columns: &'a [ColumnMeta],
        meta: &ProjectMeta,
    ) -> Result<Self, AppError> {
        let mut bindings = Self::new(df, columns);
        if meta.datetime_formats.is_some() {
            for column in &mut bindings.columns {
                column.datetime_format = meta.datetime_format(column.id)?;
            }
        }
        Ok(bindings)
    }

    /// Parses the original once, then builds cells at the bound frame position.
    pub fn build_row(&self, row_idx: usize) -> HashMap<String, Cell> {
        let original = original_record_at(self.original, row_idx);
        let mut result = HashMap::with_capacity(self.columns.len());
        for column in &self.columns {
            let value = column
                .series
                .and_then(|series| series.get(row_idx).ok())
                .unwrap_or(AnyValue::Null);
            let cell = build_value_cell(
                &value,
                original.as_ref(),
                column.path.as_deref(),
                Some(CELL_PREVIEW_CHARS),
                column.datetime_format.as_ref(),
            );
            result.insert(column.id.to_owned(), cell);
        }
        result
    }
}

/// Builds one list cell: full text reduced to a preview plus its original
/// length.
pub fn build_cell(value: &AnyValue, original: Option<&Value>, source: &str) -> Cell {
    let path = original
        .filter(|value| value.is_object())
        .and_then(|_| decode_json_path(source));
    build_value_cell(
        value,
        original,
        path.as_deref(),
        Some(CELL_PREVIEW_CHARS),
        None,
    )
}

/// Builds one cell with the full source text and no truncation.
///
/// A JSON source record carries the per-cell JSON type. Reading it here keeps
/// `"123"` (string) distinct from `123` (number), preserves booleans, and
/// keeps arrays/objects in one cell. CSV originals are arrays of strings;
/// CSV and standalone typed values use the Polars value's own type.
pub fn build_full_cell(value: &AnyValue, original: Option<&Value>, source: &str) -> Cell {
    build_full_cell_with_datetime_format(value, original, source, None)
}

pub(crate) fn build_full_cell_with_datetime_format(
    value: &AnyValue,
    original: Option<&Value>,
    source: &str,
    format: Option<&DateTimeFormat>,
) -> Cell {
    let path = original
        .filter(|value| value.is_object())
        .and_then(|_| decode_json_path(source));
    build_value_cell(value, original, path.as_deref(), None, format)
}

fn build_value_cell(
    value: &AnyValue,
    original: Option<&Value>,
    path: Option<&[String]>,
    preview_chars: Option<usize>,
    format: Option<&DateTimeFormat>,
) -> Cell {
    let text = anyvalue_text(value);
    match text {
        Some(text) => {
            let length = text.chars().count();
            let kind = original_json_kind(original, path).unwrap_or_else(|| anyvalue_kind(value));
            let datetime = match value {
                AnyValue::Date(_)
                | AnyValue::Datetime(_, _, _)
                | AnyValue::DatetimeOwned(_, _, _) if format.is_none() => {
                    datetime_value_nanos(value, None).map(|nanos| (nanos, 0))
                }
                AnyValue::Time(_) if format.is_none() => None,
                // Reuse the already-materialized text. Recognition is per
                // value so page and full-cell responses agree in mixed columns.
                _ => datetime_text_with_precision(&text, format),
            };
            let truncated = preview_chars.is_some_and(|limit| length > limit);
            let text = if truncated {
                text.chars().take(preview_chars.unwrap()).collect()
            } else {
                text.into_owned()
            };
            Cell {
                text: Some(text),
                kind: kind.to_string(),
                truncated,
                length: Some(length),
                datetime_nanos: datetime.map(|(nanos, _)| nanos.to_string()),
                datetime_fraction_digits: if truncated || format.is_some() {
                    datetime.map(|(_, digits)| digits)
                } else {
                    None
                },
            }
        }
        None => Cell {
            text: None,
            kind: null_cell_kind(original, path).to_string(),
            truncated: false,
            length: None,
            datetime_nanos: None,
            datetime_fraction_digits: None,
        },
    }
}

/// Returns the JSON type for a key present in a JSON source record.
fn original_json_kind(original: Option<&Value>, path: Option<&[String]>) -> Option<&'static str> {
    match original_json_field(original, path)? {
        Value::Null => Some("null"),
        Value::Bool(_) => Some("bool"),
        // is_i64/is_u64 test the machine-sized range, not whether an
        // arbitrary-precision JSON number was written as an integer.
        Value::Number(number) => Some(if number.as_str().contains(['.', 'e', 'E']) {
            "float"
        } else {
            "int"
        }),
        Value::String(_) => Some("string"),
        Value::Array(_) => Some("array"),
        Value::Object(_) => Some("object"),
    }
}

/// Resolves a flattened object path without descending into arrays, which
/// remain whole leaf cells. A numeric object key and an array index must not
/// become the same field when records have different shapes.
fn original_json_field<'a>(
    original: Option<&'a Value>,
    path: Option<&[String]>,
) -> Option<&'a Value> {
    let mut value = original?;
    for token in path? {
        let Value::Object(object) = value else {
            return None;
        };
        value = object.get(token)?;
    }
    Some(value)
}

pub(crate) fn decode_json_path(source: &str) -> Option<Vec<String>> {
    Some(
        source
            .strip_prefix('/')?
            .split('/')
            .map(|token| token.replace("~1", "/").replace("~0", "~"))
            .collect(),
    )
}

/// Maps a Polars value to a cell kind when no JSON source type is available.
fn anyvalue_kind(value: &AnyValue) -> &'static str {
    match value {
        AnyValue::Boolean(_) => "bool",
        AnyValue::Int8(_)
        | AnyValue::Int16(_)
        | AnyValue::Int32(_)
        | AnyValue::Int64(_)
        | AnyValue::UInt8(_)
        | AnyValue::UInt16(_)
        | AnyValue::UInt32(_)
        | AnyValue::UInt64(_) => "int",
        AnyValue::Float32(_) | AnyValue::Float64(_) => "float",
        AnyValue::String(_) | AnyValue::StringOwned(_) => "string",
        AnyValue::List(_) => "array",
        _ => "string",
    }
}

/// A JSON object whose pointer is absent means "missing"; a present key with a
/// JSON null means "null". CSV originals are arrays; CSV and standalone typed
/// nulls have no absent-key distinction.
fn null_cell_kind(original: Option<&Value>, path: Option<&[String]>) -> &'static str {
    match original {
        Some(Value::Object(_)) if original_json_field(original, path).is_none() => "missing",
        _ => "null",
    }
}

/// Parses the `__original` value for one row. Standalone DataFrames and CSV
/// page projections can omit this internal column.
pub(crate) fn original_record_at(series: Option<&Series>, row_idx: usize) -> Option<Value> {
    let value = series?.get(row_idx).ok()?;
    anyvalue_text(&value).and_then(|text| crate::import::parse_json_value(text.as_bytes()).ok())
}

/// Borrow stored string cells; native typed values keep their text adapter.
pub(crate) fn anyvalue_text<'a>(value: &'a AnyValue<'_>) -> Option<Cow<'a, str>> {
    match value {
        AnyValue::String(text) => Some(Cow::Borrowed(*text)),
        AnyValue::StringOwned(text) => Some(Cow::Borrowed(text.as_str())),
        _ => anyvalue_to_search_string(value).map(Cow::Owned),
    }
}

pub fn anyvalue_to_search_string(value: &AnyValue) -> Option<String> {
    match value {
        AnyValue::Null => None,
        AnyValue::Boolean(v) => Some(v.to_string()),
        AnyValue::Int8(v) => Some(v.to_string()),
        AnyValue::Int16(v) => Some(v.to_string()),
        AnyValue::Int32(v) => Some(v.to_string()),
        AnyValue::Int64(v) => Some(v.to_string()),
        AnyValue::UInt8(v) => Some(v.to_string()),
        AnyValue::UInt16(v) => Some(v.to_string()),
        AnyValue::UInt32(v) => Some(v.to_string()),
        AnyValue::UInt64(v) => Some(v.to_string()),
        AnyValue::Float32(v) => Some(f64::from(*v).to_string()),
        AnyValue::Float64(v) => Some(v.to_string()),
        AnyValue::String(v) => Some(v.to_string()),
        AnyValue::StringOwned(v) => Some(v.to_string()),
        AnyValue::Datetime(raw, unit, zone) => Some(datetime_text(*raw, *unit, zone.is_some())),
        AnyValue::DatetimeOwned(raw, unit, zone) => {
            Some(datetime_text(*raw, *unit, zone.is_some()))
        }
        AnyValue::Date(_) => Some(value.to_string()),
        AnyValue::Time(_) => Some(value.to_string()),
        AnyValue::List(series) => {
            let mut parts: Vec<String> = Vec::new();
            for inner in series.iter() {
                if let Some(text) = anyvalue_to_search_string(&inner) {
                    parts.push(text);
                }
            }
            if parts.is_empty() {
                None
            } else {
                Some(parts.join(","))
            }
        }
        other => Some(other.to_string()),
    }
}

fn datetime_text(raw: i64, unit: TimeUnit, zoned: bool) -> String {
    let mut text = String::new();
    write_datetime_text(&mut text, raw, unit, zoned).expect("writing to a String");
    text
}

fn write_datetime_text(
    output: &mut impl fmt::Write,
    raw: i64,
    unit: TimeUnit,
    zoned: bool,
) -> fmt::Result {
    // Arrow stores an absolute instant. UTC text retains it even when the
    // Polars build cannot format a named timezone.
    let timestamp = match unit {
        TimeUnit::Nanoseconds => Some(DateTime::<Utc>::from_timestamp_nanos(raw)),
        TimeUnit::Microseconds => DateTime::<Utc>::from_timestamp_micros(raw),
        TimeUnit::Milliseconds => DateTime::<Utc>::from_timestamp_millis(raw),
    };
    match timestamp {
        Some(timestamp) if zoned => timestamp.format("%Y-%m-%dT%H:%M:%S%.fZ").write_to(output),
        Some(timestamp) => write!(output, "{}", timestamp.naive_utc()),
        None => write!(output, "{raw}"),
    }
}
