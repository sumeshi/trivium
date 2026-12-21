use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

use chrono::{DateTime, Utc};
use polars::prelude::{AnyValue, DataFrame, Series, TimeUnit};
use serde_json::Value;

use crate::analysis::{
    datetime::DateTimeFormat,
    temporal::{datetime_text_with_precision, datetime_value_nanos},
};
use crate::error::AppError;
use crate::models::{Cell, CellKind, ColumnMeta, ProjectMeta};
use crate::project_io::INTERNAL_ORIGINAL;

pub(crate) mod bounded_text;
pub(crate) mod exact;
pub(crate) mod json_kind;

#[cfg(feature = "test-support")]
pub use instrumentation::*;
#[cfg(feature = "test-support")]
mod instrumentation {
    use super::HashMap;
    use parking_lot::Mutex;
    use std::sync::LazyLock;
    static COUNTS: LazyLock<Mutex<HashMap<String, u64>>> = LazyLock::new(Default::default);

    pub(crate) fn record_stringified_column_count(column: &str, count: u64) {
        if count > 0 {
            *COUNTS.lock().entry(column.to_string()).or_default() += count;
        }
    }
    pub fn stringified_column_count(column: &str) -> u64 {
        COUNTS.lock().get(column).copied().unwrap_or(0)
    }
    pub fn reset_stringified_columns() {
        COUNTS.lock().clear();
    }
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

/// The representative key returned by grouping and diff.
pub(crate) fn analysis_value(value: &AnyValue, text: &str) -> Value {
    match value {
        // A bare physical date/timestamp number would lose its storage unit.
        AnyValue::Date(_)
        | AnyValue::Datetime(_, _, _)
        | AnyValue::DatetimeOwned(_, _, _)
        | AnyValue::Time(_) => Value::String(text.to_owned()),
        // JSON numbers cannot represent these three distinct comparison keys.
        AnyValue::Float32(n) if !n.is_finite() => Value::String(text.to_owned()),
        AnyValue::Float64(n) if !n.is_finite() => Value::String(text.to_owned()),
        _ => anyvalue_to_json(value),
    }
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

/// Binds projected columns once per frame. Type tags use the source order,
/// even when a page or a row detail requests just a subset of the columns.
pub struct CellColumns<'a> {
    columns: Vec<CellColumn<'a>>,
    original: Option<&'a Series>,
    types: Option<(&'a DataFrame, usize)>,
}

struct CellColumn<'a> {
    meta: &'a ColumnMeta,
    series: Option<&'a Series>,
    path: Option<Vec<String>>,
    datetime_format: Option<DateTimeFormat>,
}

impl<'a> CellColumns<'a> {
    pub(crate) fn projection(
        meta: &ProjectMeta,
        columns: impl IntoIterator<Item = &'a ColumnMeta>,
    ) -> Vec<String> {
        let mut ids: Vec<_> = columns
            .into_iter()
            .map(|column| column.id.clone())
            .collect();
        if !ids.is_empty() {
            ids.extend(json_kind::column(meta).map(str::to_owned));
        }
        ids
    }

    pub fn new(df: &'a DataFrame, columns: impl IntoIterator<Item = &'a ColumnMeta>) -> Self {
        let original = df
            .column(INTERNAL_ORIGINAL)
            .ok()
            .map(|column| column.as_materialized_series());
        let columns = columns
            .into_iter()
            .map(|column| CellColumn {
                meta: column,
                series: df
                    .column(&column.id)
                    .ok()
                    .map(|column| column.as_materialized_series()),
                path: original.and_then(|_| decode_json_path(&column.source)),
                datetime_format: None,
            })
            .collect();
        Self {
            columns,
            original,
            types: None,
        }
    }

    pub(crate) fn with_types(
        df: &'a DataFrame,
        columns: impl IntoIterator<Item = &'a ColumnMeta>,
        typed_width: Option<usize>,
    ) -> Self {
        let mut bindings = Self::new(df, columns);
        if let Some(width) = typed_width.filter(|_| !bindings.columns.is_empty()) {
            bindings.types = Some((df, width));
            bindings.original = None;
        }
        bindings
    }

    pub(crate) fn for_project(
        df: &'a DataFrame,
        columns: impl IntoIterator<Item = &'a ColumnMeta>,
        meta: &ProjectMeta,
    ) -> Result<Self, AppError> {
        let mut bindings = Self::with_types(df, columns, json_kind::typed_width(meta));
        if meta.datetime_formats.is_some() {
            for column in &mut bindings.columns {
                column.datetime_format = meta.datetime_format(&column.meta.id)?;
            }
        }
        Ok(bindings)
    }

    pub fn build_row(&self, row_idx: usize) -> Result<HashMap<String, Cell>, AppError> {
        self.row_cells(row_idx, Some(CELL_PREVIEW_CHARS))
    }

    pub(crate) fn row_cells(
        &self,
        row_idx: usize,
        limit: Option<usize>,
    ) -> Result<HashMap<String, Cell>, AppError> {
        let mut result = HashMap::with_capacity(self.columns.len());
        self.visit_row(row_idx, |column, value, kind, json| {
            let cell = build_value_cell(value, kind, json, limit, column.datetime_format.as_ref());
            result.insert(column.meta.id.clone(), cell);
            Ok(())
        })?;
        Ok(result)
    }

    pub(crate) fn row_kinds(
        &self,
        row: usize,
        kinds: &mut Vec<&'static str>,
    ) -> Result<(), AppError> {
        kinds.clear();
        self.visit_row(row, |_, _, kind, _| {
            kinds.push(kind.as_str());
            Ok(())
        })
    }

    fn visit_row(
        &self,
        row_idx: usize,
        mut visit: impl FnMut(&CellColumn<'_>, &AnyValue<'_>, CellKind, bool) -> Result<(), AppError>,
    ) -> Result<(), AppError> {
        let tags = self
            .types
            .map(|(df, width)| json_kind::stored(df, row_idx, width))
            .transpose()?;
        let original = original_record_at(self.original, row_idx);
        for column in &self.columns {
            let value = column
                .series
                .and_then(|series| series.get(row_idx).ok())
                .unwrap_or(AnyValue::Null);
            let (kind, json) = match tags {
                Some(tags) => {
                    let tag = tags[column.meta.order];
                    (json_kind::cell_kind(tag, &value)?, tag != json_kind::CSV)
                }
                None => (
                    original_kind(&value, original.as_ref(), column.path.as_deref()),
                    original.as_ref().is_some_and(Value::is_object),
                ),
            };
            visit(column, &value, kind, json)?;
        }
        Ok(())
    }
}

pub fn build_cell(value: &AnyValue, original: Option<&Value>, source: &str) -> Cell {
    source_cell(value, original, source, Some(CELL_PREVIEW_CHARS))
}

pub fn build_full_cell(value: &AnyValue, original: Option<&Value>, source: &str) -> Cell {
    source_cell(value, original, source, None)
}

fn source_cell(
    value: &AnyValue,
    original: Option<&Value>,
    source: &str,
    limit: Option<usize>,
) -> Cell {
    let path = original
        .filter(|value| value.is_object())
        .and_then(|_| decode_json_path(source));
    build_value_cell(
        value,
        original_kind(value, original, path.as_deref()),
        original.is_some_and(Value::is_object),
        limit,
        None,
    )
}

fn original_kind(value: &AnyValue, original: Option<&Value>, path: Option<&[String]>) -> CellKind {
    if value.is_null() {
        null_cell_kind(original, path)
    } else {
        original_json_kind(original, path).unwrap_or_else(|| anyvalue_kind(value))
    }
}

fn build_value_cell(
    value: &AnyValue,
    kind: CellKind,
    json: bool,
    preview_chars: Option<usize>,
    format: Option<&DateTimeFormat>,
) -> Cell {
    let text = anyvalue_text(value);
    match text {
        Some(text) => {
            let json_string = json && kind == CellKind::String;
            let quoted = json_string && json_kind::quote_string(&text);
            let length = text.chars().count();
            let datetime = match value {
                AnyValue::Date(_)
                | AnyValue::Datetime(_, _, _)
                | AnyValue::DatetimeOwned(_, _, _)
                    if format.is_none() =>
                {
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
                kind,
                json_string,
                quoted,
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
            kind,
            json_string: false,
            quoted: false,
            truncated: false,
            length: None,
            datetime_nanos: None,
            datetime_fraction_digits: None,
        },
    }
}

/// Returns the JSON type for a key present in a JSON source record.
fn original_json_kind(original: Option<&Value>, path: Option<&[String]>) -> Option<CellKind> {
    match original_json_field(original, path)? {
        Value::Null => Some(CellKind::Null),
        Value::Bool(_) => Some(CellKind::Bool),
        // is_i64/is_u64 test the machine-sized range, not whether an
        // arbitrary-precision JSON number was written as an integer.
        Value::Number(number) => Some(json_kind::number_kind(number.as_str())),
        Value::String(_) => Some(CellKind::String),
        Value::Array(_) => Some(CellKind::Array),
        Value::Object(_) => Some(CellKind::Object),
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
fn anyvalue_kind(value: &AnyValue) -> CellKind {
    match value {
        AnyValue::Null => CellKind::Null,
        AnyValue::Boolean(_) => CellKind::Bool,
        AnyValue::Int8(_)
        | AnyValue::Int16(_)
        | AnyValue::Int32(_)
        | AnyValue::Int64(_)
        | AnyValue::UInt8(_)
        | AnyValue::UInt16(_)
        | AnyValue::UInt32(_)
        | AnyValue::UInt64(_) => CellKind::Int,
        AnyValue::Float32(_) | AnyValue::Float64(_) => CellKind::Float,
        AnyValue::String(_) | AnyValue::StringOwned(_) => CellKind::String,
        AnyValue::List(_) => CellKind::Array,
        _ => CellKind::String,
    }
}

/// A JSON object whose pointer is absent means CellKind::Missing; a present key with a
/// JSON null means CellKind::Null. CSV originals are arrays; CSV and standalone typed
/// nulls have no absent-key distinction.
fn null_cell_kind(original: Option<&Value>, path: Option<&[String]>) -> CellKind {
    match original {
        Some(Value::Object(_)) if original_json_field(original, path).is_none() => {
            CellKind::Missing
        }
        _ => CellKind::Null,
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
