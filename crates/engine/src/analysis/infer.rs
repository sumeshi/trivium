use polars::prelude::{AnyValue, DataType, Series};
use serde::{Deserialize, Serialize};

use crate::{
    error::AppError,
    models::CellKind,
    number::{parse_canonical_i128, ExactNumber},
    value_utils::{anyvalue_text, json_kind},
};

use super::datetime::parse_datetime_nanos;

/// Column type used by the condition editor and column stats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ColumnKind {
    Null,
    Int,
    Float,
    Datetime,
    String,
}

impl ColumnKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Int => "int",
            Self::Float => "float",
            Self::Datetime => "datetime",
            Self::String => "string",
        }
    }
}

pub(crate) fn dtype_kind(dtype: &DataType) -> Option<ColumnKind> {
    match dtype {
        DataType::Null => Some(ColumnKind::Null),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(ColumnKind::Int),
        DataType::Float32 | DataType::Float64 => Some(ColumnKind::Float),
        DataType::Date | DataType::Datetime(_, _) | DataType::Time => Some(ColumnKind::Datetime),
        _ => None,
    }
}

#[derive(Default)]
pub(crate) struct KindFlags {
    saw_present: bool,
    saw_int: bool,
    saw_float: bool,
    saw_datetime: bool,
    saw_string: bool,
}

impl KindFlags {
    pub(crate) fn observe(&mut self, value: &AnyValue) {
        if self.saw_string || value.is_null() {
            return;
        }
        self.saw_present = true;
        self.observe_kind(classify_any(value));
    }

    /// Classify a cell using its stored JSON type tag. Plain CSV cells keep
    /// text-based inference; JSON strings remain text unless they are a
    /// recognized date/time because JSON has no native temporal type.
    pub(crate) fn observe_tagged(&mut self, tag: u8, value: &AnyValue) -> Result<(), AppError> {
        if self.saw_string || tag == json_kind::MISSING || value.is_null() {
            return Ok(());
        }
        self.saw_present = true;
        self.observe_kind(classify_tagged(tag, value)?);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn observe_text(&mut self, text: &str) {
        if self.saw_string {
            return;
        }
        self.saw_present = true;
        self.observe_kind(classify_text(text));
    }

    fn observe_kind(&mut self, kind: Option<ColumnKind>) {
        match kind {
            None | Some(ColumnKind::Null) => {}
            Some(ColumnKind::Int) => self.saw_int = true,
            Some(ColumnKind::Float) => self.saw_float = true,
            Some(ColumnKind::Datetime) => self.saw_datetime = true,
            Some(ColumnKind::String) => self.saw_string = true,
        }
    }

    pub(crate) fn observe_rows(
        &mut self,
        series: &Series,
        rows: impl IntoIterator<Item = usize>,
        job: &crate::jobs::JobContext,
    ) -> Result<(), AppError> {
        job.check_cancelled()?;
        if let Some(kind) = dtype_kind(series.dtype()) {
            self.observe_kind(Some(kind));
            return Ok(());
        }
        for (position, idx) in rows.into_iter().enumerate() {
            if self.saw_string {
                break;
            }
            if position % 1024 == 0 {
                job.check_cancelled()?;
            }
            if let Ok(value) = series.get(idx) {
                self.observe(&value);
            }
        }
        Ok(())
    }

    pub(crate) fn observe_rows_tagged(
        &mut self,
        series: &Series,
        tags: &[u8],
        rows: impl IntoIterator<Item = usize>,
        job: &crate::jobs::JobContext,
    ) -> Result<(), AppError> {
        job.check_cancelled()?;
        for (position, idx) in rows.into_iter().enumerate() {
            if self.saw_string {
                break;
            }
            if position % 1024 == 0 {
                job.check_cancelled()?;
            }
            if let Ok(value) = series.get(idx) {
                let tag = *tags
                    .get(idx)
                    .ok_or_else(|| AppError::Message("Invalid JSON type information.".into()))?;
                self.observe_tagged(tag, &value)?;
            }
        }
        Ok(())
    }

    // Blank text is present, but later batches may still establish a numeric or date type.
    pub(crate) fn finish(self) -> ColumnKind {
        match self.nonblank_kind() {
            ColumnKind::Null if self.saw_present => ColumnKind::String,
            kind => kind,
        }
    }

    pub(crate) fn nonblank_kind(&self) -> ColumnKind {
        if self.saw_string {
            return ColumnKind::String;
        }
        match (self.saw_int, self.saw_float, self.saw_datetime) {
            (false, false, false) => ColumnKind::Null,
            (true, false, false) => ColumnKind::Int,
            (_, true, false) => ColumnKind::Float,
            (false, false, true) => ColumnKind::Datetime,
            _ => ColumnKind::String,
        }
    }
}

/// A selection without nonblank values keeps the source column's chart type.
pub(crate) fn series_kind_for_rows_with_job(
    series: &Series,
    rows: &[usize],
    job: &crate::jobs::JobContext,
) -> Result<ColumnKind, crate::error::AppError> {
    let mut flags = KindFlags::default();
    flags.observe_rows(series, rows.iter().copied(), job)?;
    if flags.nonblank_kind() == ColumnKind::Null && rows.len() != series.len() {
        flags.observe_rows(series, 0..series.len(), job)?;
    }
    Ok(flags.finish())
}

fn classify_tagged(tag: u8, value: &AnyValue) -> Result<Option<ColumnKind>, AppError> {
    if tag == json_kind::CSV {
        return Ok(classify_any(value));
    }
    let cell = json_kind::cell_kind(tag, value)?;
    Ok(classify_cell(cell, value))
}

fn classify_cell(cell: CellKind, value: &AnyValue) -> Option<ColumnKind> {
    match cell {
        CellKind::Missing | CellKind::Null => None,
        CellKind::Int => Some(
            if anyvalue_text(value).is_some_and(|text| parse_canonical_i128(text.trim()).is_some())
            {
                ColumnKind::Int
            } else {
                ColumnKind::String
            },
        ),
        CellKind::Float => Some(ColumnKind::Float),
        CellKind::String => {
            let datetime = anyvalue_text(value).is_some_and(|text| {
                let text = text.trim();
                !text.is_empty() && is_datetime(text)
            });
            Some(if datetime {
                ColumnKind::Datetime
            } else {
                ColumnKind::String
            })
        }
        CellKind::Bool | CellKind::Array | CellKind::Object => Some(ColumnKind::String),
    }
}

fn classify_any(value: &AnyValue) -> Option<ColumnKind> {
    match value {
        AnyValue::Null => None,
        AnyValue::Int8(_)
        | AnyValue::Int16(_)
        | AnyValue::Int32(_)
        | AnyValue::Int64(_)
        | AnyValue::UInt8(_)
        | AnyValue::UInt16(_)
        | AnyValue::UInt32(_)
        | AnyValue::UInt64(_) => Some(ColumnKind::Int),
        AnyValue::Float32(value) => Some(numeric_kind(f64::from(*value))),
        AnyValue::Float64(value) => Some(numeric_kind(*value)),
        AnyValue::Date(_)
        | AnyValue::Datetime(_, _, _)
        | AnyValue::DatetimeOwned(_, _, _)
        | AnyValue::Time(_) => Some(ColumnKind::Datetime),
        _ => anyvalue_text(value).and_then(|text| classify_text(&text)),
    }
}

fn numeric_kind(value: f64) -> ColumnKind {
    if !value.is_finite() {
        return ColumnKind::String;
    }
    if value.fract() == 0.0 && value >= i64::MIN as f64 && value <= i64::MAX as f64 {
        ColumnKind::Int
    } else {
        ColumnKind::Float
    }
}

fn classify_text(text: &str) -> Option<ColumnKind> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    if parse_canonical_i128(text).is_some() {
        return Some(ColumnKind::Int);
    }
    // Noncanonical identifiers and integers beyond i128 remain text instead
    // of falling through to f64. Ordered conditions can still compare them.
    if looks_integer(text) {
        return Some(ColumnKind::String);
    }
    if ExactNumber::parse(text).is_some() {
        return Some(ColumnKind::Float);
    }
    if is_datetime(text) {
        return Some(ColumnKind::Datetime);
    }
    Some(ColumnKind::String)
}

fn looks_integer(text: &str) -> bool {
    let digits = text
        .strip_prefix('+')
        .or_else(|| text.strip_prefix('-'))
        .unwrap_or(text);
    !digits.is_empty() && digits.chars().all(|ch| ch.is_ascii_digit())
}

fn is_datetime(text: &str) -> bool {
    parse_datetime_nanos(text).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_and_borrowed_native_datetimes_have_the_same_kind() {
        use polars::prelude::{TimeUnit, TimeZone};
        use std::sync::Arc;

        for unit in [
            TimeUnit::Nanoseconds,
            TimeUnit::Microseconds,
            TimeUnit::Milliseconds,
        ] {
            for value in [
                AnyValue::Datetime(1, unit, Some(&TimeZone::UTC)),
                AnyValue::DatetimeOwned(1, unit, Some(Arc::new(TimeZone::UTC))),
            ] {
                assert_eq!(classify_any(&value), Some(ColumnKind::Datetime));
            }
        }
    }

    #[test]
    fn string_kind_is_terminal_for_typed_and_text_observations() {
        let mut typed = KindFlags::default();
        typed.observe(&AnyValue::String("ordinary text"));
        typed.observe(&AnyValue::Int64(7));
        typed.observe(&AnyValue::Float64(1.5));
        typed.observe(&AnyValue::Date(0));
        assert!(!typed.saw_int && !typed.saw_float && !typed.saw_datetime);
        assert_eq!(typed.finish(), ColumnKind::String);

        let mut text = KindFlags::default();
        text.observe_text("ordinary text");
        for value in ["7", "1.5", "2026-11-14T00:00:00Z", "", "  "] {
            text.observe_text(value);
        }
        assert!(!text.saw_int && !text.saw_float && !text.saw_datetime);
        assert_eq!(text.finish(), ColumnKind::String);
    }

    #[test]
    fn year_first_slash_dates_share_exact_utc_nanoseconds_with_iso_forms() {
        let precise = parse_datetime_nanos("2026-11-14T03:04:05.123456789Z").unwrap();
        for text in [
            "2026/11/14T03:04:05.123456789Z",
            "2026/11/14 03:04:05.123456789",
            "2026-11-14   03:04:05.123456789",
            "2026/11/14T12:04:05.123456789+09:00",
            "2026/11/14 12:04:05.123456789+09:00",
            "2026-11-14 12:04:05.123456789+09:00",
        ] {
            assert_eq!(parse_datetime_nanos(text), Some(precise), "{text}");
        }
        assert_eq!(
            parse_datetime_nanos("2026/11/14"),
            parse_datetime_nanos("2026-11-14T00:00:00Z")
        );
        assert_eq!(
            classify_text("2026/11/14 03:04:05.123456789"),
            Some(ColumnKind::Datetime)
        );
        assert_eq!(precise % 1_000_000_000, 123_456_789);
    }

    #[test]
    fn datetime_whitespace_keeps_exact_nanos_with_explicit_or_omitted_zones() {
        let precise = parse_datetime_nanos("2026-11-14T03:04:05.123456789Z").unwrap();
        for date in ["2026-11-14", "2026/11/14"] {
            for separator in [
                "   ", "\t", "\n", "\r\n", "\u{000b}", "\u{000c}", " \t\r\n ", "\u{0085}",
                "\u{2002}",
            ] {
                let text = format!("{date}{separator}03:04:05.123456789");
                assert_eq!(parse_datetime_nanos(&text), Some(precise), "{text:?}");
            }
        }
        assert_eq!(
            parse_datetime_nanos("2026-11-14   12:04:05.123456789+09:00"),
            Some(precise)
        );
        assert_eq!(
            parse_datetime_nanos("2026/11/14\t03:04:05Z"),
            parse_datetime_nanos("2026-11-14T03:04:05Z")
        );
        assert_eq!(parse_datetime_nanos("2026-11-14\u{feff}03:04:05"), None);
    }

    #[test]
    fn slash_aliases_do_not_guess_ambiguous_or_invalid_dates_and_epochs() {
        for text in [
            "11/14/2026",
            "14/11/2026",
            "2026/0/14",
            "2026/13/14",
            "2026/02/30",
            "1700000000",
            "2026/11/14/path",
        ] {
            assert_eq!(parse_datetime_nanos(text), None, "{text}");
        }
    }
}
