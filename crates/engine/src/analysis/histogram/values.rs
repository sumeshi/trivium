use crate::{
    models::CellKind,
    number::parse_canonical_i128,
    value_utils::{anyvalue_to_search_string, json_kind},
};
use polars::prelude::{AnyValue, Series};

pub(super) fn int_point(series: &Series, idx: usize, tag: u8) -> Option<i128> {
    let value = series.get(idx).ok()?;
    if value.is_null() {
        return None;
    }
    if tag != json_kind::CSV && json_kind::cell_kind(tag, &value).ok()? != CellKind::Int {
        return None;
    }
    match value {
        AnyValue::Null => None,
        AnyValue::Int8(value) => Some(i128::from(value)),
        AnyValue::Int16(value) => Some(i128::from(value)),
        AnyValue::Int32(value) => Some(i128::from(value)),
        AnyValue::Int64(value) => Some(i128::from(value)),
        AnyValue::UInt8(value) => Some(i128::from(value)),
        AnyValue::UInt16(value) => Some(i128::from(value)),
        AnyValue::UInt32(value) => Some(i128::from(value)),
        AnyValue::UInt64(value) => Some(i128::from(value)),
        _ => canonical_i128(&value),
    }
}

fn canonical_i128(value: &AnyValue) -> Option<i128> {
    let text = anyvalue_to_search_string(value)?;
    parse_canonical_i128(text.trim())
}

pub(super) fn format_nanos(value: i128) -> String {
    let Ok(nanos) = i64::try_from(value) else {
        return value.to_string();
    };
    let seconds = nanos.div_euclid(1_000_000_000);
    let subsecond = nanos.rem_euclid(1_000_000_000) as u32;
    chrono::DateTime::from_timestamp(seconds, subsecond)
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string())
        .unwrap_or_else(|| value.to_string())
}
