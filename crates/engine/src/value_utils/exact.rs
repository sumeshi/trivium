//! Exact keys preserve cell types, absent values, and list structure.
use super::{analysis_value, bounded_text::present_text, CellColumns};
use crate::{error::AppError, models::CellKind};
use polars::prelude::AnyValue;
use serde_json::Value;

impl CellColumns<'_> {
    pub(crate) fn row_key(
        &self,
        row: usize,
        key: &mut Vec<u8>,
        limit: usize,
        limit_error: fn() -> AppError,
        mut values: Option<&mut Vec<(Value, CellKind)>>,
    ) -> Result<(), AppError> {
        key.clear();
        self.visit_row(row, |_, value, kind, _| {
            let text = append_cell(key, value, kind, limit).map_err(|_| limit_error())?;
            if let Some(values) = values.as_mut() {
                values.push((analysis_value(value, &text), kind));
            }
            Ok(())
        })
    }
}

// Length-frame every cell, including list elements. A native list stores child
// frames, while JSON arrays stored as text keep their original spelling.
fn append_cell<'a>(
    key: &mut Vec<u8>,
    value: &'a AnyValue<'_>,
    kind: CellKind,
    limit: usize,
) -> Result<std::borrow::Cow<'a, str>, ()> {
    let tag = match value {
        AnyValue::List(_) => "list",
        _ if kind == CellKind::String => "",
        _ => kind.as_str(),
    };
    let header = tag.len() + 1 + size_of::<u32>();
    let available = limit
        .saturating_sub(key.len())
        .checked_sub(header)
        .ok_or(())?;
    let text = if matches!(value, AnyValue::List(_)) {
        std::borrow::Cow::Borrowed("")
    } else {
        present_text(value, available)?.unwrap_or_default()
    };
    key.try_reserve_exact(header + text.len()).map_err(|_| ())?;
    key.extend_from_slice(tag.as_bytes());
    key.push(0);
    let length = key.len();
    key.extend_from_slice(&[0; size_of::<u32>()]);
    let start = key.len();
    if let AnyValue::List(series) = value {
        for element in series.iter() {
            append_cell(key, &element, super::anyvalue_kind(&element), limit)?;
        }
    } else {
        key.extend_from_slice(text.as_bytes());
    }
    let bytes = u32::try_from(key.len() - start).map_err(|_| ())?;
    key[length..start].copy_from_slice(&bytes.to_be_bytes());
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use polars::prelude::{NamedFrom, Series};

    fn list_key(value: &AnyValue<'_>) -> Vec<u8> {
        let mut bytes = Vec::new();
        append_cell(&mut bytes, value, CellKind::Array, 1024).unwrap();
        bytes
    }

    fn int_list(values: &[Option<i32>]) -> AnyValue<'static> {
        AnyValue::List(Series::new("values".into(), values))
    }

    #[test]
    fn list_keys_preserve_structure_types_and_nulls() {
        let pairs = [
            (int_list(&[Some(1), None]), int_list(&[Some(1)])),
            (
                AnyValue::List(Series::new("values".into(), &["a,b"])),
                AnyValue::List(Series::new("values".into(), &["a", "b"])),
            ),
            (
                AnyValue::List(Series::new("values".into(), &["1"])),
                AnyValue::List(Series::new("values".into(), &[1i32])),
            ),
            (
                AnyValue::List(Series::new("values".into(), &[] as &[i32])),
                int_list(&[None]),
            ),
        ];
        for (left, right) in pairs {
            assert_ne!(list_key(&left), list_key(&right));
        }
    }
}
