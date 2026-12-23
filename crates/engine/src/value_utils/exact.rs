//! Exact keys preserve cell types, absent values, and list structure.
use super::{analysis_value, bounded_text::present_text, CellColumns};
use crate::{error::AppError, models::CellKind};
use polars::prelude::AnyValue;
use serde_json::Value;

const LIST_PAYLOAD_TAG: u8 = 1;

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
            let available = limit.saturating_sub(key.len());
            let tag = if kind == CellKind::String {
                ""
            } else {
                kind.as_str()
            };
            let header = tag.len() + 1 + size_of::<u32>();
            if header > available {
                return Err(limit_error());
            }
            let payload_limit = available - header;
            if matches!(value, AnyValue::List(_)) {
                let payload =
                    encode_list_payload(value, payload_limit).map_err(|_| limit_error())?;
                write_key_cell(key, tag, &payload, available, limit_error)?;
                if let Some(values) = values.as_mut() {
                    // Lists ignore the display text; their representative JSON keeps structure.
                    values.push((analysis_value(value, ""), kind));
                }
            } else {
                let text = present_text(value, payload_limit)
                    .map_err(|_| limit_error())?
                    .unwrap_or_default();
                write_key_cell(key, tag, text.as_bytes(), available, limit_error)?;
                if let Some(values) = values.as_mut() {
                    values.push((analysis_value(value, &text), kind));
                }
            }
            Ok(())
        })
    }
}

fn write_key_cell(
    key: &mut Vec<u8>,
    tag: &str,
    payload: &[u8],
    available: usize,
    limit_error: fn() -> AppError,
) -> Result<(), AppError> {
    let payload_len = u32::try_from(payload.len()).map_err(|_| limit_error())?;
    let bytes = (tag.len() + 1 + size_of::<u32>()).saturating_add(payload.len());
    if bytes > available {
        return Err(limit_error());
    }
    // Type names are fixed. Length framing keeps arbitrary cell contents unambiguous.
    key.try_reserve_exact(bytes).map_err(|_| limit_error())?;
    key.extend_from_slice(tag.as_bytes());
    key.push(0);
    key.extend_from_slice(&payload_len.to_be_bytes());
    key.extend_from_slice(payload);
    Ok(())
}

fn encode_list_payload(value: &AnyValue<'_>, limit: usize) -> Result<Vec<u8>, ()> {
    let mut output = KeyBytes::new(limit);
    output.write(&[LIST_PAYLOAD_TAG])?;
    append_list(value, &mut output)?;
    Ok(output.bytes)
}

fn append_list(value: &AnyValue<'_>, output: &mut KeyBytes) -> Result<(), ()> {
    let AnyValue::List(series) = value else {
        return Err(());
    };
    output.write_u32(series.len())?;
    for element in series.iter() {
        let kind = super::anyvalue_kind(&element);
        output.write(&[kind_code(kind)])?;
        if matches!(element, AnyValue::List(_)) {
            let length_offset = output.bytes.len();
            output.write(&[0; size_of::<u32>()])?;
            let start = output.bytes.len();
            append_list(&element, output)?;
            let length = output.bytes.len() - start;
            output.patch_u32(length_offset, length)?;
        } else {
            let remaining = output.limit.saturating_sub(output.bytes.len());
            if remaining < size_of::<u32>() {
                return Err(());
            }
            let text = present_text(&element, remaining - size_of::<u32>())?;
            let bytes = text.as_deref().unwrap_or_default().as_bytes();
            output.write_u32(bytes.len())?;
            output.write(bytes)?;
        }
    }
    Ok(())
}

fn kind_code(kind: CellKind) -> u8 {
    match kind {
        CellKind::Array => 0,
        CellKind::Bool => 1,
        CellKind::Float => 2,
        CellKind::Int => 3,
        CellKind::Missing => 4,
        CellKind::Null => 5,
        CellKind::Object => 6,
        CellKind::String => 7,
    }
}

struct KeyBytes {
    bytes: Vec<u8>,
    limit: usize,
}

impl KeyBytes {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
        }
    }

    fn write(&mut self, data: &[u8]) -> Result<(), ()> {
        if data.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(());
        }
        self.bytes.try_reserve(data.len()).map_err(|_| ())?;
        self.bytes.extend_from_slice(data);
        Ok(())
    }

    fn write_u32(&mut self, value: usize) -> Result<(), ()> {
        let value = u32::try_from(value).map_err(|_| ())?;
        self.write(&value.to_be_bytes())
    }

    fn patch_u32(&mut self, offset: usize, value: usize) -> Result<(), ()> {
        let value = u32::try_from(value).map_err(|_| ())?;
        self.bytes[offset..offset + size_of::<u32>()].copy_from_slice(&value.to_be_bytes());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::import::columns::identify;
    use polars::prelude::{DataFrame, NamedFrom, Series};

    fn limit_error() -> AppError {
        AppError::Message("key limit".into())
    }

    fn list_key(value: &AnyValue<'_>) -> Vec<u8> {
        encode_list_payload(value, 1024).unwrap()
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

    #[test]
    fn missing_and_null_keys_are_distinct() {
        let meta = identify(&["/key".to_string()], true);
        let frame = DataFrame::new_infer_height(vec![
            Series::new(meta[0].id.clone().into(), &[None::<&str>, None::<&str>]).into(),
            Series::new(
                crate::project_io::INTERNAL_ORIGINAL.into(),
                [r#"{}"#, r#"{"key":null}"#],
            )
            .into(),
        ])
        .unwrap();
        let columns = CellColumns::new(&frame, &meta);
        let mut missing = Vec::new();
        let mut null = Vec::new();
        columns
            .row_key(0, &mut missing, 1024, limit_error, None)
            .unwrap();
        columns
            .row_key(1, &mut null, 1024, limit_error, None)
            .unwrap();
        assert_ne!(missing, null);
        assert!(missing.starts_with(b"missing\0"));
        assert!(null.starts_with(b"null\0"));
    }
}
