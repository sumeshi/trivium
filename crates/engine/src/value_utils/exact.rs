//! Exact keys use the same cell types and source text as Compare rows.
use super::{analysis_value, bounded_text::present_text, CellColumns};
use crate::{error::AppError, models::CellKind};
use serde_json::Value;

pub(crate) fn key_kind(kind: CellKind) -> CellKind {
    // Groups and key-based analyses have one bucket for absent values.
    if kind == CellKind::Missing {
        CellKind::Null
    } else {
        kind
    }
}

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
            let kind = key_kind(kind);
            let available = limit.saturating_sub(key.len());
            let text = present_text(value, available)
                .map_err(|_| limit_error())?
                .unwrap_or_default();
            let tag = if kind == CellKind::String {
                ""
            } else {
                kind.as_str()
            };
            let bytes = (tag.len() + 1 + size_of::<u32>()).saturating_add(text.len());
            if bytes > available {
                return Err(limit_error());
            }
            // Type names are fixed. Length framing keeps arbitrary cell contents unambiguous.
            key.try_reserve_exact(bytes).map_err(|_| limit_error())?;
            key.extend_from_slice(tag.as_bytes());
            key.push(0);
            key.extend_from_slice(&(text.len() as u32).to_be_bytes());
            key.extend_from_slice(text.as_bytes());
            if let Some(values) = values.as_mut() {
                values.push((analysis_value(value, &text), kind));
            }
            Ok(())
        })
    }
}
