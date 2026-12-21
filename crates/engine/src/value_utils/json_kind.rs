//! Type tags for projected JSON cells and their derived CSV columns.
use anyhow::{Context, Result};
use polars::prelude::{AnyValue, DataFrame};
use serde_json::Value;

use super::{decode_json_path, original_json_field, original_record_at};
use crate::{
    models::{CellKind, ColumnMeta, ProjectMeta},
    project_io::{INTERNAL_JSON_TYPES, INTERNAL_ORIGINAL, JSON_TYPES_VERSION},
};

pub const MISSING: u8 = 0;
pub const CSV: u8 = 1;
pub const LITERAL: u8 = 2;
pub const STRING: u8 = 3;
pub const PARENT: u8 = 4;

pub fn has_children(kind: u8) -> bool {
    kind == PARENT
}

pub fn of(value: &Value) -> u8 {
    match value {
        Value::String(_) => STRING,
        Value::Object(map) if !map.is_empty() => PARENT,
        _ => LITERAL,
    }
}

pub(crate) fn literal_kind(text: &str) -> Option<CellKind> {
    match text {
        "true" | "false" => Some(CellKind::Bool),
        "null" => Some(CellKind::Null),
        _ => match (text.as_bytes().first()?, text.as_bytes().last()?) {
            (b'[', b']') | (b'{', b'}') => {
                serde_json::from_str::<serde::de::IgnoredAny>(text).ok()?;
                Some(if text.starts_with('[') {
                    CellKind::Array
                } else {
                    CellKind::Object
                })
            }
            (b'-' | b'0'..=b'9', b'0'..=b'9') => {
                text.parse::<serde_json::Number>().ok()?;
                Some(number_kind(text))
            }
            _ => None,
        },
    }
}

pub fn quote_string(text: &str) -> bool {
    text.starts_with('"') || text == "—" || literal_kind(text).is_some()
}

pub fn value_kind(kind: Option<CellKind>, text: &str) -> Option<CellKind> {
    kind.filter(|kind| *kind != CellKind::String || quote_string(text))
}

pub fn column(meta: &ProjectMeta) -> Option<&'static str> {
    if meta.storage_version >= JSON_TYPES_VERSION {
        Some(INTERNAL_JSON_TYPES)
    } else {
        meta.is_json().then_some(INTERNAL_ORIGINAL)
    }
}

pub fn typed_width(meta: &ProjectMeta) -> Option<usize> {
    (column(meta) == Some(INTERNAL_JSON_TYPES)).then_some(meta.columns.len())
}

pub(super) fn number_kind(text: &str) -> CellKind {
    if text.contains(['.', 'e', 'E']) {
        CellKind::Float
    } else {
        CellKind::Int
    }
}

pub(crate) fn cell_kind(tag: u8, value: &AnyValue) -> Result<CellKind> {
    Ok(match tag {
        CSV => super::anyvalue_kind(value),
        MISSING => CellKind::Missing,
        STRING => CellKind::String,
        PARENT => CellKind::Object,
        // Only a known JSON literal can be classified by its spelling.
        LITERAL => match super::anyvalue_text(value).as_deref() {
            None => CellKind::Null,
            Some("true" | "false") => CellKind::Bool,
            Some(text) if text.starts_with('[') => CellKind::Array,
            Some(text) if text.starts_with('{') => CellKind::Object,
            Some(text) => number_kind(text),
        },
        _ => anyhow::bail!("Invalid JSON type information"),
    })
}

pub fn stored(frame: &DataFrame, row: usize, width: usize) -> Result<&[u8]> {
    frame
        .column(INTERNAL_JSON_TYPES)?
        .binary()?
        .get(row)
        .filter(|types| types.len() == width)
        .context("Invalid JSON type information")
}

pub enum Row<'a> {
    Csv,
    Tags(&'a [u8]),
    Original(Value),
}

impl<'a> Row<'a> {
    pub fn read(meta: &ProjectMeta, frame: &'a DataFrame, row: usize) -> Result<Self> {
        match column(meta) {
            Some(INTERNAL_JSON_TYPES) => Ok(Self::Tags(stored(frame, row, meta.columns.len())?)),
            Some(_) => {
                let originals = frame.column(INTERNAL_ORIGINAL)?.as_materialized_series();
                let record = original_record_at(Some(originals), row)
                    .context("Cannot read original JSON record")?;
                Ok(Self::Original(record))
            }
            None => Ok(Self::Csv),
        }
    }

    pub fn get(&self, field: &ColumnMeta) -> u8 {
        match self {
            Self::Csv => CSV,
            Self::Tags(tags) => tags[field.order],
            Self::Original(record) => {
                let path = decode_json_path(&field.source);
                original_json_field(Some(record), path.as_deref()).map_or(MISSING, of)
            }
        }
    }
}
