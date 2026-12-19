//! Type tags for projected JSON cells and their derived CSV columns.
use anyhow::{Context, Result};
use polars::prelude::{AnyValue, DataFrame};
use serde_json::Value;

use super::{decode_json_path, original_json_field, original_record_at};
use crate::{
    models::{ColumnMeta, ProjectMeta},
    project_io::{INTERNAL_JSON_TYPES, INTERNAL_ORIGINAL, JSON_TYPES_VERSION},
};

pub const MISSING: u8 = 0;
pub const CSV: u8 = 1;
pub const LITERAL: u8 = 2;
pub const STRING: u8 = 3;
pub const PARENT: u8 = 4;
pub const MIXED: u8 = 5;
pub const MIXED_PARENT: u8 = 6;

pub fn has_children(kind: u8) -> bool {
    matches!(kind, PARENT | MIXED_PARENT)
}

pub fn grouped(previous: u8, next: u8) -> u8 {
    match (previous, next) {
        (MISSING, kind) | (kind, MISSING) => kind,
        (a, b) if a == b => a,
        (a, b) if has_children(a) || has_children(b) => MIXED_PARENT,
        _ => MIXED,
    }
}

pub fn of(value: &Value) -> u8 {
    match value {
        Value::String(_) => STRING,
        Value::Object(map) if !map.is_empty() => PARENT,
        _ => LITERAL,
    }
}

pub fn column(meta: &ProjectMeta) -> Option<&'static str> {
    if meta.storage_version >= JSON_TYPES_VERSION {
        Some(INTERNAL_JSON_TYPES)
    } else {
        meta.is_json().then_some(INTERNAL_ORIGINAL)
    }
}

pub(super) fn number_kind(text: &str) -> &'static str {
    if text.contains(['.', 'e', 'E']) {
        "float"
    } else {
        "int"
    }
}

pub(super) fn cell_kind(tag: u8, value: &AnyValue) -> Result<&'static str> {
    Ok(match tag {
        CSV => super::anyvalue_kind(value),
        MISSING => "missing",
        STRING => "string",
        PARENT => "object",
        MIXED | MIXED_PARENT => "mixed",
        // Only a known JSON literal can be classified by its spelling.
        LITERAL => match super::anyvalue_text(value).as_deref() {
            None => "null",
            Some("true" | "false") => "bool",
            Some(text) if text.starts_with('[') => "array",
            Some(text) if text.starts_with('{') => "object",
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
