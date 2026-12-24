//! Type tags for projected JSON cells and their derived CSV columns.
use anyhow::{bail, Context, Result};
use polars::prelude::{AnyValue, DataFrame};
use serde_json::Value;

use super::{decode_json_path, original_json_field, original_record_at};
use crate::{
    jobs::JobContext,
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

pub(crate) fn uses_original_records(meta: &ProjectMeta) -> bool {
    column(meta) == Some(INTERNAL_ORIGINAL)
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

/// Decode each legacy `__original` record once for a batch so every column can
/// derive its tags without parsing the JSON again.
pub(crate) fn decoded_originals(
    meta: &ProjectMeta,
    frame: &DataFrame,
    job: &JobContext,
) -> Result<Option<Vec<Value>>> {
    if column(meta) != Some(INTERNAL_ORIGINAL) {
        return Ok(None);
    }
    let originals = frame.column(INTERNAL_ORIGINAL)?.as_materialized_series();
    let mut records = Vec::with_capacity(frame.height());
    for row in 0..frame.height() {
        if row % 1024 == 0 {
            job.check_cancelled()?;
        }
        records.push(
            original_record_at(Some(originals), row).context("Cannot read original JSON record")?,
        );
    }
    Ok(Some(records))
}

pub(crate) fn tags_from_records(records: &[Value], field: &ColumnMeta) -> Vec<u8> {
    let path = decode_json_path(&field.source);
    records
        .iter()
        .map(|record| original_json_field(Some(record), path.as_deref()).map_or(MISSING, of))
        .collect()
}

/// Read JSON type tags for one projected column from a decoded batch.
/// Returns `None` when the project has no type tags (plain CSV).
pub(crate) fn frame_tags(
    meta: &ProjectMeta,
    frame: &DataFrame,
    field: &ColumnMeta,
    job: &JobContext,
) -> Result<Option<Vec<u8>>> {
    match column(meta) {
        None => Ok(None),
        Some(INTERNAL_JSON_TYPES) => stored_tag_column(frame, meta.columns.len(), field.order)?
            .context("Missing or invalid JSON type information")
            .map(Some),
        Some(_) => {
            let records = decoded_originals(meta, frame, job)?
                .context("Cannot read original JSON records")?;
            Ok(Some(tags_from_records(&records, field)))
        }
    }
}

/// Read stored JSON type tags when a batch carries the internal types column.
pub(crate) fn stored_tag_column(
    frame: &DataFrame,
    width: usize,
    order: usize,
) -> Result<Option<Vec<u8>>> {
    let Ok(column) = frame.column(INTERNAL_JSON_TYPES) else {
        return Ok(None);
    };
    let types = column.binary().context("Invalid JSON type information")?;
    if order >= width {
        bail!("Invalid JSON type information");
    }
    let mut tags = Vec::with_capacity(frame.height());
    for row in 0..frame.height() {
        let bytes = types.get(row).context("Invalid JSON type information")?;
        if bytes.len() != width {
            bail!("Invalid JSON type information");
        }
        tags.push(bytes[order]);
    }
    Ok(Some(tags))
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
