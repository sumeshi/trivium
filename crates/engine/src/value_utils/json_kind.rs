//! Type tags for projected JSON cells and their derived CSV columns.
use anyhow::{bail, Context, Result};
use polars::prelude::{AnyValue, BinaryChunked, DataFrame};
use serde_json::Value;

use crate::{
    models::{CellKind, ColumnMeta, ProjectMeta},
    project_io::INTERNAL_JSON_TYPES,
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
    meta.has_json_types.then_some(INTERNAL_JSON_TYPES)
}

pub fn typed_width(meta: &ProjectMeta) -> Option<usize> {
    meta.has_json_types.then_some(meta.columns.len())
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

#[derive(Clone, Copy)]
pub(crate) enum Types<'a> {
    Csv,
    Json(&'a BinaryChunked, usize),
}

impl<'a> Types<'a> {
    pub fn bind(frame: &'a DataFrame, width: Option<usize>) -> Result<Self> {
        match width {
            Some(width) => Ok(Self::Json(
                frame.column(INTERNAL_JSON_TYPES)?.binary()?,
                width,
            )),
            None => Ok(Self::Csv),
        }
    }

    pub fn row(self, index: usize) -> Result<Row<'a>> {
        match self {
            Self::Csv => Ok(Row::Csv),
            Self::Json(types, width) => Ok(Row::Tags(stored(types, index, width)?)),
        }
    }
}

fn stored(types: &BinaryChunked, row: usize, width: usize) -> Result<&[u8]> {
    types
        .get(row)
        .filter(|types| types.len() == width)
        .context("Invalid JSON type information")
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
        tags.push(stored(types, row, width)?[order]);
    }
    Ok(Some(tags))
}

pub enum Row<'a> {
    Csv,
    Tags(&'a [u8]),
}

impl Row<'_> {
    pub fn get(&self, field: &ColumnMeta) -> u8 {
        match self {
            Self::Csv => CSV,
            Self::Tags(tags) => tags[field.order],
        }
    }
}
