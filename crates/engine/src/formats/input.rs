//! Pattern filters and extraction consume the same source values.
use std::collections::HashSet;

use polars::prelude::{BinaryChunked, DataFrame, StringChunked};

use super::{json::JsonSelection, PrimitiveSink};
use crate::{
    analysis::group_time::GroupGranularity,
    error::AppError,
    models::{ColumnOrigin, ProjectMeta},
    project_io::{INTERNAL_JSON_TYPES, INTERNAL_ORIGINAL},
    value_utils::json_kind,
};

#[derive(Default, Debug)]
pub(crate) struct FormatInput {
    original: Option<JsonSelection>,
    fields: Vec<(usize, Option<String>)>,
}

impl FormatInput {
    pub fn prepare(meta: &ProjectMeta, columns: &mut Vec<String>) -> Result<Self, AppError> {
        let mut input = Self::default();
        if meta.is_json() {
            let mut selection = JsonSelection::default();
            for id in columns.drain(..) {
                selection.add_source(&meta.require_column(&id)?.source)?;
            }
            input.original = Some(selection);
            return Ok(input);
        }

        for id in columns.iter_mut() {
            id.make_ascii_lowercase();
        }
        // An exact child is already in the selected parent. Calendar buckets
        // are distinct values, even when the original timestamp is also present.
        if let Some(parents) = &meta.json_parents {
            let selected: HashSet<_> = columns.iter().map(String::as_str).collect();
            let mut covered = HashSet::new();
            for parent in parents.iter().rev() {
                if selected.contains(parent.id.as_str()) || covered.contains(&parent.id) {
                    covered.extend(parent.children.iter());
                }
            }
            columns.retain(|id| !covered.contains(id) || meta.column(id).is_some_and(|c| {
                matches!(&c.origin, Some(ColumnOrigin::Group { granularity, .. }) if *granularity != GroupGranularity::Exact)
            }));
        }
        for id in columns {
            let column = meta.require_column(id)?;
            input.fields.push((
                column.order,
                column.group_missing_label().map(str::to_owned),
            ));
        }
        Ok(input)
    }

    pub fn scan_record(
        &self,
        row: FormatRow<'_>,
        sink: &mut impl PrimitiveSink,
    ) -> Result<Option<bool>, AppError> {
        let Some(selection) = &self.original else {
            return Ok(None);
        };
        let FormatRow::Record(text, index) = row else {
            return Err(AppError::Message(
                "JSON format matching requires the original record.".into(),
            ));
        };
        selection.scan(text, index, sink).map(Some)
    }

    pub fn scan_cell(
        &self,
        index: usize,
        text: &str,
        transient: usize,
        row: FormatRow<'_>,
        sink: &mut impl PrimitiveSink,
    ) -> Result<bool, AppError> {
        if let Some((order, missing)) = self.fields.get(index) {
            if missing.as_deref() == Some(text) {
                return Ok(false);
            }
            if let FormatRow::Types(types, index) = row {
                let kind = *types
                    .get(*order)
                    .ok_or_else(|| AppError::Message("Invalid JSON type information.".into()))?;
                if json_kind::has_children(kind)
                    || (kind == json_kind::LITERAL && text.starts_with(['[', '{']))
                {
                    return JsonSelection::WHOLE.scan(text, index, sink);
                }
            }
        }
        sink.visit(text, transient)
    }
}

#[derive(Default, Clone, Copy)]
pub(crate) enum FormatRow<'a> {
    #[default]
    Text,
    Record(&'a str, usize),
    Types(&'a [u8], usize),
}

pub(crate) enum FormatRows<'a> {
    Text,
    Records(&'a StringChunked),
    Types(&'a BinaryChunked),
}

impl<'a> FormatRows<'a> {
    pub fn column(meta: &ProjectMeta) -> Option<&'static str> {
        if meta.is_json() {
            Some(INTERNAL_ORIGINAL)
        } else {
            json_kind::column(meta)
        }
    }

    pub fn bind(frame: &'a DataFrame, column: Option<&str>) -> Result<Self, AppError> {
        let Some(name) = column else {
            return Ok(Self::Text);
        };
        let data = frame.column(name).map_err(anyhow::Error::from)?;
        if name == INTERNAL_JSON_TYPES {
            Ok(Self::Types(data.binary().map_err(anyhow::Error::from)?))
        } else {
            Ok(Self::Records(data.str().map_err(anyhow::Error::from)?))
        }
    }

    pub fn row(&self, local: usize, index: usize) -> Result<FormatRow<'a>, AppError> {
        match self {
            Self::Text => Ok(FormatRow::Text),
            Self::Records(records) => records
                .get(local)
                .map(|text| FormatRow::Record(text, index))
                .ok_or_else(|| {
                    AppError::Message(format!(
                        "Missing original JSON record at row {}.",
                        index + 1
                    ))
                }),
            Self::Types(types) => types
                .get(local)
                .map(|types| FormatRow::Types(types, index))
                .ok_or_else(|| AppError::Message("Invalid JSON type information.".into())),
        }
    }
}
