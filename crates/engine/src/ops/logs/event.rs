use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt::Write,
};

use anyhow::Context;
use polars::prelude::{Column, DataFrame, Series};
use serde_json::Value;

use super::LIMIT;
use crate::{
    error::AppError,
    import::visit_fields,
    models::{ColumnMeta, ProjectMeta},
    project_io::INTERNAL_ORIGINAL,
    value_utils::{anyvalue_text, json_kind, original_record_at},
};

pub(super) struct Fields<'a> {
    pub projection: Vec<String>,
    source: &'a ProjectMeta,
    columns: Vec<&'a ColumnMeta>,
    labels: Vec<String>,
    incomplete: HashSet<String>,
    paths: HashMap<&'a str, usize>,
}

impl<'a> Fields<'a> {
    pub fn new(
        source: &'a ProjectMeta,
        time: &ColumnMeta,
        ids: &[String],
    ) -> Result<Self, AppError> {
        let mut by_id: HashMap<_, _> = source
            .columns
            .iter()
            .map(|column| (column.id.as_str(), column))
            .collect();
        let columns = ids
            .iter()
            .map(|id| {
                by_id
                    .remove(id.as_str())
                    .ok_or_else(|| AppError::Message("Unknown or repeated event column.".into()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut projection = vec![time.id.clone()];
        let mut paths = HashMap::new();
        // In sparse logs even one byte per selected cell can exceed the entire JSON input.
        let sparse = source.source_size.is_some_and(|bytes| {
            bytes <= (source.total_records as u64).saturating_mul(ids.len() as u64)
        });
        let complete = by_id.keys().all(|id| *id == time.id);
        let wide = source.columns.len() > 64 && (complete || sparse);
        if !ids.is_empty() {
            if source.is_json() && (wide || json_kind::column(source) == Some(INTERNAL_ORIGINAL)) {
                projection.push(INTERNAL_ORIGINAL.to_owned());
                paths.extend(
                    columns
                        .iter()
                        .enumerate()
                        .map(|(i, c)| (c.source.as_str(), i)),
                );
            } else {
                projection.extend_from_slice(ids);
                projection.extend(json_kind::column(source).map(str::to_owned));
            }
        }
        Ok(Self {
            labels: event_labels(&source.columns, &columns),
            incomplete: source.incomplete_json_parents(ids),
            projection,
            source,
            columns,
            paths,
        })
    }

    pub fn bind(&'a self, frame: &'a DataFrame) -> Result<Cells<'a>, AppError> {
        let column = |id: &str| frame.column(id).context("Cannot read event column");
        let data = if self.paths.is_empty() {
            let fields = self
                .columns
                .iter()
                .map(|c| column(&c.id))
                .collect::<Result<_, _>>()?;
            Data::Columns(frame, fields)
        } else {
            Data::Records(column(INTERNAL_ORIGINAL)?.as_materialized_series())
        };
        Ok(Cells { fields: self, data })
    }
}

enum Data<'a> {
    Records(&'a Series),
    Columns(&'a DataFrame, Vec<&'a Column>),
}

pub(super) struct Cells<'a> {
    fields: &'a Fields<'a>,
    data: Data<'a>,
}

impl Cells<'_> {
    pub fn render(&self, row: usize, remaining: usize) -> Result<String, AppError> {
        let fields = self.fields;
        let mut event = String::new();
        let mut append = |index: usize, kind: u8, text: &str| -> Result<(), AppError> {
            if json_kind::has_children(kind)
                && fields.incomplete.contains(&fields.columns[index].id)
            {
                return Ok(());
            }
            let value = match kind {
                json_kind::STRING => event_text(text, true),
                json_kind::CSV => event_text(text, false),
                json_kind::MIXED | json_kind::MIXED_PARENT => Cow::Owned(format!(
                    "{} (mixed types)",
                    serde_json::to_string(text).unwrap()
                )),
                json_kind::LITERAL | json_kind::PARENT => Cow::Borrowed(text),
                _ => return Err(AppError::Message("Invalid JSON type information.".into())),
            };
            if !event.is_empty() {
                event.push_str("  ");
            }
            write!(event, "{}={value}", fields.labels[index]).unwrap();
            if event.len() > remaining {
                return Err(AppError::Message(LIMIT.message.into()));
            }
            Ok(())
        };
        match &self.data {
            Data::Records(originals) => {
                let record = original_record_at(Some(originals), row)
                    .context("Cannot read original JSON event")?;
                let mut present = Vec::new();
                visit_fields(&record, |path, value| {
                    if let Some(&index) = fields.paths.get(path) {
                        present.push((index, value));
                    }
                    Ok(())
                })?;
                present.sort_unstable_by_key(|&(index, _)| index);
                for (index, value) in present {
                    match value {
                        Value::String(text) => append(index, json_kind::STRING, text)?,
                        other => append(index, json_kind::of(other), &other.to_string())?,
                    }
                }
            }
            Data::Columns(frame, columns) if !columns.is_empty() => {
                let types = json_kind::Row::read(fields.source, frame, row)?;
                for (index, field) in columns.iter().enumerate() {
                    let kind = types.get(fields.columns[index]);
                    if kind == json_kind::MISSING {
                        continue;
                    }
                    let value = field.get(row).context("Cannot read event field")?;
                    match anyvalue_text(&value) {
                        Some(text) => append(index, kind, &text)?,
                        None => append(index, json_kind::LITERAL, "null")?,
                    }
                }
            }
            Data::Columns(_, _) => {}
        }
        Ok(event)
    }
}

fn event_labels(columns: &[ColumnMeta], fields: &[&ColumnMeta]) -> Vec<String> {
    let mut counts = HashMap::new();
    for column in columns {
        if !column.source.trim().is_empty() {
            *counts.entry(&column.label).or_insert(0) += 1;
        }
    }
    fields
        .iter()
        .map(|column| {
            let mut name = column.label.clone();
            let position = column.source_position.unwrap_or(column.order + 1);
            if column.source.trim().is_empty() {
                name = format!("column {position}");
                while counts.contains_key(&name) {
                    name.push_str(" (unnamed)");
                }
            } else if column.source_position.is_some() || counts[&name] > 1 {
                let suffix = format!(" (column {position})");
                while counts.contains_key(&name) {
                    name.push_str(&suffix);
                }
            }
            if name.contains('=') || needs_quotes(&name) {
                serde_json::to_string(&name).unwrap()
            } else {
                name
            }
        })
        .collect()
}

fn needs_quotes(text: &str) -> bool {
    text.is_empty()
        || text.starts_with('"')
        || text.trim() != text
        || text.contains("  ")
        || text.chars().any(char::is_control)
}

fn event_text(text: &str, json: bool) -> Cow<'_, str> {
    if needs_quotes(text)
        || matches!(text, "null" | "missing")
        || (json
            && (matches!(text, "true" | "false")
                || text.starts_with(['[', '{'])
                || (matches!(text.as_bytes().first(), Some(b'-' | b'0'..=b'9'))
                    && text.parse::<serde_json::Number>().is_ok())))
    {
        Cow::Owned(serde_json::to_string(text).unwrap())
    } else {
        Cow::Borrowed(text)
    }
}
