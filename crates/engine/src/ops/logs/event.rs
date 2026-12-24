use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt::Write,
};

use anyhow::Context;
use polars::prelude::{Column, DataFrame, Series};
use serde_json::Value;

use crate::{
    error::AppError,
    import::{record_limit::MAX_RECORD_BYTES, visit_fields},
    models::{ColumnMeta, ProjectMeta, RowTarget},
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
        let mut selected = HashSet::with_capacity(ids.len());
        let mut columns = Vec::with_capacity(ids.len());
        for id in ids {
            let field = source.require_column(id)?;
            // The timestamp is already the projection key and output column.
            // It still counts as selected for JSON parent completeness so a
            // parent containing the time child is not treated as partial.
            if field.id == time.id {
                selected.insert(field.id.as_str());
                continue;
            }
            if !selected.insert(field.id.as_str()) {
                return Err(AppError::Message("Repeated event column.".into()));
            }
            columns.push(field);
        }
        let mut projection = vec![time.id.clone()];
        let mut paths = HashMap::new();
        // In sparse logs even one byte per selected cell can exceed the entire JSON input.
        let sparse = source.source_size.is_some_and(|bytes| {
            bytes <= (source.total_records as u64).saturating_mul(columns.len() as u64)
        });
        let complete = columns.len() + 1 == source.columns.len();
        let wide = source.columns.len() > 64 && (complete || sparse);
        if !columns.is_empty() {
            if source.is_json() && (wide || json_kind::column(source) == Some(INTERNAL_ORIGINAL)) {
                projection.push(INTERNAL_ORIGINAL.to_owned());
                paths.extend(
                    columns
                        .iter()
                        .enumerate()
                        .map(|(i, c)| (c.source.as_str(), i)),
                );
            } else {
                projection.extend(columns.iter().map(|field| field.id.clone()));
                projection.extend(json_kind::column(source).map(str::to_owned));
            }
        }
        Ok(Self {
            labels: columns.iter().map(|c| event_label(&c.label)).collect(),
            incomplete: source.incomplete_json_parents(&selected),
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
    pub fn render(&self, row: usize) -> Result<String, AppError> {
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
                json_kind::LITERAL | json_kind::PARENT => Cow::Borrowed(text),
                _ => return Err(AppError::Message("Invalid JSON type information.".into())),
            };
            if !event.is_empty() {
                event.push_str("  ");
            }
            write!(event, "{}={value}", fields.labels[index]).unwrap();
            if event.len() > MAX_RECORD_BYTES {
                return Err(AppError::Message(
                    "One timeline event exceeds the record size limit. Choose fewer fields.".into(),
                ));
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

// Carry the source slot with its event through every merge pass, including equal timestamps.
pub(super) fn pack(event: String, target: RowTarget, source: u32) -> Vec<u8> {
    let mut bytes = event.into_bytes();
    bytes.extend_from_slice(&source.to_le_bytes());
    bytes.extend_from_slice(target.project_id.as_bytes());
    bytes.extend_from_slice(&target.row_index.to_le_bytes());
    bytes
}

pub(super) fn unpack(record: &[u8]) -> Result<(&[u8], RowTarget, u32), AppError> {
    let (body, row) = record.split_last_chunk().context("Missing event row")?;
    let (body, project) = body.split_last_chunk().context("Missing event source")?;
    let (event, source) = body.split_last_chunk().context("Missing event slot")?;
    Ok((
        event,
        RowTarget {
            project_id: uuid::Uuid::from_bytes(*project),
            row_index: usize::from_le_bytes(*row),
        },
        u32::from_le_bytes(*source),
    ))
}

fn event_label(name: &str) -> String {
    if name.contains('=') || needs_quotes(name) {
        serde_json::to_string(name).unwrap()
    } else {
        name.to_owned()
    }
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
        || (json && json_kind::literal_kind(text).is_some())
    {
        Cow::Owned(serde_json::to_string(text).unwrap())
    } else {
        Cow::Borrowed(text)
    }
}
