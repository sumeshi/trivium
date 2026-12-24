use std::{collections::HashMap, fmt};

use serde::de::{Deserializer as _, SeqAccess, Visitor};
use serde_json::{value::RawValue, Value};

use super::{ImportPreview, MAX_COLUMNS, MAX_ROWS};
use crate::{
    error::AppError,
    import::{
        array_object, blank_json_line,
        jsonl::{retain_columns, JsonColumnPaths},
        options::ImportOptions,
        parse_json_value, value_to_cell, visit_fields,
    },
    jobs::JobContext,
};

pub(super) fn lines(
    text: &str,
    complete: bool,
    options: &ImportOptions,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut values = Vec::new();
    for (index, line) in text.split_inclusive('\n').enumerate() {
        job.check_cancelled()?;
        if !complete && !line.ends_with('\n') {
            break;
        }
        if blank_json_line(line) {
            continue;
        }
        if values.len() == MAX_ROWS {
            preview.truncated = true;
            break;
        }
        let number = index + 1;
        match parse_json_value(line.as_bytes()) {
            Ok(value) if value.is_object() => values.push((number, value)),
            _ => {
                preview.stop(format!("Invalid JSON object on JSONL line {number}."));
                break;
            }
        }
    }
    display(values, options, preview, job)
}

struct Array<'a> {
    values: &'a mut Vec<(usize, Value)>,
    job: &'a JobContext,
}

impl<'de> Visitor<'de> for Array<'_> {
    type Value = ();
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("an array of JSON objects")
    }
    fn visit_seq<A>(self, mut sequence: A) -> Result<(), A::Error>
    where
        A: SeqAccess<'de>,
    {
        while self.values.len() < MAX_ROWS {
            self.job
                .check_cancelled()
                .map_err(serde::de::Error::custom)?;
            let Some(raw) = sequence.next_element::<&RawValue>()? else {
                break;
            };
            let index = self.values.len();
            let value = array_object(raw, index, self.job).map_err(|reason| {
                serde::de::Error::custom(format!("JSON element {}. {reason}", index + 1))
            })?;
            self.values.push((index + 1, value));
        }
        Ok(())
    }
}

pub(super) fn preview(
    text: &str,
    options: &ImportOptions,
    complete: bool,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut values = Vec::new();
    let parsed = if text.trim_start().starts_with('[') {
        let mut parser = serde_json::Deserializer::from_str(text);
        parser
            .deserialize_seq(Array {
                values: &mut values,
                job,
            })
            .and_then(|()| parser.end())
    } else {
        parse_json_value(text.as_bytes()).map(|value| {
            if value.is_object() {
                values.push((1, value));
            } else {
                preview.stop("Expected a JSON object or an array of objects.");
            }
        })
    };
    job.check_cancelled()?;
    if let Err(error) = parsed {
        if values.len() == MAX_ROWS || (!complete && error.is_eof()) {
            preview.truncated = true;
        } else {
            preview.stop(error);
        }
    }
    display(values, options, preview, job)
}

fn display(
    values: Vec<(usize, Value)>,
    options: &ImportOptions,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut pointers = Vec::new();
    let mut paths = JsonColumnPaths::default();
    for (record, value) in &values {
        job.check_cancelled()?;
        paths.collect(value, *record, |pointer, _| {
            pointers.push(pointer.to_owned());
        })?;
    }
    if preview.columns_only {
        preview.column_sources = pointers;
        return Ok(());
    }
    let selected = options.selected_indices(&pointers, String::as_str)?;
    preview.truncated |= selected.len() > MAX_COLUMNS;
    preview.columns = selected
        .iter()
        .take(MAX_COLUMNS)
        .map(|&index| &pointers[index])
        .map(|pointer| preview.clip(pointer.strip_prefix('/').unwrap_or(pointer), 80))
        .collect();
    let columns: HashMap<_, _> = selected
        .into_iter()
        .enumerate()
        .map(|(index, position)| (pointers[position].clone(), index))
        .collect();
    preview.column_sources = pointers;
    for (_, mut value) in values {
        if !options.excluded_columns.is_empty() {
            retain_columns(&mut value, &columns);
        }
        let mut row = vec![None; preview.columns.len()];
        let mut present = vec![false; row.len()];
        let mut quoted = Vec::new();
        // Use the importer's object-field traversal. Arrays occupy a single cell.
        visit_fields(&value, |pointer, field| {
            if let Some(&index) = columns.get(pointer).filter(|&&index| index < row.len()) {
                row[index] = value_to_cell(field);
                present[index] = true;
                if field
                    .as_str()
                    .is_some_and(crate::value_utils::json_kind::quote_string)
                {
                    quoted.push(index);
                }
            }
            Ok(())
        })?;
        if !preview.add_row(row) {
            break;
        }
        let row_index = preview.rows.len() - 1;
        if !quoted.is_empty() {
            quoted.sort_unstable();
            preview.quoted_columns.insert(row_index, quoted);
        }
        let missing: Vec<_> = (0..present.len()).filter(|&i| !present[i]).collect();
        if !missing.is_empty() {
            preview.missing_columns.insert(row_index, missing);
        }
    }
    Ok(())
}
