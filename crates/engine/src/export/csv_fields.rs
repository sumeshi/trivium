use crate::{error::AppError, models::ColumnMeta, value_utils::json_kind};
use polars::prelude::{Column, DataFrame, NamedFrom, Series};
use std::borrow::Cow;

/// At the CSV boundary restore group labels and quote ambiguous JSON strings.
/// Plain CSV and original JSON exports keep their source text.
pub(super) fn export_column(
    frame: &DataFrame,
    field: &ColumnMeta,
    typed_width: Option<usize>,
) -> Result<Column, AppError> {
    let column = frame.column(&field.id).map_err(anyhow::Error::from)?;
    let marker = field.group_missing_label();
    if typed_width.is_none() && marker.is_none() {
        return Ok(column.clone());
    }
    let values = column.str().map_err(anyhow::Error::from)?;
    let mut output = Vec::with_capacity(frame.height());
    for (row, value) in values.iter().enumerate() {
        if let (Some(width), Some(text)) = (typed_width, value) {
            if json_kind::stored(frame, row, width)?[field.order] == json_kind::STRING
                && json_kind::quote_string(text)
            {
                output.push(Some(Cow::Owned(serde_json::to_string(text).unwrap())));
                continue;
            }
        }
        output.push(value.or(marker).map(Cow::Borrowed));
    }
    Ok(Series::new(column.name().clone(), output).into())
}

/// Recoverable CSV rows end early where trailing cells are absent. A present
/// empty string still occupies a field.
#[derive(Default)]
pub(crate) struct CsvRecord {
    fields: csv::StringRecord,
    last_present: usize,
    missing: usize,
}

#[derive(Default)]
pub(super) struct MissingFields {
    pub shortened: bool,
    pub converted_to_empty: bool,
}

impl CsvRecord {
    pub(crate) fn clear(&mut self) {
        self.fields.clear();
        self.last_present = 0;
        self.missing = 0;
    }

    pub(crate) fn push(&mut self, value: Option<&str>) {
        self.fields.push_field(value.unwrap_or_default());
        match value {
            Some(_) => self.last_present = self.fields.len(),
            None => self.missing += 1,
        }
    }

    pub(crate) fn finish(&mut self) -> &csv::StringRecord {
        // A zero-field row cannot be distinguished from an ignored blank line.
        if self.last_present > 0 {
            self.fields.truncate(self.last_present);
        }
        &self.fields
    }

    pub(super) fn missing_fields(&self) -> MissingFields {
        let omitted = if self.last_present > 0 {
            self.fields.len() - self.last_present
        } else {
            0
        };
        MissingFields {
            shortened: omitted > 0,
            converted_to_empty: self.missing > omitted,
        }
    }
}
