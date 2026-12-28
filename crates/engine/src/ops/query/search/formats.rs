use std::collections::HashSet;

use super::{resolve_column, PreparedQuery};
use crate::{
    condition::eval::RowSource,
    error::AppError,
    formats::{FormatRows, FormatSource},
    models::{ColumnMeta, ProjectMeta},
    value_utils::{json_kind, CellColumns},
};
use polars::prelude::DataFrame;

#[derive(Default)]
pub(super) struct SourceInputs {
    fields: Vec<ColumnMeta>,
    format: Option<&'static str>,
    types: Option<&'static str>,
    typed_width: Option<usize>,
}

impl SourceInputs {
    pub(super) fn project(&self, columns: &mut Vec<String>) {
        columns.extend(self.format.map(str::to_owned));
        columns.extend(
            self.types
                .filter(|name| Some(*name) != self.format)
                .map(str::to_owned),
        );
    }

    pub(super) fn bind<'a>(&'a self, df: &'a DataFrame) -> Result<SourceBatch<'a>, AppError> {
        Ok(SourceBatch {
            formats: FormatRows::bind(df, self.format)?,
            columns: (!self.fields.is_empty())
                .then(|| CellColumns::with_types(df, &self.fields, self.typed_width))
                .transpose()?,
            kinds: Vec::with_capacity(self.fields.len()),
        })
    }
}

pub(super) struct SourceBatch<'a> {
    formats: FormatRows<'a>,
    columns: Option<CellColumns<'a>>,
    kinds: Vec<&'static str>,
}

impl SourceBatch<'_> {
    pub(super) fn row(&mut self, row: usize, index: usize) -> Result<RowSource<'_>, AppError> {
        if let Some(columns) = &self.columns {
            columns.row_kinds(row, &mut self.kinds)?;
        }
        Ok(RowSource {
            format: self.formats.row(row, index)?,
            kinds: &self.kinds,
        })
    }
}

impl PreparedQuery {
    pub(in crate::ops::query) fn configure_project_formats(
        &mut self,
        meta: &ProjectMeta,
        columns: &[String],
    ) -> Result<(), AppError> {
        let Some(node) = &mut self.node else {
            return Ok(());
        };
        if meta.datetime_formats.is_some() {
            node.configure_datetime_formats(&|column| {
                meta.datetime_format(resolve_column(columns, column)?)
            })?;
        }
        let source = FormatSource::new(meta, self.required_columns.len());
        if node.prepare_inputs(source, &mut self.inputs.fields)? {
            self.inputs.format = source.column;
            // Original records replace JSON paths. Grouped parents can
            // also cover requested descendants.
            let needed: HashSet<_> = node
                .columns()
                .into_iter()
                .map(str::to_ascii_lowercase)
                .collect();
            self.required_columns.retain(|id| needed.contains(id));
        }
        if !self.inputs.fields.is_empty() {
            self.inputs.types = json_kind::column(meta);
            self.inputs.typed_width = json_kind::typed_width(meta);
        }
        Ok(())
    }
}
