use serde_json::Value;
use std::{borrow::Cow, collections::HashMap};

use super::{lookup, EvalError, PreparedNode};
use crate::{
    condition::model::FormatCondition,
    error::AppError,
    formats::{CompiledFormat, JsonSelection, PrimitiveSink},
    models::ColumnMeta,
};

#[derive(Debug)]
pub struct PreparedFormat {
    pub(super) columns: Vec<String>,
    matcher: CompiledFormat,
    equals: Option<String>,
    negated: bool,
    json: Option<JsonSelection>,
}

impl PreparedFormat {
    pub(super) fn new(condition: &FormatCondition) -> Result<Self, EvalError> {
        if condition.columns.is_empty()
            || condition
                .columns
                .iter()
                .any(|column| column.trim().is_empty())
        {
            return Err(EvalError {
                message: "A format condition needs at least one source column.".into(),
            });
        }
        let matcher = CompiledFormat::new(&condition.format).map_err(|error| EvalError {
            message: error.to_string(),
        })?;
        Ok(Self {
            columns: condition.columns.clone(),
            matcher,
            equals: condition.equals.clone(),
            negated: condition.negated,
            json: None,
        })
    }

    pub(super) fn eval(&self, row: &HashMap<String, Value>) -> bool {
        let values: Vec<_> = self
            .columns
            .iter()
            .map(|column| {
                lookup(row, column).and_then(|value| match value {
                    Value::Null => None,
                    Value::String(text) => Some(Cow::Borrowed(text.as_str())),
                    other => Some(Cow::Owned(other.to_string())),
                })
            })
            .collect();
        self.eval_cells(values.iter().map(|value| value.as_deref()))
    }

    pub(super) fn eval_cells<'a>(&self, cells: impl Iterator<Item = Option<&'a str>>) -> bool {
        let matched = cells
            .flatten()
            .any(|cell| self.matcher.has_match(cell, self.equals.as_deref()));
        matched ^ self.negated
    }

    pub(super) fn eval_cells_with_check<'a>(
        &self,
        cells: impl Iterator<Item = Option<&'a str>>,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<bool, AppError> {
        for cell in cells.flatten() {
            if self
                .matcher
                .has_match_with_check(cell, self.equals.as_deref(), check)?
            {
                return Ok(!self.negated);
            }
        }
        Ok(self.negated)
    }

    pub(super) fn reads_json(&self) -> bool {
        self.json.is_some()
    }

    pub(super) fn eval_json(
        &self,
        original: Option<(&str, usize)>,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<bool, AppError> {
        let (text, row) = original.ok_or_else(|| {
            AppError::Message(
                "JSON format filters require stored original records. Reimport this project."
                    .into(),
            )
        })?;
        let selection = self.json.as_ref().expect("prepared JSON format");
        selection
            .scan(
                text,
                row,
                &mut Match {
                    condition: self,
                    check,
                },
            )
            .map(|matched| matched ^ self.negated)
    }
}

impl PreparedNode {
    pub(crate) fn prepare_json_formats(
        &mut self,
        meta: &[ColumnMeta],
        ordinary_columns: &mut Vec<String>,
    ) -> Result<bool, AppError> {
        match self {
            Self::Format(format) => {
                let mut selection = JsonSelection::default();
                for column in &format.columns {
                    let source = meta
                        .iter()
                        .find(|candidate| candidate.id.eq_ignore_ascii_case(column))
                        .ok_or_else(|| AppError::Message(format!("Unknown column: {column}")))?;
                    selection.add_source(&source.source)?;
                }
                format.json = Some(selection);
                Ok(true)
            }
            Self::Condition(condition) => {
                if !condition.column.is_empty() {
                    ordinary_columns.push(condition.column.clone());
                }
                Ok(false)
            }
            Self::Group(group) => {
                let mut uses_json = false;
                for child in &mut group.children {
                    uses_json |= child.prepare_json_formats(meta, ordinary_columns)?;
                }
                Ok(uses_json)
            }
            Self::Tag(_) => Ok(false),
        }
    }
}

struct Match<'a, F> {
    condition: &'a PreparedFormat,
    check: &'a mut F,
}

impl<F: FnMut() -> Result<(), AppError>> PrimitiveSink for Match<'_, F> {
    fn check(&mut self) -> Result<(), AppError> {
        (self.check)()
    }

    fn visit(&mut self, text: &str, _transient: usize) -> Result<bool, AppError> {
        self.condition.matcher.has_match_with_check(
            text,
            self.condition.equals.as_deref(),
            self.check,
        )
    }
}
