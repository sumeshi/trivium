use super::{EvalError, PreparedNode};
use crate::{
    condition::model::FormatCondition,
    error::AppError,
    formats::{CompiledFormat, FormatInput, FormatRow, PrimitiveSink},
    models::{ColumnMeta, ProjectMeta},
};

#[derive(Debug)]
pub struct PreparedFormat {
    pub(super) columns: Vec<String>,
    matcher: ValueMatcher,
    negated: bool,
    input: FormatInput,
}

#[derive(Debug)]
enum ValueMatcher {
    Pattern {
        format: Box<CompiledFormat>,
        equals: Option<String>,
    },
    Contains(String),
}

impl PreparedFormat {
    pub(crate) fn literal(columns: &[String], value: &str) -> Self {
        Self {
            columns: columns.to_vec(),
            matcher: ValueMatcher::Contains(super::fold_case(value).into_owned()),
            negated: false,
            input: FormatInput::default(),
        }
    }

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
        let format = CompiledFormat::new(&condition.format).map_err(|error| EvalError {
            message: error.to_string(),
        })?;
        Ok(Self {
            columns: condition.columns.clone(),
            matcher: ValueMatcher::Pattern {
                format: Box::new(format),
                equals: condition.equals.clone(),
            },
            negated: condition.negated,
            input: FormatInput::default(),
        })
    }

    pub(super) fn eval_cells<'a>(
        &self,
        cells: impl Iterator<Item = Option<&'a str>>,
        row: FormatRow<'_>,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<bool, AppError> {
        let mut sink = Match {
            condition: self,
            check,
        };
        if let Some(matched) = self.input.scan_record(row, &mut sink)? {
            return Ok(matched ^ self.negated);
        }
        for (index, cell) in cells.enumerate() {
            if let Some(text) = cell {
                if self.input.scan_cell(index, text, 0, row, &mut sink)? {
                    return Ok(!self.negated);
                }
            }
        }
        Ok(self.negated)
    }
}

impl PreparedNode {
    pub(crate) fn prepare_inputs(
        &mut self,
        meta: &ProjectMeta,
        kinds: &mut Vec<ColumnMeta>,
    ) -> Result<bool, AppError> {
        if meta.is_json() && matches!(self, Self::Group(_)) {
            self.simplify_json_string_match();
        }
        match self {
            Self::Format(format) => {
                format.input = FormatInput::prepare(meta, &mut format.columns)?;
                Ok(true)
            }
            Self::Group(group) => {
                let mut uses_formats = false;
                for child in &mut group.children {
                    uses_formats |= child.prepare_inputs(meta, kinds)?;
                }
                Ok(uses_formats)
            }
            Self::Condition(condition) if condition.op == super::Op::Kind => {
                let column = meta.require_column(&condition.column)?;
                let slot = kinds
                    .iter()
                    .position(|c| c.order == column.order)
                    .unwrap_or_else(|| {
                        kinds.push(column.clone());
                        kinds.len() - 1
                    });
                condition.kind_slot = Some(slot);
                Ok(false)
            }
            Self::Tag(_) | Self::Condition(_) => Ok(false),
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
        match &self.condition.matcher {
            ValueMatcher::Pattern { format, equals } => {
                format.has_match_with_check(text, equals.as_deref(), self.check)
            }
            ValueMatcher::Contains(value) => Ok(super::text_any(
                Some(text),
                std::slice::from_ref(value),
                super::Op::Contains,
            )),
        }
    }
}
