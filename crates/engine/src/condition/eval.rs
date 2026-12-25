use std::cmp::Ordering;
use std::fmt;
#[cfg(feature = "test-support")]
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use regex::{Regex, RegexBuilder};

use crate::analysis::datetime::DateTimeFormat;
use crate::error::AppError;
use crate::formats::{CompiledFormat, FormatDefinition};
use crate::search::{fold_case, TAG_ANY_COLUMN, TAG_EXACT_COLUMN};

use super::model::{GroupKind, Node, Op};

mod bound;
mod budget;
mod formats;
mod ordered;
mod tags;
mod text;
#[cfg(feature = "test-support")]
pub use bound::BoundNode;
pub(crate) use bound::RowSource;
pub use formats::PreparedFormat;
use ordered::{ordered_matches, OrderedBound};
pub use tags::TagFilter;
pub(crate) use tags::TagPredicate;
use text::ExactValues;

#[cfg(feature = "test-support")]
/// Test instrumentation: regex compilations in this process.
///
/// Query evaluation compiles every pattern once during preparation, so the
/// count for one query is proportional to the number of patterns, not rows.
static REGEX_COMPILES: AtomicU64 = AtomicU64::new(0);

#[cfg(feature = "test-support")]
pub fn regex_compile_count() -> u64 {
    REGEX_COMPILES.load(AtomicOrdering::SeqCst)
}

#[cfg(feature = "test-support")]
/// Resets the test instrumentation counter.
pub fn reset_regex_compile_count() {
    REGEX_COMPILES.store(0, AtomicOrdering::SeqCst);
}

/// A condition tree whose regex patterns are already compiled.
///
/// Preparing once per query keeps compilation independent of the row count.
/// Column validation belongs to the caller, which knows the data columns.
#[derive(Debug)]
pub enum PreparedNode {
    Condition(PreparedCondition),
    Format(Box<PreparedFormat>),
    Tag(PreparedTag),
    Group(PreparedGroup),
}

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(from = "super::TagCondition")]
pub struct PreparedTag {
    matcher: TagMatch,
    negated: bool,
}

#[derive(Debug, Clone)]
enum TagMatch {
    Any,
    CaseInsensitive(String),
    Exact(String),
}

impl PreparedTag {
    pub(crate) fn heap_bytes(&self) -> usize {
        match &self.matcher {
            TagMatch::Any => 0,
            TagMatch::Exact(text) | TagMatch::CaseInsensitive(text) => text.capacity(),
        }
    }

    fn eval(&self, tags: &[String]) -> bool {
        let matched = match &self.matcher {
            TagMatch::Any => !tags.is_empty(),
            TagMatch::Exact(value) => tags.contains(value),
            TagMatch::CaseInsensitive(value) => tags.iter().any(|tag| {
                if tag.is_ascii() && value.is_ascii() {
                    tag.eq_ignore_ascii_case(value)
                } else {
                    fold_case(tag) == value.as_str()
                }
            }),
        };
        self.negated ^ matched
    }
}

impl From<super::TagCondition> for PreparedTag {
    fn from(tag: super::TagCondition) -> Self {
        Self {
            matcher: TagMatch::Exact(tag.tag),
            negated: tag.negated,
        }
    }
}

#[derive(Debug)]
pub struct PreparedCondition {
    column: String,
    op: Op,
    kind_slot: Option<usize>,
    values: ExactValues,
    folded_values: Vec<String>,
    regexes: Vec<Regex>,
    ordered_values: Vec<OrderedBound>,
    datetime_format: Option<Box<DateTimeFormat>>,
    negated: bool,
}

#[derive(Debug)]
pub struct PreparedGroup {
    kind: GroupKind,
    children: Vec<PreparedNode>,
}

/// Check the complete query before flattening AND terms for evaluation or cache lookup.
pub(crate) fn checked_search_node(
    search: Option<&str>,
    condition: Option<&Node>,
) -> Result<Option<Node>, EvalError> {
    checked_search_with_patterns(search, condition, 0)
}

fn checked_search_with_patterns(
    search: Option<&str>,
    condition: Option<&Node>,
    patterns: usize,
) -> Result<Option<Node>, EvalError> {
    let node = super::parse_resolved_search_node(search.unwrap_or_default())
        .map_err(|message| EvalError { message })?;
    budget::validate_query(node.as_ref(), condition, patterns)?;
    Ok(node)
}

pub(crate) fn validate_filter_snapshot(
    search: Option<&str>,
    condition: Option<&Node>,
    patterns: &[FormatDefinition],
) -> Result<(), AppError> {
    checked_search_with_patterns(search, condition, patterns.len())?;
    if let Some(condition) = condition {
        PreparedNode::prepare_inner(condition, false)?;
    }
    for pattern in patterns {
        CompiledFormat::new(pattern)?;
    }
    Ok(())
}

impl PreparedNode {
    pub fn prepare(node: &Node) -> Result<Self, EvalError> {
        budget::validate(node)?;
        Self::prepare_inner(node, false)
    }

    /// Reserved metadata markers come only from the search tokenizer.
    pub(crate) fn prepare_search(node: &Node) -> Result<Self, EvalError> {
        budget::validate(node)?;
        Self::prepare_inner(node, true)
    }

    pub(crate) fn prepare_query(
        search: Option<&str>,
        condition: Option<&Node>,
    ) -> Result<Option<Self>, EvalError> {
        let search = checked_search_node(search, condition)?
            .as_ref()
            .map(|node| Self::prepare_inner(node, true))
            .transpose()?;
        let condition = condition
            .map(|node| Self::prepare_inner(node, false))
            .transpose()?;
        Ok(match (search, condition) {
            (Some(left), Some(right)) => Some(Self::group(GroupKind::And, vec![left, right])),
            (left, right) => left.or(right),
        })
    }

    fn group(kind: GroupKind, children: Vec<Self>) -> Self {
        let mut flattened = Vec::new();
        for child in children {
            match child {
                Self::Group(group) if group.kind == kind => flattened.extend(group.children),
                child => flattened.push(child),
            }
        }
        // Preparation validates the original tree's budget first. Flatten only
        // associative groups, keeping source order and mixed-group boundaries.
        Self::Group(PreparedGroup {
            kind,
            children: flattened,
        })
    }

    fn prepare_inner(node: &Node, metadata: bool) -> Result<Self, EvalError> {
        match node {
            Node::Condition(condition)
                if metadata
                    && matches!(condition.column.as_str(), TAG_EXACT_COLUMN | TAG_ANY_COLUMN) =>
            {
                Ok(Self::Tag(PreparedTag {
                    matcher: if condition.column == TAG_ANY_COLUMN {
                        TagMatch::Any
                    } else {
                        TagMatch::CaseInsensitive(
                            condition.values.first().cloned().unwrap_or_default(),
                        )
                    },
                    negated: condition.negated,
                }))
            }
            Node::Tag(condition) => Ok(Self::Tag(condition.clone().into())),
            Node::Condition(condition) => {
                if condition.op == Op::Kind && condition.column.is_empty() {
                    return Err(EvalError {
                        message: "A type condition needs a source column.".into(),
                    });
                }
                if condition.op == Op::Kind
                    && (condition.values.is_empty()
                        || condition
                            .values
                            .iter()
                            .any(|v| crate::models::CellKind::parse(v).is_none()))
                {
                    return Err(EvalError {
                        message: "Choose a valid source cell type.".into(),
                    });
                }
                let ordered_values = if matches!(condition.op, Op::Gt | Op::Ge | Op::Lt | Op::Le) {
                    condition
                        .values
                        .iter()
                        .map(|value| OrderedBound::parse(value))
                        .collect::<Result<Vec<_>, _>>()?
                } else {
                    Vec::new()
                };
                let regexes = if condition.op == Op::Regex {
                    condition
                        .values
                        .iter()
                        .map(|pattern| compile_regex(pattern))
                        .collect::<Result<Vec<_>, _>>()?
                } else {
                    Vec::new()
                };
                let folded_values =
                    if matches!(condition.op, Op::Contains | Op::StartsWith | Op::EndsWith) {
                        condition
                            .values
                            .iter()
                            .map(|value| fold_case(value).into_owned())
                            .collect()
                    } else {
                        Vec::new()
                    };
                Ok(Self::Condition(PreparedCondition {
                    column: condition.column.clone(),
                    op: condition.op,
                    kind_slot: None,
                    values: ExactValues::new(condition.op, &condition.values),
                    folded_values,
                    regexes,
                    ordered_values,
                    datetime_format: None,
                    negated: condition.negated,
                }))
            }
            Node::Format(condition) => PreparedFormat::new(condition)
                .map(Box::new)
                .map(Self::Format),
            Node::Group(group) => Ok(Self::group(
                group.kind,
                group
                    .children
                    .iter()
                    .map(|child| Self::prepare_inner(child, metadata))
                    .collect::<Result<Vec<_>, _>>()?,
            )),
        }
    }

    /// Column names referenced by this tree. An empty name is the selected
    /// search scope: Contains matches one cell, other operations use joined text.
    pub fn columns(&self) -> Vec<&str> {
        let mut columns = Vec::new();
        self.collect_columns(&mut columns);
        columns
    }

    pub(crate) fn needs_joined_text(&self) -> bool {
        match self {
            Self::Condition(condition) => {
                condition.column.is_empty() && condition.op != Op::Contains
            }
            Self::Group(group) => group.children.iter().any(Self::needs_joined_text),
            Self::Format(_) | Self::Tag(_) => false,
        }
    }

    pub(crate) fn configure_datetime_formats(
        &mut self,
        resolve: &impl Fn(&str) -> Result<Option<DateTimeFormat>, AppError>,
    ) -> Result<(), AppError> {
        match self {
            Self::Condition(condition)
                if !condition.column.is_empty()
                    && condition
                        .ordered_values
                        .iter()
                        .any(|bound| matches!(bound, OrderedBound::Datetime(_))) =>
            {
                condition.datetime_format = resolve(&condition.column)?.map(Box::new);
            }
            Self::Group(group) => {
                for child in &mut group.children {
                    child.configure_datetime_formats(resolve)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn collect_columns<'a>(&'a self, columns: &mut Vec<&'a str>) {
        match self {
            Self::Condition(condition) => columns.push(condition.column.as_str()),
            Self::Tag(_) => {}
            Self::Format(condition) => columns.extend(condition.columns.iter().map(String::as_str)),
            Self::Group(group) => {
                for child in &group.children {
                    child.collect_columns(columns);
                }
            }
        }
    }
}

/// A condition that cannot be evaluated as requested. Numeric comparisons keep
/// decimal digits exact and never round through a floating-point value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvalError {
    message: String,
}

impl EvalError {
    fn ordered(value: &str) -> Self {
        Self {
            message: format!(
                "Ordered comparison requires an exact finite number or a recognized datetime: {}",
                value
            ),
        }
    }

    fn regex(pattern: &str, error: regex::Error) -> Self {
        Self {
            message: format!("Invalid regex {:?}: {}", pattern, error),
        }
    }
}

impl fmt::Display for EvalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for EvalError {}

impl From<EvalError> for AppError {
    fn from(error: EvalError) -> Self {
        AppError::InvalidInput(error.to_string())
    }
}

impl PreparedCondition {
    pub(super) fn is_unscoped_contains(&self) -> bool {
        self.column.is_empty() && self.op == Op::Contains
    }

    pub(crate) fn contains_text(&self, cell: Option<&str>) -> bool {
        text_any(cell, &self.folded_values, Op::Contains)
    }

    /// Evaluate the original textual cell without constructing a JSON row.
    pub fn eval_text(&self, cell: Option<&str>) -> Result<bool, EvalError> {
        let matched = match self.op {
            Op::Eq | Op::In | Op::Kind => self.matches_exact(cell),
            Op::Ne => !self.values.is_empty() && !self.matches_exact(cell),
            Op::Gt | Op::Lt | Op::Ge | Op::Le => ordered_matches(
                cell,
                &self.ordered_values,
                self.datetime_format.as_deref(),
                if matches!(self.op, Op::Gt | Op::Ge) {
                    Ordering::Greater
                } else {
                    Ordering::Less
                },
                matches!(self.op, Op::Ge | Op::Le),
            ),
            Op::Contains | Op::StartsWith | Op::EndsWith => {
                text_any(cell, &self.folded_values, self.op)
            }
            Op::Regex => cell.is_some_and(|text| self.regexes.iter().any(|re| re.is_match(text))),
        };
        Ok(if self.negated { !matched } else { matched })
    }
}

fn text_any(cell: Option<&str>, values: &[String], op: Op) -> bool {
    let text = cell.unwrap_or_default();
    if text.is_ascii() {
        // ASCII folds one byte to one byte. Folded needles with a non-ASCII
        // equivalent (for example Kelvin sign) use their ASCII representative.
        return values
            .iter()
            .filter(|value| !value.is_empty() && value.is_ascii())
            .any(|value| {
                let hay = text.as_bytes();
                let needle = value.as_bytes();
                match op {
                    Op::Contains => ascii_contains(hay, needle),
                    Op::StartsWith => hay
                        .get(..needle.len())
                        .is_some_and(|part| part.eq_ignore_ascii_case(needle)),
                    Op::EndsWith => hay
                        .get(hay.len().saturating_sub(needle.len())..)
                        .is_some_and(|part| part.eq_ignore_ascii_case(needle)),
                    _ => unreachable!("text operator"),
                }
            });
    }
    let hay = fold_case(text);
    values
        .iter()
        .filter(|value| !value.is_empty())
        .any(|value| match op {
            Op::Contains => hay.contains(value),
            Op::StartsWith => hay.starts_with(value),
            Op::EndsWith => hay.ends_with(value),
            _ => unreachable!("text operator"),
        })
}

/// Find candidate positions before comparing the whole ASCII literal. A
/// repeated leading byte uses the first different byte as its anchor, avoiding
/// a full comparison at every position in inputs such as `aaaa...aaab`.
fn ascii_contains(hay: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return false;
    }
    let Some(last_start) = hay.len().checked_sub(needle.len()) else {
        return false;
    };
    let pivot = if needle.len() > 1 && needle[0] == needle[1] {
        needle
            .iter()
            .position(|&byte| byte != needle[0])
            .unwrap_or(0)
    } else {
        0
    };
    let anchor = needle[pivot];
    // An offset in this slice is also the start of a complete candidate in hay.
    let candidates = &hay[pivot..pivot + last_start + 1];
    memchr::memchr2_iter(
        anchor.to_ascii_lowercase(),
        anchor.to_ascii_uppercase(),
        candidates,
    )
    .any(|start| hay[start..start + needle.len()].eq_ignore_ascii_case(needle))
}

fn compile_regex(pattern: &str) -> Result<Regex, EvalError> {
    #[cfg(feature = "test-support")]
    REGEX_COMPILES.fetch_add(1, AtomicOrdering::SeqCst);
    RegexBuilder::new(pattern)
        .size_limit(2 * 1024 * 1024)
        .dfa_size_limit(2 * 1024 * 1024)
        .build()
        .map_err(|error| EvalError::regex(pattern, error))
}
