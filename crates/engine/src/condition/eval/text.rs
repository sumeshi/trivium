use std::collections::HashSet;

use super::{GroupKind, Op, PreparedCondition, PreparedNode};

#[derive(Debug)]
pub(super) enum ExactValues {
    Small(Vec<String>),
    Many {
        values: HashSet<String>,
        max_len: usize,
    },
}

impl ExactValues {
    pub(super) fn new(op: Op, values: &[String]) -> Self {
        if !matches!(op, Op::Eq | Op::Ne | Op::In | Op::Kind) {
            return Self::Small(Vec::new());
        }
        if values.len() <= 1 {
            return Self::Small(values.to_vec());
        }
        let mut unique = HashSet::new();
        for value in values {
            if !unique.contains(value) {
                unique.insert(value.clone());
            }
        }
        if unique.len() <= 4 {
            return Self::Small(unique.into_iter().collect());
        }
        Self::Many {
            max_len: unique.iter().map(String::len).max().unwrap(),
            values: unique,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        matches!(self, Self::Small(values) if values.is_empty())
    }

    fn contains(&self, cell: &str) -> bool {
        match self {
            Self::Small(values) => values.iter().any(|value| value == cell),
            // Avoid hashing a long payload that cannot equal any candidate.
            Self::Many { values, max_len } => cell.len() <= *max_len && values.contains(cell),
        }
    }

    fn only_strings(&self) -> bool {
        let is_string = |v: &String| crate::value_utils::json_kind::literal_kind(v).is_none();
        match self {
            Self::Small(values) => values.iter().all(is_string),
            Self::Many { values, .. } => values.iter().all(is_string),
        }
    }
}

pub(crate) struct ExactText<'a> {
    pub condition: &'a PreparedCondition,
    pub kinds: Option<&'a PreparedCondition>,
    pub inverted: bool,
}

impl PreparedCondition {
    pub(crate) fn single_value(&self) -> Option<&str> {
        match &self.values {
            ExactValues::Small(values) if values.len() == 1 => Some(&values[0]),
            _ => None,
        }
    }

    pub(crate) fn matches_exact(&self, cell: Option<&str>) -> bool {
        cell.is_some_and(|value| self.values.contains(value))
    }

    fn exact_inverted(&self) -> Option<bool> {
        if self.column.is_empty() || !matches!(self.op, Op::Eq | Op::Ne | Op::In) {
            return None;
        }
        Some(self.negated ^ (self.op == Op::Ne && !self.values.is_empty()))
    }
}

impl PreparedNode {
    /// Only JSON strings can match text such as "alice". Within a flat AND
    /// (or its negated OR), that comparison already implies the type check.
    pub(super) fn simplify_json_string_match(&mut self) {
        let Self::Group(group) = self else { return };
        let inverted = group.kind == GroupKind::Or;
        let is_guard = |node: &Self| {
            matches!(node, Self::Condition(c)
            if c.op == Op::Kind && c.negated == inverted && c.values.contains("string"))
        };
        if !group.children.iter().any(is_guard) {
            return;
        }
        let strings: HashSet<_> = group
            .children
            .iter()
            .filter_map(|node| {
                let Self::Condition(c) = node else {
                    return None;
                };
                (c.exact_inverted() == Some(inverted) && c.values.only_strings())
                    .then(|| c.column.clone())
            })
            .collect();
        group.children.retain(|node| {
            !matches!(node, Self::Condition(c)
            if is_guard(node) && strings.contains(&c.column))
        });
        if group.children.len() == 1 {
            *self = group.children.pop().unwrap();
        }
    }

    pub(crate) fn contains_text_group(&self) -> Option<(GroupKind, &[PreparedNode])> {
        match self {
            Self::Condition(condition) if condition.op == Op::Contains => {
                Some((GroupKind::And, std::slice::from_ref(self)))
            }
            Self::Group(group)
                if group
                    .children
                    .iter()
                    .all(|child| child.contains_text_comparison().is_some()) =>
            {
                Some((group.kind, &group.children))
            }
            _ => None,
        }
    }

    pub(crate) fn contains_text_comparison(&self) -> Option<(&str, &PreparedCondition, bool)> {
        match self {
            Self::Condition(condition) if condition.op == Op::Contains => {
                Some((&condition.column, condition, condition.negated))
            }
            _ => None,
        }
    }

    /// Recognize exact text, optionally paired with its source type. Excluding
    /// the pair is the OR of both negations, including for absent cells.
    pub(crate) fn exact_text_comparison(&self) -> Option<ExactText<'_>> {
        let (condition, guard) = match self {
            Self::Condition(condition) => (condition, None),
            Self::Group(group) => {
                let [Self::Condition(a), Self::Condition(b)] = group.children.as_slice() else {
                    return None;
                };
                let (text, kind) = if a.op == Op::Kind { (b, a) } else { (a, b) };
                (text, Some((group.kind, kind)))
            }
            _ => return None,
        };
        let inverted = condition.exact_inverted()?;
        let kinds = if let Some((join, kind)) = guard {
            if kind.op != Op::Kind
                || kind.column != condition.column
                || (join == GroupKind::Or) != inverted
                || kind.negated != inverted
            {
                return None;
            }
            Some(kind)
        } else {
            None
        };
        Some(ExactText {
            condition,
            kinds,
            inverted,
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct TextValues {
    values: Vec<String>,
    ascii_uncased: bool,
}

impl TextValues {
    pub(super) fn new<'a>(op: Op, values: impl IntoIterator<Item = &'a str>) -> Self {
        if !matches!(op, Op::Contains | Op::StartsWith | Op::EndsWith) {
            return Self::default();
        }
        let values: Vec<_> = values
            .into_iter()
            .filter(|value| !value.is_empty())
            .map(|value| super::fold_case(value).into_owned())
            .collect();
        let ascii_uncased = values.iter().all(|value| {
            value
                .bytes()
                .all(|b| b.is_ascii() && !b.is_ascii_alphabetic())
        });
        Self {
            values,
            ascii_uncased,
        }
    }

    pub(super) fn matches(&self, cell: Option<&str>, op: Op) -> bool {
        let text = cell.unwrap_or_default();
        if !self.ascii_uncased && text.is_ascii() {
            return self
                .values
                .iter()
                .filter(|value| value.is_ascii())
                .any(|value| {
                    let hay = text.as_bytes();
                    let needle = value.as_bytes();
                    match op {
                        Op::Contains => ascii_contains(text, value),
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
        // ASCII digits and punctuation are unchanged by Unicode case folding.
        let hay = if self.ascii_uncased {
            std::borrow::Cow::Borrowed(text)
        } else {
            super::fold_case(text)
        };
        self.values.iter().any(|value| match op {
            Op::Contains => hay.contains(value),
            Op::StartsWith => hay.starts_with(value),
            Op::EndsWith => hay.ends_with(value),
            _ => unreachable!("text operator"),
        })
    }
}

/// Find candidate positions before comparing the whole ASCII literal. A
/// repeated leading byte uses the first different byte as its anchor, avoiding
/// a full comparison at every position in inputs such as `aaaa...aaab`.
fn ascii_contains(text: &str, folded: &str) -> bool {
    let hay = text.as_bytes();
    let needle = folded.as_bytes();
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
    let mut starts = memchr::memchr2_iter(
        anchor.to_ascii_lowercase(),
        anchor.to_ascii_uppercase(),
        candidates,
    );
    let matches = |start: usize| hay[start..start + needle.len()].eq_ignore_ascii_case(needle);
    if needle.len() <= 64 {
        return starts.any(matches);
    }

    // Bound repeated prefix comparisons to roughly one pass before folding the suffix.
    let budget = (hay.len() / needle.len()).max(8);
    if starts.by_ref().take(budget).any(matches) {
        return true;
    }
    let Some(start) = starts.next() else {
        return false;
    };
    // Overlap by one literal minus a byte so matches can cross chunk boundaries.
    let step = needle.len().max(64 * 1024);
    (start..=last_start).step_by(step).any(|offset| {
        let end = (offset + step + needle.len() - 1).min(text.len());
        super::fold_case(&text[offset..end]).contains(folded)
    })
}
