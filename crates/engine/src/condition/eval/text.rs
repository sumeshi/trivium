use super::{GroupKind, Op, PreparedCondition, PreparedNode};

pub(crate) struct ExactText<'a> {
    pub values: &'a [String],
    pub kinds: Option<&'a [String]>,
    pub inverted: bool,
}

impl PreparedNode {
    /// Only a JSON string can have text such as "alice". Keep the editable
    /// rule intact and drop the redundant type read from the execution plan.
    pub(super) fn simplify_json_string_match(&mut self) {
        let Some(ExactText {
            values,
            kinds: Some(kinds),
            ..
        }) = self.exact_text_comparison()
        else {
            return;
        };
        if !kinds.iter().any(|kind| kind == "string")
            || values
                .iter()
                .any(|text| crate::value_utils::json_kind::literal_kind(text).is_some())
        {
            return;
        }
        if let Self::Group(group) = self {
            let kind_first = matches!(&group.children[0], Self::Condition(c) if c.op == Op::Kind);
            *self = group.children.swap_remove(usize::from(kind_first));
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
        if condition.column.is_empty() || !matches!(condition.op, Op::Eq | Op::Ne | Op::In) {
            return None;
        }
        let inverted = condition.negated ^ (condition.op == Op::Ne && !condition.values.is_empty());
        let kinds = if let Some((join, kind)) = guard {
            if kind.op != Op::Kind
                || kind.column != condition.column
                || (join == GroupKind::Or) != inverted
                || kind.negated != inverted
            {
                return None;
            }
            Some(kind.values.as_slice())
        } else {
            None
        };
        Some(ExactText {
            values: &condition.values,
            kinds,
            inverted,
        })
    }
}
