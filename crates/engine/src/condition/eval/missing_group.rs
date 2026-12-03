//! Decode the portable AND pair used by existing group filters for missing cells.
use std::collections::HashSet;

use crate::condition::{Condition, Group};

use super::{EvalError, GroupKind, Node, Op, PreparedNode};

const EMPTY_TEXT_REGEX: &str = r"\A\z";

pub(super) fn prepare(group: &Group, metadata: bool) -> Result<PreparedNode, EvalError> {
    let mut missing_columns = HashSet::new();
    if group.kind == GroupKind::And {
        let guarded_columns: HashSet<_> = group
            .children
            .iter()
            .filter_map(|node| condition_column(node, Op::Ne, ""))
            .collect();
        missing_columns.extend(
            group
                .children
                .iter()
                .filter_map(|node| condition_column(node, Op::Regex, EMPTY_TEXT_REGEX))
                .filter(|column| guarded_columns.contains(column)),
        );
    }

    let mut children = Vec::with_capacity(group.children.len());
    for node in &group.children {
        if condition_column(node, Op::Ne, "").is_some_and(|column| missing_columns.contains(column))
        {
            // Removing the consumed guard also keeps a cached prefix of the
            // original leaves from refining the changed predicate.
            continue;
        }
        let missing = condition_column(node, Op::Regex, EMPTY_TEXT_REGEX)
            .filter(|column| missing_columns.contains(column));
        let prepared = if let Some(column) = missing {
            // Every present string has a beginning, including empty or multiline text.
            PreparedNode::prepare_inner(
                &Node::Condition(Condition {
                    column: column.to_owned(),
                    op: Op::Regex,
                    values: vec![r"\A".to_owned()],
                    negated: true,
                }),
                metadata,
            )?
        } else {
            PreparedNode::prepare_inner(node, metadata)?
        };
        children.push(prepared);
    }
    Ok(PreparedNode::group(group.kind, children))
}

fn condition_column<'a>(node: &'a Node, op: Op, value: &str) -> Option<&'a str> {
    let Node::Condition(condition) = node else {
        return None;
    };
    (condition.op == op
        && !condition.negated
        && !condition.column.is_empty()
        && condition.values == [value])
    .then_some(condition.column.as_str())
}
