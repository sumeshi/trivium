use crate::search::{parse_search_query_syntax, to_rpn, SearchToken};

use super::model::{Condition, Group, GroupKind, Node, Op};

/// Build the search tree for evaluation and cache refinement after the original
/// input passed its size check and any column labels were resolved.
pub fn parse_resolved_search_node(input: &str) -> Result<Option<Node>, String> {
    Ok(rpn_to_node(&to_rpn(&parse_search_query_syntax(input)?)))
}

fn rpn_to_node(rpn: &[SearchToken]) -> Option<Node> {
    let mut stack: Vec<Node> = Vec::new();
    for token in rpn {
        match token {
            SearchToken::Term { col, text } | SearchToken::QuotedTerm { col, text } => {
                stack.push(Node::Condition(Condition {
                    column: col.clone().unwrap_or_default(),
                    op: Op::Contains,
                    values: vec![text.clone()],
                    negated: false,
                }));
            }
            SearchToken::Not => {
                if let Some(node) = stack.pop() {
                    stack.push(negate(node));
                }
            }
            SearchToken::And => push_binary(&mut stack, GroupKind::And),
            SearchToken::Or => push_binary(&mut stack, GroupKind::Or),
        }
    }
    match stack.len() {
        0 => None,
        1 => stack.pop(),
        _ => Some(Node::Group(Group {
            kind: GroupKind::And,
            children: stack,
        })),
    }
}

fn push_binary(stack: &mut Vec<Node>, kind: GroupKind) {
    let right = stack.pop();
    let left = stack.pop();
    match (left, right) {
        // AND and OR are left-associative. A flat list of terms is one group.
        (Some(Node::Group(mut group)), Some(right)) if group.kind == kind => {
            group.children.push(right);
            stack.push(Node::Group(group));
        }
        (Some(left), Some(right)) => stack.push(Node::Group(Group {
            kind,
            children: vec![left, right],
        })),
        (Some(only), None) | (None, Some(only)) => stack.push(only),
        (None, None) => {}
    }
}

fn negate(node: Node) -> Node {
    match node {
        Node::Condition(mut condition) => {
            condition.negated = !condition.negated;
            Node::Condition(condition)
        }
        Node::Format(mut condition) => {
            condition.negated = !condition.negated;
            Node::Format(condition)
        }
        Node::Tag(mut condition) => {
            condition.negated = !condition.negated;
            Node::Tag(condition)
        }
        Node::Group(group) => {
            let kind = match group.kind {
                GroupKind::And => GroupKind::Or,
                GroupKind::Or => GroupKind::And,
            };
            Node::Group(Group {
                kind,
                children: group.children.into_iter().map(negate).collect(),
            })
        }
    }
}
