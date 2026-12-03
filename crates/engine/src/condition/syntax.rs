use crate::search::{
    checked_tokens, parse_search_query, parse_search_query_syntax, to_rpn, SearchToken,
    TAG_ANY_COLUMN, TAG_EXACT_COLUMN,
};

use super::model::{Condition, Group, GroupKind, Node, Op};

/// Converts search-bar predicates on source data into a structured condition tree.
/// Annotation tag predicates require the original search field.
/// Empty input yields `None` (no filter). Invalid or oversized queries return
/// an error before constructing a condition tree.
pub fn search_to_node(input: &str) -> Result<Option<Node>, String> {
    source_condition(&parse_search_query(input)?)
}

/// Same source-data conversion for raw tokens from the search tokenizer.
pub fn search_tokens_to_node(tokens: &[SearchToken]) -> Result<Option<Node>, String> {
    if tokens.is_empty() {
        return Ok(None);
    }
    source_condition(&checked_tokens(tokens)?)
}

fn source_condition(tokens: &[SearchToken]) -> Result<Option<Node>, String> {
    if tokens.iter().any(|token| matches!(
        token, SearchToken::Term { col: Some(col), .. } | SearchToken::QuotedTerm { col: Some(col), .. }
        if matches!(col.as_str(), TAG_EXACT_COLUMN | TAG_ANY_COLUMN)
    )) {
        return Err("Annotation @tag predicates must stay in the search field.".into());
    }
    Ok(rpn_to_node(&to_rpn(tokens)))
}

/// Build the search tree for evaluation and cache refinement after the original
/// input passed its size check and any column labels were resolved.
pub(crate) fn parse_resolved_search_node(input: &str) -> Result<Option<Node>, String> {
    Ok(rpn_to_node(&to_rpn(&parse_search_query_syntax(input)?)))
}

pub fn and_nodes(left: Node, right: Node) -> Node {
    Node::Group(Group {
        kind: GroupKind::And,
        children: vec![left, right],
    })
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
