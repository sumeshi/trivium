//! Bound a whole condition before compiling any of its patterns. Individual
//! regex limits alone permit a tiny rule to retain arbitrarily many large NFAs.

use super::{EvalError, Node, Op};

const MAX_NODES: usize = 1024;
const MAX_DEPTH: usize = 64;
const MAX_PATTERNS: usize = 32;

pub(crate) fn validate(root: &Node) -> Result<(), EvalError> {
    validate_stack(vec![(root, 1usize)], 0)
}

/// Validate two trees combined under the implicit AND group used by queries.
pub(crate) fn validate_pair(left: &Node, right: &Node) -> Result<(), EvalError> {
    // The combined root is one group with two children, so both trees start
    // one level deeper than independently prepared trees.
    validate_stack(vec![(right, 2usize), (left, 2usize)], 1)
}

fn validate_stack(mut pending: Vec<(&Node, usize)>, initial_nodes: usize) -> Result<(), EvalError> {
    let mut nodes = initial_nodes;
    let mut patterns = 0usize;
    while let Some((node, depth)) = pending.pop() {
        nodes += 1;
        if nodes > MAX_NODES {
            return Err(EvalError {
                message: format!("Condition exceeds the limit of {MAX_NODES} nodes."),
            });
        }
        if depth > MAX_DEPTH {
            return Err(EvalError {
                message: format!("Condition exceeds the limit of {MAX_DEPTH} nested levels."),
            });
        }
        match node {
            Node::Condition(condition) if condition.op == Op::Regex => {
                // Compare before adding so even a caller-built vector cannot
                // overflow the aggregate counter.
                if condition.values.len() > MAX_PATTERNS - patterns {
                    return Err(pattern_limit());
                }
                patterns += condition.values.len();
            }
            Node::Format(_) => {
                patterns += 1;
                if patterns > MAX_PATTERNS {
                    return Err(pattern_limit());
                }
            }
            Node::Group(group) => {
                // Bound the traversal stack too. This rejects a wide group
                // before allocating a second vector of all its children.
                if group.children.len() > MAX_NODES - nodes - pending.len() {
                    return Err(EvalError {
                        message: format!("Condition exceeds the limit of {MAX_NODES} nodes."),
                    });
                }
                pending.extend(group.children.iter().rev().map(|child| (child, depth + 1)));
            }
            Node::Condition(_) | Node::Tag(_) => {}
        }
    }
    Ok(())
}

fn pattern_limit() -> EvalError {
    EvalError {
        message: format!("Condition exceeds the limit of {MAX_PATTERNS} compiled patterns."),
    }
}
