use std::{borrow::Cow, collections::HashMap};

use serde_json::Value;
use trivium_engine::{
    condition::{parse_resolved_search_node, EvalError, Node, PreparedNode},
    search::validate_search_query,
};

pub fn eval(node: &Node, row: &HashMap<String, Value>) -> Result<bool, EvalError> {
    eval_prepared(&PreparedNode::prepare(node)?, row)
}

// Adapt hand-written test rows to the same bound evaluator used in queries.
// Fixture keys named "" supply joined text, never a source cell.
// Integration tests enable the engine's `test-support` feature to use the
// scalar evaluator; production rows use `eval_with_source`.
pub fn eval_prepared(node: &PreparedNode, row: &HashMap<String, Value>) -> Result<bool, EvalError> {
    let (columns, cells): (Vec<_>, Vec<_>) = row
        .iter()
        .filter(|(name, _)| !name.is_empty())
        .map(|(name, value)| {
            let text = match value {
                Value::Null => None,
                Value::String(value) => Some(Cow::Borrowed(value.as_str())),
                value => Some(Cow::Owned(value.to_string())),
            };
            (name.as_str(), text)
        })
        .unzip();
    let bound = node.bind_columns(&|name| {
        columns
            .iter()
            .position(|column| column.eq_ignore_ascii_case(name))
            .unwrap_or(columns.len())
    });
    bound.eval(&cells, row.get("").and_then(Value::as_str))
}

pub fn search_to_node(text: &str) -> Result<Option<Node>, String> {
    validate_search_query(text)?;
    parse_resolved_search_node(text)
}
