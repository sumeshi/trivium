mod ordered_missing;
mod page_projection;
mod query_counts;
mod query_fast_text;
mod query_hidden_columns;
mod search;
mod search_phrase_boundaries;
mod search_scope_regression;
mod sort_values;
mod target_parity;
mod text_contains;
mod unscoped_original_text;

use std::collections::HashMap;

use polars::prelude::DataFrame;
use trivium_engine::{
    condition::{Group, GroupKind, Node},
    jobs::JobContext,
    models::FlagEntry,
    ops::rows::{resolve_target, QueryFilters, ResolvedTarget},
};

fn columns(frame: &DataFrame) -> Vec<String> {
    frame
        .get_column_names()
        .into_iter()
        .map(ToString::to_string)
        .collect()
}

#[track_caller]
fn query(
    frame: &DataFrame,
    flags: &HashMap<usize, FlagEntry>,
    filters: QueryFilters,
) -> ResolvedTarget {
    resolve_target(
        frame,
        &crate::common::filtered(filters),
        &columns(frame),
        flags,
        &JobContext::none(),
    )
    .unwrap()
}

#[track_caller]
fn assert_search_and_condition(
    frame: &DataFrame,
    text: &str,
    scope: Option<Vec<String>>,
    expected: &[usize],
) {
    let condition = crate::bound_eval::search_to_node(text)
        .unwrap()
        .expect("condition tree");
    for filters in [
        QueryFilters {
            search: Some(text.into()),
            search_columns: scope.clone(),
            ..Default::default()
        },
        QueryFilters {
            condition: Some(condition),
            search_columns: scope,
            ..Default::default()
        },
    ] {
        let result = query(frame, &HashMap::new(), filters.clone());
        assert_eq!(result.filtered, expected, "{text}: {filters:?}");
    }
}

#[track_caller]
fn assert_matches_general(
    frame: &DataFrame,
    flags: &HashMap<usize, FlagEntry>,
    node: &Node,
    filters: QueryFilters,
) {
    // Nesting the same condition forces the general row evaluator.
    let nested = Node::Group(Group {
        kind: GroupKind::And,
        children: vec![Node::Group(Group {
            kind: GroupKind::Or,
            children: vec![node.clone()],
        })],
    });
    let run = |condition| {
        query(
            frame,
            flags,
            QueryFilters {
                condition: Some(condition),
                ..filters.clone()
            },
        )
    };
    assert_eq!(run(node.clone()), run(nested), "{node:?}, {filters:?}");
}
