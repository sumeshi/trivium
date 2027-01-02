use super::{assert_search_and_condition, query};
use crate::bound_eval::search_to_node;
use polars::prelude::*;
use std::collections::HashMap;
use trivium_engine::{
    ops::rows::QueryFilters,
    search::{tokenize_search_query, SearchToken},
};

#[test]
fn or_column_scope_is_consumed_by_the_next_operand() {
    for (query, expected) in [
        (
            "host:ws01 | user:bob powershell",
            vec![Some("host"), Some("user"), None],
        ),
        (
            "host:ws01 | user:\"bob smith\" \"powershell -enc\"",
            vec![Some("host"), Some("user"), None],
        ),
        (
            "host:ws01 | -user:bob -powershell",
            vec![Some("host"), Some("user"), None],
        ),
        (
            "host:ws01 | -user:\"bob smith\" powershell",
            vec![Some("host"), Some("user"), None],
        ),
        (
            "host:ws01|ws02 powershell",
            vec![Some("host"), Some("host"), None],
        ),
        (
            "host:\"ws01\"|\"ws02\" powershell",
            vec![Some("host"), Some("host"), None],
        ),
        (
            "host:ws01 | user:bob|carol powershell",
            vec![Some("host"), Some("user"), Some("user"), None],
        ),
        (
            "host:ws01 | user:bob powershell | notepad",
            vec![Some("host"), Some("user"), None, None],
        ),
    ] {
        let tokens = tokenize_search_query(query);
        let scopes: Vec<_> = tokens
            .iter()
            .filter_map(|token| match token {
                SearchToken::Term { col, .. } | SearchToken::QuotedTerm { col, .. } => {
                    Some(col.as_deref())
                }
                _ => None,
            })
            .collect();
        assert_eq!(scopes, expected, "query: {query}");
    }
}

#[test]
fn mixed_or_scopes_find_expected_rows_in_search_and_converted_conditions() {
    let frame = DataFrame::new_infer_height(vec![
        Series::new(
            "host".into(),
            ["ws01", "ws02", "ws02", "ws02", "ws03", "ws03", "ws04"],
        )
        .into(),
        Series::new(
            "user".into(),
            [
                "alice",
                "bob",
                "bob",
                "carol",
                "bob smith",
                "bob smith",
                "alice",
            ],
        )
        .into(),
        Series::new(
            "command".into(),
            [
                "notepad",
                "powershell",
                "notepad",
                "powershell",
                "powershell -enc",
                "notepad",
                "powershell -enc",
            ],
        )
        .into(),
    ])
    .unwrap();
    for (query, expected) in [
        ("host:ws01 | user:bob powershell", vec![0, 1, 4]),
        ("host:ws01 | user:\"bob smith\" powershell", vec![0, 4]),
        ("host:\"ws01\" | user:bob \"powershell -enc\"", vec![0, 4]),
        (
            "host:ws01 | user:\"bob smith\" \"powershell -enc\"",
            vec![0, 4],
        ),
        ("host:ws01 | -user:bob powershell", vec![0, 3, 6]),
        (
            "host:ws01 | -user:\"bob smith\" powershell",
            vec![0, 1, 3, 6],
        ),
        ("host:ws01 | user:bob -powershell", vec![0, 2, 5]),
        ("host:ws01|ws02 powershell", vec![0, 1, 3]),
        ("host:\"ws01\"|\"ws02\" powershell", vec![0, 1, 3]),
        ("host:ws01|-ws02 powershell", vec![0, 4, 6]),
        ("host:ws01|ws02|ws03 powershell", vec![0, 1, 2, 3, 4]),
        (
            "host:ws01 | user:bob|carol powershell",
            vec![0, 1, 2, 3, 4, 5],
        ),
        (
            "host:ws01 | user:bob powershell | notepad",
            vec![0, 1, 2, 4, 5],
        ),
    ] {
        assert_search_and_condition(&frame, query, None, &expected);
    }
}

#[test]
fn unscoped_conditions_use_the_selected_search_columns() {
    let frame = DataFrame::new_infer_height(vec![
        Series::new("host".into(), ["ws01", "powershell", "ws02"]).into(),
        Series::new("user".into(), ["alice", "bob", "bob"]).into(),
        Series::new("command".into(), ["notepad", "notepad", "powershell"]).into(),
    ])
    .unwrap();
    let text = "host:ws01 | user:bob powershell";

    for (scope, expected) in [
        (None, vec![0, 1, 2]),
        (Some(vec![]), vec![0, 1, 2]),
        (Some(vec!["command".to_owned()]), vec![0, 2]),
        (Some(vec!["COMMAND".to_owned()]), vec![0, 2]),
        (Some(vec!["host".to_owned()]), vec![0, 1]),
    ] {
        assert_search_and_condition(&frame, text, scope, &expected);
    }

    // A scoped search must not prevent an unscoped structured condition from
    // requesting the same joined text as an unscoped search-bar term.
    let filters = QueryFilters {
        search: Some("user:bob".into()),
        search_columns: Some(vec!["command".into()]),
        condition: search_to_node("powershell").unwrap(),
        ..Default::default()
    };
    assert_eq!(query(&frame, &HashMap::new(), filters).filtered, [2]);
}
