//! T10: the IPC cell DTO carries exact text and a column-level kind.
//!
//! The response is inspected as the same JSON the frontend receives, not just
//! through the Rust struct, so a long integer that would be rounded by a
//! JavaScript `Number` is visible here as an exact decimal string.

use std::fs;

use serde_json::json;
use uuid::Uuid;

use trivium_engine::ops::rows::{query_project_rows, QueryRowsPayload, QuerySpec};
use trivium_engine::store::ProjectsStore;

use crate::common;

fn query_json(store: &ProjectsStore, id: Uuid) -> serde_json::Value {
    let response = query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec: QuerySpec::default(),
            offset: None,
            limit: None,
        },
    )
    .expect("query failed");
    serde_json::to_value(&response).expect("serialize response")
}

/// The list Cell DTO also carries the preview metadata.
fn cell_json(text: Option<&str>, kind: &str) -> serde_json::Value {
    let length = text.map(|value| value.chars().count());
    let mut cell = json!({
        "text": text,
        "kind": kind,
        "truncated": false,
        "length": length,
    });
    if kind == "string" {
        cell["jsonString"] = json!(true);
    }
    cell
}

#[test]
fn ipc_cells_keep_exact_long_integers_and_distinguish_null_missing_and_empty() {
    let (root, store) = common::workspace();
    let jsonl = root.path().join("cells.jsonl");
    fs::write(
        &jsonl,
        concat!(
            "{\"big\": 9007199254740993, \"nullv\": null, \"empty\": \"\", \"flag\": true, \"arr\": [1,2,3], \"num\": 123, \"textnum\": \"123\", \"mixed\": 123, \"obj\": {\"x\": 1}}\n",
            "{\"big\": 18446744073709551615, \"nullv\": null, \"empty\": \"\", \"flag\": false, \"arr\": [4], \"missing\": \"present\", \"num\": 123, \"textnum\": \"123\", \"mixed\": \"123\", \"obj\": {\"x\": 2}}\n",
            "{\"big\": -9223372036854775808, \"nullv\": null, \"empty\": \"\", \"flag\": true, \"arr\": [], \"num\": 123, \"textnum\": \"123\", \"mixed\": null, \"obj\": {\"x\": 3}}\n",
        ),
    )
    .expect("write jsonl");
    let id = common::import(&store, &jsonl);
    let ids = common::column_ids(&store, id);
    let response = query_json(&store, id);

    let cell = |row: usize, source: &str| {
        let column = ids
            .get(source)
            .unwrap_or_else(|| panic!("missing column {}", source));
        response["rows"][row]["cells"][column].clone()
    };

    // A page carries only the previews in `cells`, not a second full copy of
    // every value.
    assert!(
        response["rows"][0].get("data").is_none(),
        "page rows carry one cell-preview map"
    );

    assert_eq!(cell(0, "/big"), cell_json(Some("9007199254740993"), "int"));
    assert_eq!(
        cell(1, "/big"),
        cell_json(Some("18446744073709551615"), "int")
    );
    assert_eq!(
        cell(2, "/big"),
        cell_json(Some("-9223372036854775808"), "int")
    );

    assert_eq!(cell(0, "/nullv"), cell_json(None, "null"));
    assert_eq!(cell(0, "/empty"), cell_json(Some(""), "string"));
    assert_eq!(cell(0, "/flag"), cell_json(Some("true"), "bool"));
    assert_eq!(cell(1, "/flag"), cell_json(Some("false"), "bool"));
    assert_eq!(cell(0, "/arr"), cell_json(Some("[1,2,3]"), "array"));
    assert_eq!(cell(0, "/obj/x"), cell_json(Some("1"), "int"));
    // A JSON number and a JSON string with the same spelling keep distinct
    // kinds; the exact text is the same in both cases.
    assert_eq!(cell(0, "/num"), cell_json(Some("123"), "int"));
    let mut quoted = cell_json(Some("123"), "string");
    quoted["quoted"] = json!(true);
    assert_eq!(cell(0, "/textnum"), quoted);
    // A mixed column must keep the type of each record, not one inferred type
    // for the whole column.
    assert_eq!(cell(0, "/mixed"), cell_json(Some("123"), "int"));
    assert_eq!(cell(1, "/mixed"), quoted);
    assert_eq!(cell(2, "/mixed"), cell_json(None, "null"));

    // An absent JSON key is "missing", not null and not an empty string.
    assert_eq!(cell(0, "/missing"), cell_json(None, "missing"));
    assert_eq!(cell(1, "/missing"), cell_json(Some("present"), "string"));
}
