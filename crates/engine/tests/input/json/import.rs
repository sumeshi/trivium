use super::import_fixture;
use crate::common;
use std::fs;
use trivium_engine::ops::{
    projects::{create_project, load_project, ProjectRequest},
    rows::QuerySpec,
};

#[test]
fn json_array_keeps_later_keys_across_pages() {
    let (directory, store) = common::workspace();
    let summary = import_fixture(
        &store,
        directory.path().join("events.json"),
        r#"[
  {"ts": "t1", "user": "alice"},
  {"ts": "t2", "user": "bob"},
  {"ts": "t3", "user": "carol", "only_later": "late"}
]"#,
    );

    let meta = summary.meta;
    assert_eq!(meta.total_records, 3);
    let sources: Vec<_> = meta.columns.iter().map(|c| c.source.as_str()).collect();
    assert_eq!(sources, ["/ts", "/user", "/only_later"]);
    let user = &meta.columns[1].id;
    let later = &meta.columns[2].id;
    let rows = common::query(&store, meta.id, QuerySpec::default()).rows;
    assert_eq!(rows.len(), 3);
    for (index, name, value) in [(0, "alice", None), (2, "carol", Some("late"))] {
        let page = common::page(&store, meta.id, QuerySpec::default(), index, 1);
        assert_eq!(page.rows.len(), 1);
        for row in [&rows[index], &page.rows[0]] {
            assert_eq!(row.row_index, index);
            assert_eq!(row.cells[user].text.as_deref(), Some(name));
            assert_eq!(row.cells[later].text.as_deref(), value);
        }
    }
}

#[test]
fn json_single_object_becomes_one_row() {
    let (directory, store) = common::workspace();
    let summary = import_fixture(
        &store,
        directory.path().join("single.json"),
        r#"{"ts": "t1", "host": {"name": "WS01", "ip": "10.0.0.1"}}"#,
    );
    let sources: Vec<_> = summary
        .meta
        .columns
        .iter()
        .map(|c| c.source.as_str())
        .collect();
    assert_eq!(sources, ["/ts", "/host/name", "/host/ip"]);
    assert_eq!(
        common::query(&store, summary.meta.id, QuerySpec::default())
            .rows
            .len(),
        1
    );
}

#[test]
fn uppercase_json_and_ndjson_extensions_are_detected() {
    let (directory, store) = common::workspace();
    for (file, body) in [
        (
            "EVENTS.JSON",
            r#"[{"ts": "t1"}, {"ts": "t2"}, {"ts": "t3"}]"#,
        ),
        (
            "EVENTS.NDJSON",
            "{\"ts\": \"t1\"}\n\n{\"ts\": \"t2\"}\n{\"ts\": \"t3\"}\n",
        ),
    ] {
        let summary = import_fixture(&store, directory.path().join(file), body);
        assert_eq!(summary.meta.total_records, 3, "{file}");
    }
}

#[test]
fn csv_json_and_jsonl_import_the_same_three_records() {
    let (directory, store) = common::workspace();
    let expected = [
        ["2024-01-01T00:00:01", "alice", "1"],
        ["2024-01-01T00:00:02", "bob", "2"],
        ["2024-01-01T00:00:03", "carol", "3"],
    ];
    let csv = format!(
        "ts,user,count\n{}\n",
        expected.map(|row| row.join(",")).join("\n")
    );
    let records = expected.map(|[ts, user, count]| {
        format!(r#"{{"ts": "{ts}", "user": "{user}", "count": {count}}}"#)
    });
    let array = format!("[\n{}\n]", records.join(",\n"));
    let lines = records.join("\n") + "\n";
    for (file, body) in [
        ("same.csv", &csv),
        ("same.json", &array),
        ("same.jsonl", &lines),
    ] {
        let summary = import_fixture(&store, directory.path().join(file), body);
        let meta = summary.meta;
        assert_eq!(meta.total_records, 3, "{file}");
        let labels: Vec<_> = meta.columns.iter().map(|c| c.label.as_str()).collect();
        assert_eq!(labels, ["ts", "user", "count"], "{file}");
        let rows = common::query(&store, meta.id, QuerySpec::default()).rows;
        assert_eq!(rows.len(), 3, "{file}");
        for (row, values) in rows.iter().zip(expected) {
            for (column, value) in meta.columns.iter().zip(values) {
                assert_eq!(
                    row.cells[&column.id].text.as_deref(),
                    Some(value),
                    "{file}: row {} column {}",
                    row.row_index,
                    column.label
                );
            }
        }
    }
}

#[test]
fn broken_inputs_report_element_or_line_numbers() {
    let (directory, store) = common::workspace();
    for (name, body, expected) in [
        (
            "bad_element.json",
            r#"[{"a":1},2]"#,
            "Record 2 in the JSON array is not an object.",
        ),
        ("object.json", r#"{"a": 1,"#, "Failed to parse JSON:"),
        ("broken.json", r#"[{"a":1},"#, "Failed to parse JSON:"),
        (
            "trailing.json",
            r#"[{"a":1}] trailing"#,
            "Failed to parse JSON:",
        ),
        (
            "broken.jsonl",
            "{\"a\":1}\n\n{\"a\":2,\n{\"a\":3}\n",
            "Failed to parse JSONL line 3:",
        ),
        (
            "bad_line.jsonl",
            "{\"a\":1}\n2\n",
            "JSONL line 2 is not a JSON object.",
        ),
    ] {
        let path = directory.path().join(name);
        fs::write(&path, body).unwrap();
        let error = create_project(&store, common::import_payload(&path)).unwrap_err();
        assert!(error.to_string().starts_with(expected), "{name}: {error}");
        common::assert_no_partial_case(&store);
    }
}

#[test]
fn load_project_reopens_a_streamed_json_array() {
    let (directory, store) = common::workspace();
    let summary = import_fixture(
        &store,
        directory.path().join("reopen.json"),
        r#"[{"a": 1}, {"a": 2}, {"b": 3}]"#,
    );

    let loaded = load_project(
        &store,
        ProjectRequest {
            project_id: summary.meta.id,
        },
    )
    .expect("load created project");

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    assert_eq!(loaded.columns.len(), 2);
    assert_eq!(loaded.project.meta.columns, summary.meta.columns);
    assert_eq!(loaded_rows.len(), 3);
}
