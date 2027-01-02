use super::import_fixture;

use polars::prelude::{AnyValue, DataFrame, DataType};

use trivium_engine::models::ProjectSummary;
use trivium_engine::ops;
use trivium_engine::ops::projects::ProjectRequest;
use trivium_engine::project_io::read_project_dataframe;
use trivium_engine::store::ProjectsStore;

fn read_frame(store: &ProjectsStore, summary: &ProjectSummary) -> DataFrame {
    read_project_dataframe(&store.project_dir(&summary.meta.id).join("data.parquet"))
        .expect("read stored dataset")
}

fn value_at<'a>(df: &'a DataFrame, column: &str, row: usize) -> AnyValue<'a> {
    df.column(column)
        .unwrap_or_else(|_| panic!("missing column {}", column))
        .get(row)
        .expect("failed to read row value")
}

#[test]
fn nested_objects_flatten_to_pointer_columns() {
    let (directory, store) = crate::common::workspace();
    let summary = import_fixture(
        &store,
        directory.path().join("nested.jsonl"),
        r#"{"ts": "2024-01-01T00:00:01", "host": {"name": "WS01", "ip": "10.0.0.1"}, "user": "alice"}
{"ts": "2024-01-01T00:00:02", "host": {"name": "WS02", "ip": "10.0.0.2"}, "user": "bob"}"#,
    );
    assert_eq!(
        summary.meta.flagged_records, 0,
        "jsonl import carries no flag entries"
    );
    let columns = &summary.meta.columns;
    assert_eq!(
        columns
            .iter()
            .map(|column| column.source.as_str())
            .collect::<Vec<_>>(),
        vec!["/ts", "/host/name", "/host/ip", "/user"],
        "columns must be the first-appearance union with JSON Pointer paths"
    );
    assert_eq!(
        columns
            .iter()
            .map(|column| column.label.as_str())
            .collect::<Vec<_>>(),
        vec!["ts", "host/name", "host/ip", "user"]
    );
    let df = read_frame(&store, &summary);
    assert_eq!(df.height(), 2);
    let name_id = &columns[1].id;
    let ip_id = &columns[2].id;
    assert_eq!(
        value_at(&df, name_id, 0).get_str(),
        Some("WS01"),
        "one-level nested keys must flatten to pointer columns"
    );
    assert_eq!(value_at(&df, ip_id, 1).get_str(), Some("10.0.0.2"));
}

#[test]
fn missing_keys_become_null_across_column_union() {
    let (directory, store) = crate::common::workspace();
    let summary = import_fixture(
        &store,
        directory.path().join("union.jsonl"),
        r#"{"a": 1}
{"b": "x"}"#,
    );
    let columns = &summary.meta.columns;
    assert_eq!(
        columns
            .iter()
            .map(|column| column.source.as_str())
            .collect::<Vec<_>>(),
        vec!["/a", "/b"]
    );
    let df = read_frame(&store, &summary);
    assert_eq!(df.height(), 2);
    let a_id = &columns[0].id;
    let b_id = &columns[1].id;
    assert!(
        value_at(&df, b_id, 0).is_null(),
        "absent key row 0 must be null"
    );
    assert!(
        value_at(&df, a_id, 1).is_null(),
        "absent key row 1 must be null"
    );
}

#[test]
fn numeric_and_boolean_values_are_stored_as_exact_text() {
    let (directory, store) = crate::common::workspace();
    let summary = import_fixture(
        &store,
        directory.path().join("typed.jsonl"),
        r#"{"eventid": 4624, "score": 1.5, "ok": true}
{"eventid": 4688, "score": 2.5, "ok": false}"#,
    );
    let df = read_frame(&store, &summary);
    let event_id = &summary.meta.columns[0].id;
    let score_id = &summary.meta.columns[1].id;
    let ok_id = &summary.meta.columns[2].id;
    for id in [event_id, score_id, ok_id] {
        assert_eq!(
            df.column(id).expect("column").dtype(),
            &DataType::String,
            "json scalars are kept as exact text"
        );
    }
    assert_eq!(value_at(&df, event_id, 0).get_str(), Some("4624"));
    assert_eq!(value_at(&df, score_id, 0).get_str(), Some("1.5"));
    assert_eq!(value_at(&df, ok_id, 1).get_str(), Some("false"));
}

#[test]
fn ops_create_project_accepts_jsonl_extension() {
    let (directory, store) = crate::common::workspace();
    let summary = import_fixture(
        &store,
        directory.path().join("events.jsonl"),
        r#"{"ts": "2024-01-01T00:00:01", "proc": {"name": "explorer.exe", "pid": 100}}
{"ts": "2024-01-01T00:00:02", "proc": {"name": "cmd.exe", "pid": 200}}"#,
    );
    assert_eq!(summary.meta.total_records, 2);
    assert!(summary.meta.has_json_types);
    assert_eq!(summary.meta.columns.len(), 3);

    let loaded = ops::projects::load_project(
        &store,
        ProjectRequest {
            project_id: summary.meta.id,
        },
    )
    .expect("failed to load created project");
    assert_eq!(loaded.columns.len(), 3);
    assert!(
        loaded
            .project
            .meta
            .columns
            .iter()
            .any(|column| column.source == "/proc/pid"),
        "flattened /proc/pid column must be present"
    );
}
