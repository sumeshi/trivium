//! Current project storage preserves column identities and original records.

use std::fs;
use std::path::Path;
use trivium_engine::ops::rows::QueryFilters;

use polars::prelude::{NamedFrom, Series};
use serde_json::{json, Value};
use uuid::Uuid;

use trivium_engine::condition::{Condition, Node, Op};
use trivium_engine::models::ProjectMeta;
use trivium_engine::ops::export::{export_project, ExportProjectPayload};
use trivium_engine::ops::projects::{load_project, ProjectRequest};
use trivium_engine::project_io::{
    is_internal_column, read_original_records, read_project_dataframe, INTERNAL_JSON_TYPES,
    INTERNAL_ORIGINAL, INTERNAL_SOURCE_RECORD,
};
use trivium_engine::storage::update_project_meta;
use trivium_engine::store::ProjectsStore;

use crate::common;

fn create_project_fixture(root: &Path) -> (ProjectsStore, Uuid) {
    let store = ProjectsStore::new(root.to_path_buf()).unwrap();
    let source = root.join("records.json");
    fs::write(
        &source,
        r#"[
        {"name":"alpha","alias":"x","__original":"reserved-a"},
        {"name":"beta","alias":"y","__original":"reserved-b"},
        {"name":"gamma","alias":"z","__original":"reserved-c"}
    ]"#,
    )
    .unwrap();
    let id = common::import(&store, &source);
    update_project_meta(&store.project_dir(&id), |meta| {
        for (index, column) in meta.columns[..2].iter_mut().enumerate() {
            column.alias = Some("name".into());
            column.label = format!("name (column {})", index + 1);
        }
    })
    .unwrap();
    (store, id)
}

fn condition(column: &str, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.to_string(),
        op: Op::Eq,
        values: vec![value.to_string()],
        negated: false,
    })
}

#[test]
fn load_returns_metadata_and_hides_internal_columns() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let (store, id) = create_project_fixture(root);

    let loaded = load_project(&store, ProjectRequest { project_id: id }).expect("load failed");

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    assert_eq!(loaded.columns, vec!["c000001", "c000002", "c000003"]);
    assert_eq!(
        loaded
            .project
            .meta
            .columns
            .iter()
            .map(|c| (c.label.as_str(), c.source.as_str()))
            .collect::<Vec<_>>(),
        [
            ("name (column 1)", "/name"),
            ("name (column 2)", "/alias"),
            ("__original", "/__original")
        ]
    );
    assert_eq!(
        loaded.project.meta.columns[1].alias.as_deref(),
        Some("name")
    );
    assert_eq!(
        loaded.project.meta.columns[2].label, "__original",
        "a data column may share a name with an internal column"
    );
    assert!(!loaded.columns.iter().any(|name| name.starts_with("__")));
    assert_eq!(
        loaded.column_kinds.get("c000001").map(String::as_str),
        Some("string")
    );
    assert!(!loaded.column_kinds.contains_key("__original"));
    assert!(!loaded.column_max_chars.contains_key(INTERNAL_SOURCE_RECORD));
    assert!(!loaded.column_max_chars.contains_key("__original"));
    assert_eq!(common::cell_text(&loaded_rows[0], "c000001"), Some("alpha"));
    assert!(!loaded_rows[0].cells.contains_key("__original"));
}

#[test]
fn same_label_columns_are_addressed_by_id() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let (store, id) = create_project_fixture(root);

    let first = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            condition: Some(condition("c000001", "beta")),
            ..Default::default()
        }),
    );
    assert_eq!(first.total_filtered_rows, 1);
    assert_eq!(common::cell_text(&first.rows[0], "c000001"), Some("beta"));
    assert_eq!(common::cell_text(&first.rows[0], "c000002"), Some("y"));

    let second = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            condition: Some(condition("c000002", "x")),
            ..Default::default()
        }),
    );
    assert_eq!(second.total_filtered_rows, 1);
    assert_eq!(common::cell_text(&second.rows[0], "c000001"), Some("alpha"));
    assert_eq!(common::cell_text(&second.rows[0], "c000002"), Some("x"));

    let scoped = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            search: Some("z".to_string()),
            search_columns: Some(vec!["c000002".to_string()]),
            ..Default::default()
        }),
    );
    assert_eq!(scoped.total_filtered_rows, 1);
    assert_eq!(common::cell_text(&scoped.rows[0], "c000001"), Some("gamma"));

    let reserved_name = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            condition: Some(condition("c000003", "reserved-b")),
            ..Default::default()
        }),
    );
    assert_eq!(reserved_name.total_filtered_rows, 1);
    assert_eq!(
        common::cell_text(&reserved_name.rows[0], "c000003"),
        Some("reserved-b")
    );

    // The original record column is not part of the default search scope.
    let original_only = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            search: Some(INTERNAL_ORIGINAL.to_string()),
            ..Default::default()
        }),
    );
    assert_eq!(original_only.total_filtered_rows, 0);
}

#[test]
fn original_records_preserve_types_nulls_and_missing_keys() {
    let (root, store) = common::workspace();
    let source = root.path().join("originals.json");
    fs::write(
        &source,
        r#"[
        {"a":{"b":1},"a.b":"literal","n":9007199254740993,"z":null},
        {"a":{"b":2},"a.b":"other","n":-1},
        {"values":["00123","a,b","9007199254740993"]}
    ]"#,
    )
    .unwrap();
    let id = common::import(&store, &source);
    let records = read_original_records(&store.project_dir(&id)).expect("original records failed");
    assert_eq!(records.len(), 3);

    let first = records[0].as_object().expect("first record object");
    assert_eq!(
        first.get("n").and_then(Value::as_i64),
        Some(9_007_199_254_740_993)
    );
    assert_eq!(first.get("z"), Some(&Value::Null));
    assert!(first.get("missing").is_none());
    assert_eq!(
        first.get("a").and_then(|value| value.get("b")),
        Some(&json!(1))
    );
    assert_eq!(first.get("a.b"), Some(&json!("literal")));

    let second = records[1].as_object().expect("second record object");
    assert!(second.get("z").is_none(), "missing stays missing");
    assert_eq!(
        second.get("a").and_then(|value| value.get("b")),
        Some(&json!(2))
    );

    assert_eq!(
        records[2]["values"],
        json!(["00123", "a,b", "9007199254740993"])
    );
}

#[test]
fn export_uses_labels_and_excludes_ids_and_internal_columns() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let (store, id) = create_project_fixture(root);
    let destination = root.join("export.csv");

    export_project(
        &store,
        ExportProjectPayload {
            scope: Some("all".to_string()),
            columns: Some(vec!["c000002".to_string(), "c000001".to_string()]),
            ..common::export_payload(id, &destination)
        },
    )
    .expect("export failed");

    let text = fs::read_to_string(&destination).expect("failed to read export");
    assert!(!text.contains("c000001"));
    assert!(!text.contains("c000002"));
    assert!(!text.contains(INTERNAL_SOURCE_RECORD));
    assert!(!text.contains("__original"));

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_reader(text.as_bytes());
    let records: Vec<csv::StringRecord> = reader
        .records()
        .collect::<Result<_, _>>()
        .expect("failed to parse exported csv");

    assert_eq!(
        records[0].iter().collect::<Vec<_>>(),
        vec![
            "trivium-safe",
            "trivium-suspicious",
            "trivium-critical",
            "trivium-memo",
            "trivium-tags-json",
            "trivium-bookmarked",
            "name",
            "name"
        ]
    );
    assert_eq!(records.len(), 4, "header plus three rows");
    assert_eq!(&records[1][6], "x");
    assert_eq!(&records[1][7], "alpha");
}
#[test]
fn internal_columns_are_reserved() {
    for name in [
        INTERNAL_ORIGINAL,
        INTERNAL_SOURCE_RECORD,
        INTERNAL_JSON_TYPES,
    ] {
        assert!(is_internal_column(name));
    }
}

#[test]
fn project_metadata_must_match_the_parquet_schema() {
    let root = tempfile::tempdir().unwrap();
    let (store, id) = create_project_fixture(root.path());
    let dir = store.project_dir(&id);
    let load = || load_project(&store, ProjectRequest { project_id: id });
    load().unwrap();
    let original = store.try_find(&id).unwrap().unwrap();
    let check = |change: fn(&mut ProjectMeta), expected: &str| {
        let mut meta = original.clone();
        change(&mut meta);
        update_project_meta(&dir, |m| *m = meta).unwrap();
        assert!(load().unwrap_err().to_string().contains(expected));
    };
    check(|m| m.total_records += 1, "row count");
    check(|m| m.columns[0].id = "unknown".into(), "columns");
    check(|m| m.has_json_types = false, "columns");
    check(|m| m.source_format = Some("csv".into()), "columns");
}

#[test]
fn internal_columns_must_match_the_source_layout() {
    let root = tempfile::tempdir().unwrap();
    let (store, id) = create_project_fixture(root.path());
    let dir = store.project_dir(&id);
    let frame = read_project_dataframe(&dir.join("data.parquet")).unwrap();
    assert_eq!(
        frame.get_column_names(),
        [
            "c000001",
            "c000002",
            "c000003",
            INTERNAL_ORIGINAL,
            INTERNAL_SOURCE_RECORD,
            INTERNAL_JSON_TYPES
        ]
    );
    let load = || load_project(&store, ProjectRequest { project_id: id });
    for column in [
        INTERNAL_ORIGINAL,
        INTERNAL_SOURCE_RECORD,
        INTERNAL_JSON_TYPES,
    ] {
        common::rewrite_case_data(&store, id, frame.drop(column).unwrap());
        assert!(
            load().unwrap_err().to_string().contains("columns"),
            "{column}"
        );
    }
    let mut wrong_type = frame.clone();
    wrong_type
        .replace(
            INTERNAL_SOURCE_RECORD,
            Series::new(INTERNAL_SOURCE_RECORD.into(), ["1", "2", "3"]).into(),
        )
        .unwrap();
    common::rewrite_case_data(&store, id, wrong_type);
    assert!(load().unwrap_err().to_string().contains("columns"));

    // Derived CSVs can carry type tags without a copy of each JSON record.
    update_project_meta(&dir, |m| m.source_format = Some("csv".into())).unwrap();
    common::rewrite_case_data(&store, id, frame.drop(INTERNAL_ORIGINAL).unwrap());
    load().unwrap();
}
