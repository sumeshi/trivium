//! CSV and JSONL imports use internal column ids.
//!
//! Duplicate/empty CSV headers, reserved-looking source names, JSON Pointer
//! collisions, and the original record column are covered here.

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use uuid::Uuid;

use trivium_engine::condition::{Condition, Node, Op};
use trivium_engine::models::LoadProjectResponse;
use trivium_engine::ops::export::{export_project, ExportProjectPayload};
use trivium_engine::ops::projects::{
    create_project, load_project, CreateProjectPayload, ProjectRequest,
};
use trivium_engine::ops::rows::{QueryFilters, QuerySpec};
use trivium_engine::project_io::{
    read_original_records, read_project_dataframe, INTERNAL_SOURCE_RECORD,
};
use trivium_engine::storage::load_flags;
use trivium_engine::store::ProjectsStore;

use crate::common;

fn create(
    store: &ProjectsStore,
    path: &Path,
    restore_annotations: Option<bool>,
) -> trivium_engine::models::ProjectSummary {
    create_project(
        store,
        CreateProjectPayload {
            restore_annotations,
            ..common::import_payload(path)
        },
    )
    .expect("failed to create project")
}

fn condition(column: &str, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.to_string(),
        op: Op::Eq,
        values: vec![value.to_string()],
        negated: false,
    })
}

fn export(
    store: &ProjectsStore,
    id: Uuid,
    destination: &Path,
    columns: Option<Vec<String>>,
) -> (Vec<String>, Vec<Vec<String>>) {
    export_project(
        store,
        ExportProjectPayload {
            columns,
            ..common::export_payload(id, destination)
        },
    )
    .expect("export failed");

    common::read_csv(destination)
}

const CSV_BODY: &str = "msg,msg,,__trivium_source_record,trivium-memo,trivium-critical,zip,comma,quote,multiline,spaced,bigint\n\
first,second,,row-zero,memo one,1,00123,\"a,b\",\"say \"\"hi\"\"\",\"line1\nline2\",\"  padded  \",9007199254740993\n\
alpha,beta,,row-one,,0,00000,plain,quote,single line,space,9223372036854775807\n";

fn load_csv(store: &ProjectsStore, project_id: Uuid, headers: &[String]) -> LoadProjectResponse {
    let loaded = load_project(store, ProjectRequest { project_id }).expect("load failed");
    let sources: Vec<_> = loaded
        .project
        .meta
        .columns
        .iter()
        .map(|column| column.source.as_str())
        .collect();
    assert_eq!(sources, headers);
    loaded
}

fn write_csv(root: &Path) -> PathBuf {
    let path = root.join("headers.csv");
    fs::write(&path, CSV_BODY).expect("failed to write csv fixture");
    path
}

#[test]
fn displayed_labels_search_the_same_column_even_when_a_literal_header_collides() {
    let (root, store) = common::workspace();
    let path = root.path().join("labels.csv");
    fs::write(
        &path,
        "ip ,ip ,,column 3,IP (column 1)\na,0,0,0,0\n0,a,0,0,0\n0,0,a,0,0\n0,0,0,a,0\n0,0,0,0,a\n",
    )
    .unwrap();
    let meta = create(&store, &path, None).meta;
    assert_eq!(meta.columns[0].label, "ip  (column 1) (column 1)");
    assert_eq!(meta.columns[2].label, "column 3 (unnamed)");

    assert_eq!(
        store.try_find(&meta.id).unwrap().unwrap().columns,
        meta.columns
    );
    for column in &meta.columns {
        let page = common::query(
            &store,
            meta.id,
            common::filtered(QueryFilters {
                search: Some(format!(r#""{}":a"#, column.label.replace("  ", " "))),
                ..Default::default()
            }),
        );
        assert_eq!(page.total_filtered_rows, 1);
        assert_eq!(page.rows[0].row_index, column.order);
    }
}

#[test]
fn visually_identical_headings_keep_distinct_search_names_and_exported_sources() {
    let (root, store) = common::workspace();
    for (file, data) in [
        (
            "fields.csv",
            "Event ID,Event  ID,Event ID (column 2), actor  name , c000001 ,@tag \na,b,c,d,e,f\n",
        ),
        (
            "fields.jsonl",
            r#"{"Event ID":"a","Event  ID":"b","Event ID (column 2)":"c"," actor  name ":"d"," c000001 ":"e","@tag ":"f"}"#,
        ),
    ] {
        let path = root.path().join(file);
        fs::write(&path, data).unwrap();
        let meta = create(&store, &path, None).meta;
        let labels = meta
            .columns
            .iter()
            .map(|c| c.label.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>();
        assert_eq!(
            labels,
            [
                "Event ID (column 1)",
                "Event ID (column 2) (column 2)",
                "Event ID (column 2)",
                "actor name",
                "c000001 (column 5)",
                "@tag (column 6)"
            ]
        );
        for (name, value) in [
            ("Event ID", "a"),
            ("Event  ID", "b"),
            ("Event ID (column 2)", "c"),
            ("Event ID (column 2) (column 2)", "b"),
            ("actor name", "d"),
            (" actor  name ", "d"),
            ("c000001 (column 5)", "e"),
            (" c000001 ", "e"),
            ("@tag (column 6)", "f"),
            ("@tag ", "f"),
            ("c000001", "a"),
        ] {
            let spec =
                serde_json::from_value(json!({"search": format!(r#""{name}":{value}"#)})).unwrap();
            assert_eq!(
                common::query(&store, meta.id, spec).total_filtered_rows,
                1,
                "{file} {name:?}"
            );
        }
        let (headers, _) = export(
            &store,
            meta.id,
            &root.path().join(format!("out-{file}.csv")),
            None,
        );
        assert_eq!(
            headers[6..],
            [
                "Event ID",
                "Event  ID",
                "Event ID (column 2)",
                " actor  name ",
                " c000001 ",
                "@tag "
            ]
        );
    }
}

#[test]
fn csv_duplicate_and_empty_headers_get_positional_ids() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = write_csv(root);
    let (headers, _) = common::read_csv(&path);
    let summary = create(&store, &path, Some(false));
    let loaded = load_csv(&store, summary.meta.id, &headers);
    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    let columns = &loaded.project.meta.columns;
    assert_eq!(
        loaded.columns,
        [
            "c000001", "c000002", "c000003", "c000004", "c000005", "c000006", "c000007", "c000008",
            "c000009", "c000010", "c000011", "c000012"
        ],
        "every header position gets its own id, including duplicates and the empty header"
    );
    let labels: Vec<_> = columns.iter().map(|column| column.label.as_str()).collect();
    assert_eq!(
        labels[..3],
        ["msg (column 1)", "msg (column 2)", "column 3"]
    );
    assert_eq!(labels[3..], headers[3..]);
    assert!(!loaded_rows[0].cells.contains_key(INTERNAL_SOURCE_RECORD));
}

#[test]
fn csv_original_cells_and_duplicate_columns_keep_their_values() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = write_csv(root);
    let (headers, expected) = common::read_csv(&path);
    let summary = create(&store, &path, Some(false));
    let id = summary.meta.id;

    let rows = common::rows(&store, id);
    assert_eq!(rows.len(), expected.len());
    for (row, values) in rows.iter().zip(&expected) {
        assert_eq!(summary.meta.columns.len(), values.len());
        for (column, value) in summary.meta.columns.iter().zip(values.iter()) {
            assert_eq!(common::cell_text(row, &column.id), Some(value.as_str()));
        }
    }

    let first_msg = "c000001".to_string();
    let second_msg = "c000002".to_string();

    let second_condition = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            condition: Some(condition(&second_msg, "beta")),
            ..Default::default()
        }),
    );
    assert_eq!(second_condition.total_filtered_rows, 1);
    assert_eq!(
        common::cell_text(&second_condition.rows[0], &second_msg),
        Some("beta")
    );
    assert_eq!(
        common::cell_text(&second_condition.rows[0], &first_msg),
        Some("alpha")
    );

    for (column, count) in [(&first_msg, 0), (&second_msg, 1)] {
        let scoped = common::query(
            &store,
            id,
            common::filtered(QueryFilters {
                search: Some("second".to_string()),
                search_columns: Some(vec![column.clone()]),
                ..Default::default()
            }),
        );
        assert_eq!(scoped.total_filtered_rows, count, "scoped to {column}");
    }

    let sorted = common::query(
        &store,
        id,
        QuerySpec {
            sort_key: Some(second_msg.clone()),
            sort_direction: Some("asc".to_string()),
            ..Default::default()
        },
    );
    let sorted_second: Vec<&str> = sorted
        .rows
        .iter()
        .map(|row| common::cell_text(row, &second_msg).unwrap_or(""))
        .collect();
    assert_eq!(sorted_second, vec!["beta", "second"]);

    let destination = root.join("csv-export.csv");
    let (exported_headers, exported) = export(&store, id, &destination, None);
    assert_eq!(
        exported_headers[..6],
        [
            "trivium-safe",
            "trivium-suspicious",
            "trivium-critical_2",
            "trivium-memo_2",
            "trivium-tags-json",
            "trivium-bookmarked",
        ],
        "colliding annotation headers are aliased"
    );
    assert_eq!(exported_headers[6..], headers);
    assert_eq!(exported.len(), expected.len());
    for (row, original) in exported.iter().zip(&expected) {
        assert_eq!(row[6..], *original);
    }

    let (headers, msg_only) = export(
        &store,
        id,
        &root.join("csv-msg.csv"),
        Some(vec![first_msg, second_msg]),
    );
    assert_eq!(headers[6..], ["msg", "msg"]);
    assert_eq!(msg_only.len(), expected.len());
    for (row, original) in msg_only.iter().zip(&expected) {
        assert_eq!(row[6..], original[..2]);
    }
}

#[test]
fn restore_annotations_is_explicit_and_keeps_the_columns() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = root.join("annotated.csv");
    fs::write(&path, concat!(
        "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,msg\n",
        "0,0,1,memo one,[],0,first\n0,0,0,,[],0,second\n"
    )).unwrap();

    let (headers, _) = common::read_csv(&path);
    let without = create(&store, &path, None);
    assert_eq!(without.meta.flagged_records, 0);
    let flags = load_flags(&store.database_path(&without.meta.id)).expect("load flags");
    assert!(
        flags.is_empty(),
        "trivium-* must not become annotations by default"
    );
    let loaded_without = load_csv(&store, without.meta.id, &headers);

    let with = create(&store, &path, Some(true));
    assert_eq!(with.meta.flagged_records, 1);
    let flags = load_flags(&store.database_path(&with.meta.id)).expect("load flags");
    let entry = flags.get(&0).expect("row 0 annotation");
    assert_eq!(entry.flag, "critical");
    assert_eq!(entry.memo.as_deref(), Some("memo one"));
    assert!(
        !flags.contains_key(&1),
        "zero flag and blank memo is no entry"
    );

    let loaded_with = load_csv(&store, with.meta.id, &headers);
    assert_eq!(loaded_with.columns, loaded_without.columns);
    assert_eq!(
        loaded_with.project.meta.columns, loaded_without.project.meta.columns,
        "restoring annotations must not change source columns"
    );
}

fn write_jsonl(root: &Path) -> PathBuf {
    let path = root.join("pointers.jsonl");
    let lines = [
        r#"{"a.b":1,"a":{"b":2},"__trivium_source_record":"source-row","trivium-memo":"source memo","only_later":null,"arr":[1,{"x":2}],"empty":""}"#,
        r#"{}"#,
        r#"{"a.b":3,"a":{"b":4},"only_later":"late","arr":[]}"#,
    ];
    fs::write(&path, lines.join("\n")).expect("failed to write jsonl fixture");
    path
}

#[test]
fn jsonl_pointer_paths_keep_collisions_apart() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = write_jsonl(root);
    let expected: Vec<Value> = fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let summary = create(&store, &path, Some(false));
    let id = summary.meta.id;
    let loaded = load_project(&store, ProjectRequest { project_id: id }).expect("load failed");

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    let labels = [
        "a.b",
        "a/b",
        "__trivium_source_record",
        "trivium-memo",
        "only_later",
        "arr",
        "empty",
    ];
    assert_eq!(loaded.project.meta.columns.len(), labels.len());
    for (column, label) in loaded.project.meta.columns.iter().zip(labels) {
        assert_eq!(column.label, label);
        assert_eq!(column.source, format!("/{label}"));
    }
    assert_eq!(
        loaded.columns,
        ["c000001", "c000002", "c000003", "c000004", "c000005", "c000006", "c000007"]
    );
    assert!(!loaded_rows[0].cells.contains_key("__original"));

    let literal = "c000001".to_string();
    let nested = "c000002".to_string();
    assert_eq!(loaded_rows.len(), 3, "the empty object is one row");
    assert_eq!(common::cell_text(&loaded_rows[0], &literal), Some("1"));
    assert_eq!(common::cell_text(&loaded_rows[0], &nested), Some("2"));
    assert_eq!(common::cell_text(&loaded_rows[2], &literal), Some("3"));
    assert_eq!(common::cell_text(&loaded_rows[2], &nested), Some("4"));

    let collision = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            condition: Some(condition(&literal, "3")),
            ..Default::default()
        }),
    );
    assert_eq!(collision.total_filtered_rows, 1);
    assert_eq!(collision.rows[0].row_index, 2);
    assert_eq!(common::cell_text(&collision.rows[0], &nested), Some("4"));

    let sorted = common::query(
        &store,
        id,
        QuerySpec {
            sort_key: Some(nested.clone()),
            sort_direction: Some("desc".to_string()),
            ..Default::default()
        },
    );
    let sorted_non_null: Vec<&str> = sorted
        .rows
        .iter()
        .filter_map(|row| common::cell_text(row, &nested))
        .collect();
    assert_eq!(sorted_non_null, vec!["4", "2"]);

    let records = read_original_records(&store.project_dir(&id)).expect("original records failed");
    assert_eq!(records, expected);

    let destination = root.join("jsonl-export.csv");
    let (header, rows) = export(&store, id, &destination, None);
    assert_eq!(rows.len(), 3);
    assert!(
        !header.iter().any(|name| name == "__original"),
        "the internal original record column must not be exported"
    );
    assert_eq!(rows[0][common::column_index(&header, "a.b")], "1");
    assert_eq!(rows[0][common::column_index(&header, "a/b")], "2");
}

fn source_records(store: &ProjectsStore, id: Uuid) -> Vec<i64> {
    let df = read_project_dataframe(&store.project_dir(&id).join("data.parquet"))
        .expect("read project data");
    df.column(INTERNAL_SOURCE_RECORD)
        .expect("source record column")
        .i64()
        .expect("integer source records")
        .no_null_iter()
        .collect()
}

#[test]
fn source_record_numbers_survive_csv_and_json_import() {
    let (directory, store) = common::workspace();
    let root = directory.path();

    for (file, body, expected) in [
        ("records.csv", "id,msg\n0,\"line\nbreak\"\n1,ok\n", [2, 4]),
        ("records.jsonl", "{\"id\":1}\n\n{\"id\":2}\n", [1, 3]),
        ("records.json", r#"[{"id":1},{"id":2}]"#, [1, 2]),
    ] {
        let path = root.join(file);
        fs::write(&path, body).unwrap();
        let id = common::import(&store, &path);
        assert_eq!(source_records(&store, id), expected, "{file}");
    }
}

#[test]
fn displayed_names_are_unambiguous_query_scopes_even_when_headers_are_reserved() {
    let (root, store) = common::workspace();
    for (file, data) in [
        (
            "reserved.csv",
            "foo,c000001,@tag,  ,\u{feff}\nouter,inner,third,a,b\n",
        ),
        ("nested.jsonl", r#"{"host":"outer","":{"host":"inner"}}"#),
    ] {
        let path = root.path().join(file);
        fs::write(&path, data).unwrap();
        let meta = create(&store, &path, None).meta;
        if file.ends_with(".csv") {
            assert_eq!(meta.import_report.as_ref().unwrap().generated_columns, 2);
        }
        for (column, value) in meta
            .columns
            .iter()
            .zip(["outer", "inner", "third", "a", "b"])
        {
            let search = format!(r#""{}":{value}"#, column.label);
            let result = common::query(
                &store,
                meta.id,
                serde_json::from_value(json!({"search": search})).unwrap(),
            );
            assert_eq!(result.total_filtered_rows, 1, "{search}");
        }
    }
}
