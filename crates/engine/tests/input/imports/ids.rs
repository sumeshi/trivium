//! T08b: CSV and JSONL imports use internal column ids.
//!
//! Duplicate/empty CSV headers, reserved-looking source names, JSON Pointer
//! collisions, and the original record column are covered here.

use std::fs;
use std::path::{Path, PathBuf};
use trivium_engine::ops::rows::QueryFilters;

use serde_json::{json, Value};
use uuid::Uuid;

use trivium_engine::condition::{Condition, Node, Op};
use trivium_engine::ops::export::{export_project, ExportProjectPayload};
use trivium_engine::ops::projects::{
    create_project, load_project, CreateProjectPayload, ProjectRequest,
};
use trivium_engine::ops::rows::{query_project_rows, QueryRowsPayload, QuerySpec};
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

fn query(
    store: &ProjectsStore,
    id: Uuid,
    spec: QuerySpec,
) -> trivium_engine::ops::rows::QueryRowsResponse {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec,
            offset: None,
            limit: None,
        },
    )
    .expect("query failed")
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
) -> Vec<Vec<String>> {
    export_project(
        store,
        ExportProjectPayload {
            allow_overwrite: false,
            project_id: id,
            destination: destination.to_string_lossy().to_string(),
            scope: None,
            spec: QuerySpec::default(),
            columns,
            row_indices: None,
            include_annotations: None,
        },
    )
    .expect("export failed");

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .from_path(destination)
        .expect("failed to open export");
    reader
        .records()
        .map(|record| {
            record
                .expect("failed to read export record")
                .iter()
                .map(str::to_string)
                .collect()
        })
        .collect()
}

const CSV_BODY: &str = "msg,msg,,__rowid,trivium-memo,trivium-critical,zip,comma,quote,multiline,spaced,bigint\n\
first,second,,row-zero,memo one,1,00123,\"a,b\",\"say \"\"hi\"\"\",\"line1\nline2\",\"  padded  \",9007199254740993\n\
alpha,beta,,row-one,,0,00000,plain,quote,single line,space,9223372036854775807\n";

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
        let page = query(
            &store,
            meta.id,
            QuerySpec {
                filters: QueryFilters {
                    search: Some(format!(r#""{}":a"#, column.label.replace("  ", " "))),
                    ..Default::default()
                },
                ..Default::default()
            },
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
                query(&store, meta.id, spec).total_filtered_rows,
                1,
                "{file} {name:?}"
            );
        }
        let rows = export(
            &store,
            meta.id,
            &root.path().join(format!("out-{file}.csv")),
            None,
        );
        assert_eq!(
            rows[0][6..],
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
    let summary = create(&store, &path, Some(false));
    let loaded = load_project(
        &store,
        ProjectRequest {
            project_id: summary.meta.id,
        },
    )
    .expect("load failed");

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    let sources: Vec<&str> = loaded
        .project
        .meta
        .columns
        .iter()
        .map(|column| column.source.as_str())
        .collect();
    assert_eq!(
        sources,
        vec![
            "msg",
            "msg",
            "",
            "__rowid",
            "trivium-memo",
            "trivium-critical",
            "zip",
            "comma",
            "quote",
            "multiline",
            "spaced",
            "bigint"
        ]
    );
    let ids: Vec<&str> = loaded.columns.iter().map(String::as_str).collect();
    assert_eq!(
        ids,
        vec![
            "c000001", "c000002", "c000003", "c000004", "c000005", "c000006", "c000007", "c000008",
            "c000009", "c000010", "c000011", "c000012"
        ],
        "every header position gets its own id, including duplicates and the empty header"
    );
    assert_eq!(
        loaded
            .project
            .meta
            .columns
            .iter()
            .map(|column| column.label.as_str())
            .collect::<Vec<_>>(),
        vec![
            "msg (column 1)",
            "msg (column 2)",
            "column 3",
            "__rowid",
            "trivium-memo",
            "trivium-critical",
            "zip",
            "comma",
            "quote",
            "multiline",
            "spaced",
            "bigint"
        ],
        "an empty header gets an auxiliary label while keeping its empty source"
    );
    assert!(!loaded.columns.iter().any(|id| id == "__original"));
    assert!(!loaded_rows[0].cells.contains_key("__original"));
}

#[test]
fn csv_original_cells_and_duplicate_columns_keep_their_values() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = write_csv(root);
    let summary = create(&store, &path, Some(false));
    let id = summary.meta.id;

    let records = read_original_records(&store.project_dir(&id)).expect("original records failed");
    assert_eq!(
        records[0],
        json!([
            "first",
            "second",
            "",
            "row-zero",
            "memo one",
            "1",
            "00123",
            "a,b",
            "say \"hi\"",
            "line1\nline2",
            "  padded  ",
            "9007199254740993"
        ])
    );
    assert_eq!(records[1][0], json!("alpha"));
    assert_eq!(records[1][6], json!("00000"));

    let first_msg = "c000001".to_string();
    let second_msg = "c000002".to_string();

    let second_condition = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                condition: Some(condition(&second_msg, "beta")),
                ..Default::default()
            },
            ..Default::default()
        },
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

    let first_scoped = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                search: Some("second".to_string()),
                search_columns: Some(vec![first_msg.clone()]),
                ..Default::default()
            },
            ..Default::default()
        },
    );
    assert_eq!(
        first_scoped.total_filtered_rows, 0,
        "a search scoped to the first duplicate must not read the second"
    );
    let second_scoped = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                search: Some("second".to_string()),
                search_columns: Some(vec![second_msg.clone()]),
                ..Default::default()
            },
            ..Default::default()
        },
    );
    assert_eq!(second_scoped.total_filtered_rows, 1);

    let sorted = query(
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
    let rows = export(&store, id, &destination, None);
    assert_eq!(rows.len(), 3, "header plus two data rows");
    assert_eq!(
        rows[0],
        vec![
            "trivium-safe",
            "trivium-suspicious",
            "trivium-critical_2",
            "trivium-memo_2",
            "trivium-tags-json",
            "trivium-bookmarked",
            "msg",
            "msg",
            "",
            "__rowid",
            "trivium-memo",
            "trivium-critical",
            "zip",
            "comma",
            "quote",
            "multiline",
            "spaced",
            "bigint"
        ],
        "the unnamed and duplicate source headers survive, and colliding annotation headers are aliased"
    );
    assert!(
        !rows[0].iter().any(|header| header == "__original"),
        "the internal original record column must not be exported"
    );
    assert_eq!(rows[1][6], "first");
    assert_eq!(rows[1][7], "second");
    assert_eq!(rows[1][9], "row-zero");
    assert_eq!(rows[1][10], "memo one");
    assert_eq!(rows[1][13], "a,b");
    assert_eq!(rows[1][14], "say \"hi\"");
    assert_eq!(rows[1][15], "line1\nline2");
    assert_eq!(rows[1][16], "  padded  ");
    assert_eq!(rows[1][17], "9007199254740993");
    assert_eq!(rows[2][6], "alpha");
    assert_eq!(rows[2][7], "beta");
    assert_eq!(rows[2][9], "row-one");

    let msg_only = export(
        &store,
        id,
        &root.join("csv-msg.csv"),
        Some(vec![first_msg, second_msg]),
    );
    let selected_start = msg_only[0].len() - 2;
    assert_eq!(
        &msg_only[0][selected_start..],
        &["msg".to_string(), "msg".to_string()]
    );
    assert_eq!(msg_only[1][selected_start], "first");
    assert_eq!(msg_only[1][selected_start + 1], "second");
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

    let without = create(&store, &path, None);
    assert_eq!(without.meta.flagged_records, 0);
    let flags = load_flags(&store.database_path(&without.meta.id)).expect("load flags");
    assert!(
        flags.is_empty(),
        "trivium-* must not become annotations by default"
    );
    let loaded_without = load_project(
        &store,
        ProjectRequest {
            project_id: without.meta.id,
        },
    )
    .expect("load failed");
    assert!(loaded_without
        .project
        .meta
        .columns
        .iter()
        .any(|column| column.source == "trivium-memo"));
    assert!(loaded_without
        .project
        .meta
        .columns
        .iter()
        .any(|column| column.source == "trivium-critical"));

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

    let loaded_with = load_project(
        &store,
        ProjectRequest {
            project_id: with.meta.id,
        },
    )
    .expect("load failed");
    assert!(
        loaded_with
            .project
            .meta
            .columns
            .iter()
            .any(|column| column.source == "trivium-memo"),
        "restoring annotations must not delete the source columns"
    );
    assert_eq!(
        loaded_with.columns.len(),
        loaded_without.columns.len(),
        "annotation restore must not change the data column set"
    );
}

fn write_jsonl(root: &Path) -> PathBuf {
    let path = root.join("pointers.jsonl");
    let lines = [
        r#"{"a.b":1,"a":{"b":2},"__rowid":"source-row","trivium-memo":"source memo","only_later":null,"arr":[1,{"x":2}],"empty":""}"#,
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
    let summary = create(&store, &path, Some(false));
    let id = summary.meta.id;
    let loaded = load_project(&store, ProjectRequest { project_id: id }).expect("load failed");

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    let sources: Vec<&str> = loaded
        .project
        .meta
        .columns
        .iter()
        .map(|column| column.source.as_str())
        .collect();
    assert_eq!(
        sources,
        vec![
            "/a.b",
            "/a/b",
            "/__rowid",
            "/trivium-memo",
            "/only_later",
            "/arr",
            "/empty"
        ]
    );
    let labels: Vec<&str> = loaded
        .project
        .meta
        .columns
        .iter()
        .map(|column| column.label.as_str())
        .collect();
    assert_eq!(
        labels,
        vec![
            "a.b",
            "a/b",
            "__rowid",
            "trivium-memo",
            "only_later",
            "arr",
            "empty"
        ]
    );
    let ids: Vec<&str> = loaded.columns.iter().map(String::as_str).collect();
    assert_eq!(
        ids,
        vec!["c000001", "c000002", "c000003", "c000004", "c000005", "c000006", "c000007"]
    );
    assert!(!loaded.columns.iter().any(|id| id == "__original"));
    assert!(!loaded_rows[0].cells.contains_key("__original"));

    let literal = "c000001".to_string();
    let nested = "c000002".to_string();
    assert_eq!(loaded_rows.len(), 3, "the empty object is one row");
    assert_eq!(common::cell_text(&loaded_rows[0], &literal), Some("1"));
    assert_eq!(common::cell_text(&loaded_rows[0], &nested), Some("2"));
    assert_eq!(common::cell_text(&loaded_rows[2], &literal), Some("3"));
    assert_eq!(common::cell_text(&loaded_rows[2], &nested), Some("4"));

    let collision = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                condition: Some(condition(&literal, "3")),
                ..Default::default()
            },
            ..Default::default()
        },
    );
    assert_eq!(collision.total_filtered_rows, 1);
    assert_eq!(collision.rows[0].row_index, 2);
    assert_eq!(common::cell_text(&collision.rows[0], &nested), Some("4"));

    let sorted = query(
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
    assert_eq!(records[1], json!({}));
    let first = records[0].as_object().expect("first record object");
    assert_eq!(first.get("a.b"), Some(&json!(1)));
    assert_eq!(
        first.get("a").and_then(|value| value.get("b")),
        Some(&json!(2))
    );
    assert_eq!(first.get("__rowid"), Some(&json!("source-row")));
    assert_eq!(first.get("trivium-memo"), Some(&json!("source memo")));
    assert_eq!(first.get("only_later"), Some(&Value::Null));
    assert_eq!(first.get("arr"), Some(&json!([1, {"x": 2}])));

    let destination = root.join("jsonl-export.csv");
    let rows = export(&store, id, &destination, None);
    assert_eq!(rows.len(), 4, "header plus three records");
    let header = &rows[0];
    assert!(header.contains(&"a.b".to_string()));
    assert!(header.contains(&"a/b".to_string()));
    assert!(
        !header.iter().any(|name| name == "__original"),
        "the internal original record column must not be exported"
    );
    let literal_index = header.iter().position(|name| name == "a.b").unwrap();
    let nested_index = header.iter().position(|name| name == "a/b").unwrap();
    assert_eq!(rows[1][literal_index], "1");
    assert_eq!(rows[1][nested_index], "2");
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

    // Header line 1; the first record starts on line 2 and spans lines 2-3
    // because of the embedded newline; the second record starts on line 4.
    let csv_path = root.join("records.csv");
    fs::write(&csv_path, "id,msg\n0,\"line\nbreak\"\n1,ok\n").expect("write csv");
    let csv_id = create(&store, &csv_path, None).meta.id;
    assert_eq!(source_records(&store, csv_id), vec![2, 4]);

    // Blank JSONL lines are ignored as records but still advance the physical
    // line number used for errors.
    let jsonl_path = root.join("records.jsonl");
    fs::write(&jsonl_path, "{\"id\":1}\n\n{\"id\":2}\n").expect("write jsonl");
    let jsonl_id = create(&store, &jsonl_path, None).meta.id;
    assert_eq!(source_records(&store, jsonl_id), vec![1, 3]);

    // JSON array elements use their 1-based element number.
    let json_path = root.join("records.json");
    fs::write(&json_path, "[{\"id\":1},{\"id\":2}]").expect("write json");
    let json_id = create(&store, &json_path, None).meta.id;
    assert_eq!(source_records(&store, json_id), vec![1, 2]);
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
            let result = query(
                &store,
                meta.id,
                serde_json::from_value(json!({"search": search})).unwrap(),
            );
            assert_eq!(result.total_filtered_rows, 1, "{search}");
        }
    }
}
