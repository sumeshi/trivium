use std::fs;
use trivium_engine::condition::{Condition, Group, GroupKind, Node, Op};
use trivium_engine::ops::export::{export_project, ExportProjectPayload};
use trivium_engine::ops::import_preview::{preview_import, PreviewImportPayload};
use trivium_engine::ops::rows::{QueryFilters, QuerySpec};
use trivium_engine::project_io::read_original_records;

use crate::common;

fn condition(column: &str, op: Op, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.to_string(),
        op,
        values: vec![value.to_string()],
        negated: false,
    })
}

#[test]
fn json_number_spelling_survives_preview_import_exact_search_and_csv_export() {
    let (root, store) = common::workspace();
    let numbers = ["1E3", "1e3", "1e+3", "-1E-003", "1.2300", "-0"];
    let records: Vec<_> = numbers
        .iter()
        .map(|number| format!(r#"{{"reading":{number},"array":[{number}]}}"#))
        .collect();

    for (name, source, expected) in [
        ("single.json", records[0].clone(), &numbers[..1]),
        ("array.json", format!("[{}]", records.join(",")), &numbers),
        ("line.jsonl", records.join("\n"), &numbers),
        ("line.ndjson", records.join("\n"), &numbers),
    ] {
        let path = root.path().join(name);
        fs::write(&path, source).unwrap();
        let preview = preview_import(PreviewImportPayload {
            path: path.to_string_lossy().into_owned(),
            delimiter: None,
            import_options: None,
            restore_annotations: None,
        })
        .unwrap();
        assert_eq!(preview.columns, ["reading", "array"], "{name}");
        assert_eq!(
            preview.rows,
            expected
                .iter()
                .map(|number| vec![Some((*number).to_owned()), Some(format!("[{number}]"))])
                .collect::<Vec<_>>(),
            "{name}"
        );

        let id = common::import(&store, &path);
        let columns = common::column_ids(&store, id);
        let reading = &columns["/reading"];
        let array = &columns["/array"];
        let rows = common::query(&store, id, QuerySpec::default());
        let originals = read_original_records(&store.project_dir(&id)).unwrap();
        for (index, number) in expected.iter().enumerate() {
            let cells = &rows.rows[index].cells;
            assert_eq!(cells[reading].text, preview.rows[index][0], "{name}");
            assert_eq!(cells[array].text, preview.rows[index][1], "{name}");
            assert_eq!(originals[index]["reading"].to_string(), *number, "{name}");
            let matched = common::query(
                &store,
                id,
                common::filtered(QueryFilters {
                    condition: Some(condition(reading, Op::Eq, number)),
                    ..Default::default()
                }),
            );
            assert_eq!(matched.total_filtered_rows, 1, "{name}: {number}");
            assert_eq!(matched.rows[0].row_index, index, "{name}: {number}");
        }

        let output = root.path().join(format!("{name}.csv"));
        export_project(
            &store,
            ExportProjectPayload {
                columns: Some(vec![reading.clone()]),
                include_annotations: Some(false),
                ..common::export_payload(id, &output)
            },
        )
        .unwrap();
        let (headers, exported) = common::read_csv(&output);
        assert_eq!(headers, ["reading"], "{name}");
        assert_eq!(exported.len(), expected.len(), "{name}");
        for (row, number) in exported.iter().zip(expected) {
            assert_eq!(row, &[*number], "{name}");
        }
    }
}

#[test]
fn csv_cell_text_is_stored_and_exported_verbatim() {
    let (root, store) = common::workspace();
    let csv = root.path().join("values.csv");
    fs::write(
        &csv,
        "id,n,ts,note\n\
         00123,9007199254740993,2024-01-01T00:00:01.123456789,\"a,b\"\n\
         00000,18446744073709551615,2024-01-02,  padded  \n\
         ,-9223372036854775808,2024-01-03,\"line1\nline2\"\n",
    )
    .expect("write csv");
    let (headers, expected) = common::read_csv(&csv);
    let id = common::import(&store, &csv);
    let ids = common::column_ids(&store, id);
    let response = common::query(&store, id, QuerySpec::default());
    assert_eq!(response.total_rows, 3);
    assert_eq!(response.rows.len(), expected.len());
    for (row, values) in response.rows.iter().zip(&expected) {
        for (name, value) in headers.iter().zip(values) {
            assert_eq!(
                row.cells[&ids[name]].text.as_ref(),
                Some(value),
                "row {} {name}",
                row.row_index
            );
        }
    }

    let destination = root.path().join("out.csv");
    export_project(&store, common::export_payload(id, &destination)).expect("export");
    let (exported_headers, exported) = common::read_csv(&destination);
    assert_eq!(exported_headers[6..], headers);
    assert_eq!(exported.len(), expected.len());
    for (row, original) in exported.iter().zip(expected) {
        assert_eq!(row[6..], original);
    }
}

#[test]
fn single_column_csv_preserves_sparse_rows_and_a_literal_leading_bom_in_its_header() {
    let (root, store) = common::workspace();
    let source = root.path().join("sparse.jsonl");
    let header = "\u{feff}value";
    fs::write(
        &source,
        concat!(
            r#"{"rank":1,"\uFEFFvalue":"first"}"#,
            "\n",
            r#"{"rank":2}"#,
            "\n",
            r#"{"rank":3,"\uFEFFvalue":null}"#,
            "\n",
            r#"{"rank":4,"\uFEFFvalue":""}"#,
            "\n",
            r#"{"rank":5,"\uFEFFvalue":"last"}"#,
        ),
    )
    .unwrap();
    let id = common::import(&store, &source);
    let ids = common::column_ids(&store, id);
    for sorted in [false, true] {
        let path = root.path().join(format!("export-{sorted}.csv"));
        let export = export_project(
            &store,
            ExportProjectPayload {
                spec: QuerySpec {
                    sort_key: sorted.then(|| ids["/rank"].clone()),
                    sort_direction: Some("desc".into()),
                    ..Default::default()
                },
                columns: Some(vec![ids[&format!("/{header}")].clone()]),
                include_annotations: Some(false),
                ..common::export_payload(id, &path)
            },
        )
        .unwrap();
        assert_eq!(export.rows, 5);
        let restored = common::import(&store, &path);
        let restored_columns = common::column_ids(&store, restored);
        let column = &restored_columns[header];
        let rows = common::rows(&store, restored);
        let values: Vec<_> = rows
            .iter()
            .map(|row| common::cell_text(row, column).unwrap())
            .collect();
        let mut expected = ["first", "", "", "", "last"];
        if sorted {
            expected.reverse();
        }
        assert_eq!(values, expected);
    }
}

#[test]
fn json_scalars_keep_exact_text_and_null_stays_null() {
    let (root, store) = common::workspace();
    let jsonl = root.path().join("values.jsonl");
    let records = [
        r#"{"n": 9007199254740993, "u": 18446744073709551615, "small": -9223372036854775808}"#,
        r#"{"n": 170141183460469231731687303715884105728, "u": 1.5, "small": null}"#,
        r#"{"n": "", "u": true, "small": [1, 2], "only_later": {}}"#,
    ];
    fs::write(&jsonl, records.join("\n") + "\n").unwrap();
    let id = common::import(&store, &jsonl);
    let ids = common::column_ids(&store, id);
    let response = common::query(&store, id, QuerySpec::default());
    assert_eq!(response.total_rows, 3);
    assert_eq!(response.rows.len(), records.len());
    for (column, expected) in [
        (
            "/n",
            [
                Some("9007199254740993"),
                Some("170141183460469231731687303715884105728"),
                Some(""),
            ],
        ),
        (
            "/u",
            [Some("18446744073709551615"), Some("1.5"), Some("true")],
        ),
        (
            "/small",
            [Some("-9223372036854775808"), None, Some("[1,2]")],
        ),
        ("/only_later", [None, None, Some("{}")]),
    ] {
        for (row, value) in response.rows.iter().zip(expected) {
            assert_eq!(
                row.cells[&ids[column]].text.as_deref(),
                value,
                "row {} {column}",
                row.row_index
            );
        }
    }
    let originals = read_original_records(&store.project_dir(&id)).unwrap();
    assert_eq!(
        originals,
        records.map(|s| serde_json::from_str::<serde_json::Value>(s).unwrap())
    );
    assert_eq!(
        originals[1]["n"].to_string(),
        "170141183460469231731687303715884105728"
    );
}

#[test]
fn adjacent_long_integers_compare_without_rounding() {
    let (root, store) = common::workspace();
    let csv = root.path().join("longs.csv");
    fs::write(
        &csv,
        "n\n9007199254740993\n9007199254740992\n18446744073709551615\n18446744073709551614\n",
    )
    .expect("write csv");
    let id = common::import(&store, &csv);
    let ids = common::column_ids(&store, id);
    let n = ids.get("n").expect("n");

    let hits = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            condition: Some(condition(n, Op::Gt, "9007199254740992")),
            ..Default::default()
        }),
    );
    assert_eq!(hits.total_filtered_rows, 3);
    assert_eq!(common::row_ids(&hits), [0, 2, 3]);

    let sorted = common::query(
        &store,
        id,
        QuerySpec {
            sort_key: Some(n.clone()),
            sort_direction: Some("asc".to_string()),
            ..Default::default()
        },
    );
    let ordered: Vec<&str> = sorted
        .rows
        .iter()
        .map(|row| common::cell_text(row, n).unwrap())
        .collect();
    assert_eq!(
        ordered,
        vec![
            "9007199254740992",
            "9007199254740993",
            "18446744073709551614",
            "18446744073709551615"
        ],
        "adjacent long integers keep their own order"
    );
}

#[test]
fn decimals_and_large_numeric_comparisons_preserve_exact_source_values() {
    let (root, store) = common::workspace();
    let csv = root.path().join("mixed.csv");
    fs::write(&csv, "n\n1.5\n170141183460469231731687303715884105728\n").expect("write csv");
    let id = common::import(&store, &csv);
    let ids = common::column_ids(&store, id);
    let n = ids.get("n").expect("n");

    for (op, expected) in [(Op::Gt, 2), (Op::Lt, 0), (Op::Ge, 2), (Op::Le, 0)] {
        let result = common::query(
            &store,
            id,
            common::filtered(QueryFilters {
                condition: Some(condition(n, op, "1")),
                ..Default::default()
            }),
        );
        assert_eq!(result.total_filtered_rows, expected, "{op:?}");
    }

    // Text equality still works without any numeric conversion.
    let by_text = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            condition: Some(Node::Group(Group {
                kind: GroupKind::Or,
                children: vec![
                    condition(n, Op::Eq, "1.5"),
                    condition(n, Op::Eq, "170141183460469231731687303715884105728"),
                ],
            })),
            ..Default::default()
        }),
    );
    assert_eq!(by_text.total_filtered_rows, 2);
}
