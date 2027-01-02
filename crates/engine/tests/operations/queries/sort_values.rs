//! Sorting changes comparison keys, never the evidence displayed or exported.

use std::{fs, path::Path};
use trivium_engine::condition::{Condition, Node, Op};
use trivium_engine::ops::export::{export_project, ExportProjectPayload};
use trivium_engine::ops::rows::{locate_project_row, LocateRowPayload, QueryFilters, QuerySpec};
use trivium_engine::store::ProjectsStore;
use uuid::Uuid;

use crate::common;

fn sort(column: &str, direction: &str) -> QuerySpec {
    QuerySpec {
        sort_key: Some(column.into()),
        sort_direction: Some(direction.into()),
        ..Default::default()
    }
}

#[track_caller]
fn assert_sorted_values(
    store: &ProjectsStore,
    project: Uuid,
    column: &str,
    spec: QuerySpec,
    values: &[&str],
    expected: &[usize],
    destination: &Path,
) {
    let page = common::page(store, project, spec.clone(), 0, 100);
    assert_eq!(page.total_filtered_rows, expected.len(), "{destination:?}");
    assert_eq!(common::row_ids(&page), expected, "{destination:?}");
    let originals: Vec<_> = expected.iter().map(|&index| values[index]).collect();
    let displayed: Vec<_> = page
        .rows
        .iter()
        .map(|row| common::cell_text(row, column).unwrap())
        .collect();
    assert_eq!(displayed, originals, "{destination:?}");

    export_project(
        store,
        ExportProjectPayload {
            scope: Some("filtered".into()),
            spec,
            columns: Some(vec![column.into()]),
            include_annotations: Some(false),
            ..common::export_payload(project, destination)
        },
    )
    .unwrap();
    let (headers, exported) = common::read_csv(destination);
    assert_eq!(headers, ["value"], "{destination:?}");
    let exported: Vec<_> = exported.iter().map(|row| row[0].as_str()).collect();
    assert_eq!(exported, originals, "{destination:?}");
}

#[test]
fn source_numeric_spelling_is_shared_by_sort_and_ordered_conditions() {
    let root = tempfile::tempdir().unwrap();
    let values = [
        "1,2",
        "3",
        "12",
        "1\u{00a0}2",
        "1,,2",
        ",1",
        "1e,2",
        "1.5",
        "170141183460469231731687303715884105728",
        "170141183460469231731687303715884105729",
        "1.500000000000000000001",
        "1,000",
        "1\u{00a0}000",
        "12.0",
        "2.5e0",
        "1.50",
        ".5",
        "NaN",
    ];
    for extension in ["csv", "json"] {
        let source = root.path().join(format!("spellings.{extension}"));
        let bytes = if extension == "csv" {
            let mut writer = csv::Writer::from_writer(Vec::new());
            writer.write_record(["value"]).unwrap();
            for value in &values {
                writer.write_record([value]).unwrap();
            }
            writer.into_inner().unwrap()
        } else {
            serde_json::to_vec(
                &values
                    .iter()
                    .map(|value| serde_json::json!({"value": value}))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        fs::write(&source, &bytes).unwrap();
        let cases = root.path().join(format!("cases-{extension}"));
        let store = ProjectsStore::new(cases.clone()).unwrap();
        let project = common::import(&store, &source);
        let column = common::id(
            &common::column_ids(&store, project),
            if extension == "csv" {
                "value"
            } else {
                "/value"
            },
        );
        drop(store);
        let store = ProjectsStore::new(cases).unwrap();

        // Commas and embedded NBSP remain source text. Ordered predicates
        // already reject them, including superficially grouped numbers.
        for (op, bound, expected) in [
            (Op::Ge, "0", vec![1, 2, 7, 8, 9, 10, 13, 14, 15, 16]),
            (Op::Ge, "12", vec![2, 8, 9, 13]),
            (Op::Lt, "12", vec![1, 7, 10, 14, 15, 16]),
            (Op::Gt, "170141183460469231731687303715884105728", vec![9]),
        ] {
            let page = common::page(
                &store,
                project,
                common::filtered(QueryFilters {
                    condition: Some(Node::Condition(Condition {
                        column: column.clone(),
                        op,
                        values: vec![bound.into()],
                        negated: false,
                    })),
                    ..Default::default()
                }),
                0,
                100,
            );
            assert_eq!(page.total_filtered_rows, expected.len());
            assert_eq!(
                common::row_ids(&page),
                expected,
                "{extension}: {op:?} {bound}"
            );
        }

        for (direction, expected) in [
            (
                "asc",
                vec![16, 7, 15, 10, 14, 1, 2, 13, 8, 9, 5, 4, 11, 0, 6, 12, 3, 17],
            ),
            (
                "desc",
                vec![17, 3, 12, 6, 0, 11, 4, 5, 9, 8, 2, 13, 1, 14, 10, 7, 15, 16],
            ),
        ] {
            assert_sorted_values(
                &store,
                project,
                &column,
                sort(&column, direction),
                &values,
                &expected,
                &root.path().join(format!("{extension}-{direction}.csv")),
            );
        }
        assert_eq!(fs::read(&source).unwrap(), bytes);
    }
}

#[test]
fn internal_sort_ids_ignore_case_across_pages_location_and_export() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("values.csv");
    fs::write(&source, "value\n2\n1\n1\n").unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let project = common::import(&store, &source);
    let column = common::id(&common::column_ids(&store, project), "value");
    let uppercase = column.to_ascii_uppercase();
    assert_ne!(uppercase, column);
    for (direction, expected, first_position) in
        [("asc", vec![1, 2, 0], 2), ("desc", vec![0, 1, 2], 0)]
    {
        let spec = sort(&uppercase, direction);
        assert_sorted_values(
            &store,
            project,
            &column,
            spec.clone(),
            &["2", "1", "1"],
            &expected,
            &root.path().join(format!("uppercase-{direction}.csv")),
        );
        let middle = common::page(&store, project, spec.clone(), 1, 1);
        assert_eq!(middle.rows.len(), 1);
        assert_eq!(middle.rows[0].row_index, expected[1]);
        let location = locate_project_row(
            &store,
            LocateRowPayload {
                project_id: project,
                row_index: 0,
                spec,
            },
        )
        .unwrap();
        assert_eq!(location.position, Some(first_position));
        assert_eq!(location.total_filtered_rows, 3);
    }
}

#[test]
fn exact_numeric_and_datetime_sort_survive_reopen_and_export_original_spellings() {
    let root = tempfile::tempdir().unwrap();
    for (name, values, ascending, descending) in [
        (
            "datetime",
            vec![
                "2026-11-14T01:00:00Z",
                "2026-11-14T09:00:00+09:00",
                "2026/11/14 00:00:00.000000001",
                "2026-11-14T00:00:00.000000000Z",
            ],
            vec![1, 3, 2, 0],
            vec![0, 2, 1, 3],
        ),
        (
            "numeric",
            vec![
                "10.5",
                "2.5",
                "9007199254740993.000000000000000001",
                "9007199254740993.000000000000000000",
                "170141183460469231731687303715884105729",
                "170141183460469231731687303715884105728",
                "2.50e0",
            ],
            vec![1, 6, 0, 3, 2, 5, 4],
            vec![4, 5, 2, 3, 0, 1, 6],
        ),
    ] {
        let source = root.path().join(format!("{name}.csv"));
        let source_bytes = format!("value\n{}\n", values.join("\n"));
        fs::write(&source, &source_bytes).unwrap();
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let project = common::import(&store, &source);
        let column = common::id(&common::column_ids(&store, project), "value");
        drop(store);

        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        for (direction, expected) in [("asc", ascending), ("desc", descending)] {
            assert_sorted_values(
                &store,
                project,
                &column,
                sort(&column, direction),
                &values,
                &expected,
                &root.path().join(format!("{name}-{direction}-export.csv")),
            );
        }
        assert_eq!(fs::read_to_string(&source).unwrap(), source_bytes);
    }
    root.close().unwrap();
}
