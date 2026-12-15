//! Unscoped conditions keep the original selected text for exact and regex ops.

use serde_json::json;
use std::fs;

use trivium_engine::{
    annotation::AnnotationPatch,
    condition::{Condition, Node, Op},
    ops::{
        bulk::{bulk_preview, BulkAnnotatePayload},
        export::{export_project, ExportProjectPayload},
        projects::{
            create_project,
            datetime_format::{save_datetime_format, DateTimeFormatRequest},
            CreateProjectPayload,
        },
        rows::{query_project_rows, QueryFilters, QueryRowsPayload, QuerySpec},
    },
    store::ProjectsStore,
};

use crate::common;

#[test]
fn empty_text_matches_only_present_cells_even_when_joining_columns() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("case.jsonl");
    fs::write(
        &source,
        concat!(
            "{\"value\":\"\",\"other\":null}\n",
            "{\"value\":null}\n",
            "{\"other\":\"\"}\n",
            "{}\n",
            "{\"value\":\"text\",\"other\":\"\"}\n",
        ),
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().join("projects")).unwrap();
    let project_id = create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    let columns = common::column_ids(&store, project_id);
    let value = common::id(&columns, "/value");
    let other = common::id(&columns, "/other");
    let single = std::slice::from_ref(&value);
    let joined = &[value.clone(), other][..];
    for (column, scope, op, negated, expected) in [
        (value.as_str(), joined, Op::Regex, false, vec![0]),
        (value.as_str(), joined, Op::Regex, true, vec![1, 2, 3, 4]),
        ("", single, Op::Eq, false, vec![0]),
        ("", single, Op::In, false, vec![0]),
        ("", single, Op::Ne, false, vec![1, 2, 3, 4]),
        ("", joined, Op::Eq, false, vec![0, 2]),
        ("", joined, Op::In, false, vec![0, 2]),
        ("", joined, Op::Ne, false, vec![1, 3, 4]),
        ("", joined, Op::Eq, true, vec![1, 3, 4]),
        ("", joined, Op::Regex, false, vec![0, 2]),
        ("", joined, Op::Regex, true, vec![1, 3, 4]),
    ] {
        let spec = QuerySpec {
            filters: QueryFilters {
                search_columns: Some(scope.to_vec()),
                condition: Some(Node::Condition(Condition {
                    column: column.into(),
                    op,
                    values: vec![if op == Op::Regex { "^$" } else { "" }.into()],
                    negated,
                })),
                ..Default::default()
            },
            ..Default::default()
        };
        let page = query_project_rows(
            &store,
            QueryRowsPayload {
                project_id,
                spec: spec.clone(),
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        assert_eq!(
            page.rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            expected,
            "{op:?} scope={scope:?} negated={negated}"
        );
        let preview = bulk_preview(
            &store,
            BulkAnnotatePayload {
                project_id,
                target: "filtered".into(),
                row_indices: None,
                spec,
                patch: AnnotationPatch {
                    flag: Some("critical".into()),
                    ..Default::default()
                },
                preview_token: None,
            },
        )
        .unwrap();
        assert_eq!(preview.count, expected.len());
    }
}

#[test]
fn a_single_search_column_uses_its_saved_datetime_format() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("timestamps.csv");
    fs::write(&path, "stamp,key\n2026-04-12,alpha\n2026-12-04,beta\n").unwrap();
    let store = ProjectsStore::new(root.path().join("projects")).unwrap();
    let meta = create_project(
        &store,
        serde_json::from_value(json!({"path":path})).unwrap(),
    )
    .unwrap()
    .meta;
    let stamp = &meta.columns[0].id;
    let query = |scope: Vec<String>| {
        query_project_rows(
            &store,
            serde_json::from_value(json!({
                "projectId":meta.id, "searchColumns":scope,
                "condition":{"kind":"and","children":[
                    {"column":"", "op":"ge", "values":["2026-07-01"]},
                    {"column":meta.columns[1].id, "op":"regex", "values":["."]}
                ]},
            }))
            .unwrap(),
        )
        .unwrap()
    };
    let before = query(vec![stamp.clone()]);
    assert_eq!(before.rows[0].row_index, 1);
    assert!(before.result_token.is_some());
    save_datetime_format(
        &store,
        DateTimeFormatRequest {
            project_id: meta.id,
            column_id: stamp.clone(),
            pattern: Some("yyyy-dd-MM".into()),
        },
    )
    .unwrap();
    for scope in [
        vec![stamp.clone()],
        vec![stamp.clone(), stamp.to_ascii_uppercase()],
    ] {
        let page = query(scope);
        assert_ne!(before.result_token, page.result_token);
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0].row_index, 0);
    }
}

#[test]
fn unscoped_exact_and_regex_conditions_preserve_case_across_query_export_and_bulk() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("case.csv");
    fs::write(
        &source,
        "id,value,ignored\n0,Alpha,Noise\n1,alpha,Alpha\n2,Other,Alpha\n",
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().join("projects")).unwrap();
    let project = create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    let columns = common::column_ids(&store, project);
    let value = common::id(&columns, "value");
    let id = common::id(&columns, "id");

    for (index, (op, text, negated, expected)) in [
        (Op::Eq, "Alpha", false, vec![0]),
        (Op::Ne, "Alpha", false, vec![1, 2]),
        (Op::In, "Alpha", false, vec![0]),
        (Op::Eq, "Alpha", true, vec![1, 2]),
        (Op::Regex, "^Alpha$", false, vec![0]),
        (Op::Regex, "^Alpha$", true, vec![1, 2]),
        (Op::Regex, "(?i)^Alpha$", false, vec![0, 1]),
        (Op::Contains, "ALPHA", false, vec![0, 1]),
    ]
    .into_iter()
    .enumerate()
    {
        let spec = QuerySpec {
            filters: QueryFilters {
                search_columns: Some(vec![value.clone()]),
                condition: Some(Node::Condition(Condition {
                    column: String::new(),
                    op,
                    values: vec![text.into()],
                    negated,
                })),
                ..Default::default()
            },
            ..Default::default()
        };
        let query = query_project_rows(
            &store,
            QueryRowsPayload {
                project_id: project,
                spec: spec.clone(),
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        assert_eq!(
            query
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            expected,
            "{op:?} {text:?}, negated={negated}: original case and selected scope"
        );
        assert_eq!(query.total_filtered_rows, expected.len());

        let destination = root.path().join(format!("case-{index}.csv"));
        let exported = export_project(
            &store,
            ExportProjectPayload {
                allow_overwrite: false,
                project_id: project,
                destination: destination.to_string_lossy().into_owned(),
                scope: Some("filtered".into()),
                spec: spec.clone(),
                columns: Some(vec![id.clone()]),
                row_indices: None,
                include_annotations: Some(false),
            },
        )
        .unwrap();
        assert_eq!(exported.rows, expected.len());
        let exported_ids = csv::Reader::from_path(destination)
            .unwrap()
            .records()
            .map(|record| record.unwrap()[0].parse::<usize>().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(exported_ids, expected);

        let bulk = bulk_preview(
            &store,
            BulkAnnotatePayload {
                project_id: project,
                target: "filtered".into(),
                row_indices: None,
                preview_token: None,
                spec,
                patch: AnnotationPatch {
                    flag: Some("critical".into()),
                    ..Default::default()
                },
            },
        )
        .unwrap();
        assert_eq!(bulk.count, expected.len());
    }
}

#[test]
fn joined_unicode_text_keeps_case_and_empty_cells_keep_existing_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("unicode.csv");
    fs::write(
        &source,
        "id,left,empty,right\n0,Älpha,,Ω\n1,älpha,,ω\n2,,,Älpha Ω\n3,Other,,Älpha Ω\n",
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().join("projects")).unwrap();
    let project = create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    let columns = common::column_ids(&store, project);
    let scope = ["left", "empty", "right"]
        .map(|source| common::id(&columns, source))
        .to_vec();
    for (op, text, expected) in [
        (Op::Eq, "Älpha Ω", vec![0, 2]),
        (Op::Regex, "^Älpha Ω$", vec![0, 2]),
        (Op::Regex, "(?i)^älpha ω$", vec![0, 1, 2]),
        // Contains still searches individual cells, so it does not cross the
        // left/right boundary in row 0 or row 1.
        (Op::Contains, "ÄLPHA Ω", vec![2, 3]),
        (Op::StartsWith, "ÄLPHA", vec![0, 1, 2]),
        (Op::EndsWith, "ω", vec![0, 1, 2, 3]),
    ] {
        let query = query_project_rows(
            &store,
            QueryRowsPayload {
                project_id: project,
                spec: QuerySpec {
                    filters: QueryFilters {
                        search_columns: Some(scope.clone()),
                        condition: Some(Node::Condition(Condition {
                            column: String::new(),
                            op,
                            values: vec![text.into()],
                            negated: false,
                        })),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        assert_eq!(
            query
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            expected,
            "{op:?} {text:?}"
        );
    }
}
