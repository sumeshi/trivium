use crate::bound_eval;
use bound_eval::search_to_node;
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use std::collections::HashMap;

use polars::prelude::*;
use trivium_engine::{
    condition::{Condition, Group, GroupKind, Node, Op},
    jobs::{queue_job, request_cancel, JobContext, JobKind},
    models::FlagEntry,
    ops::rows::{resolve_target, QuerySpec},
};

fn general(node: Node) -> Node {
    Node::Group(Group {
        kind: GroupKind::And,
        children: vec![Node::Group(Group {
            kind: GroupKind::Or,
            children: vec![node],
        })],
    })
}

fn columns(frame: &DataFrame) -> Vec<String> {
    frame
        .get_column_names()
        .into_iter()
        .map(ToString::to_string)
        .collect()
}

fn entry(flag: &str, bookmarked: bool) -> FlagEntry {
    FlagEntry {
        flag: flag.into(),
        memo: None,
        tags: vec!["review".into()],
        bookmarked,
    }
}

#[test]
fn simple_and_or_matches_general_evaluation_with_scopes_and_null_chunks() {
    let mut first = Series::new(
        "first".into(),
        [Some("PowerShell"), None, Some("power"), Some("foo bar")],
    );
    first
        .append(&Series::new(
            "first".into(),
            [Some("ΟΣ"), Some("İstanbul"), Some("aaaab"), None],
        ))
        .unwrap();
    let mut second = Series::new(
        "second".into(),
        [
            Some("event"),
            Some("powershell EVENT"),
            Some("shell event"),
            None,
        ],
    );
    second
        .append(&Series::new(
            "second".into(),
            [Some("β"), Some("event"), Some(""), Some("POWERSHELL EVENT")],
        ))
        .unwrap();
    let frame = DataFrame::new_infer_height(vec![first.into(), second.into()]).unwrap();
    let flags = HashMap::from([
        (0, entry("critical", true)),
        (4, entry("safe", false)),
        (7, entry("critical", true)),
    ]);
    for search in [
        "powershell event",
        "powershell event -missing",
        "powershell|event",
        "powershell|event|missing",
        "-powershell event",
        "-powershell|-event",
        "first:powershell second:event",
        "first:powershell|second:event",
        "\"powershell event\"|ΟΣ",
        "ς|i",
        "powershell|event foo",
        "@tag:review event",
    ] {
        let node = (!search.starts_with("@tag:")).then(|| search_to_node(search).unwrap().unwrap());
        for scope in [
            None,
            Some(vec![]),
            Some(vec!["first".into()]),
            Some(vec!["second".into()]),
        ] {
            for (flag_filter, bookmarked_only) in [
                (None, None),
                (Some("critical"), None),
                (Some("none"), None),
                (None, Some(true)),
            ] {
                let query = |condition| {
                    resolve_target(
                        &frame,
                        &QuerySpec {
                            filters: QueryFilters {
                                condition: Some(condition),
                                search_columns: scope.clone(),
                                flag_filter: flag_filter.map(ToString::to_string),
                                bookmarked_only,
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                        &columns(&frame),
                        &flags,
                        &JobContext::none(),
                    )
                    .unwrap()
                };
                if let Some(node) = &node {
                    assert_eq!(
                        query(node.clone()),
                        query(general(node.clone())),
                        "{search}, {scope:?}, {flag_filter:?}"
                    );
                } else {
                    let result = resolve_target(
                        &frame,
                        &QuerySpec {
                            filters: QueryFilters {
                                search: Some(search.into()),
                                search_columns: scope.clone(),
                                flag_filter: flag_filter.map(ToString::to_string),
                                bookmarked_only,
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                        &columns(&frame),
                        &flags,
                        &JobContext::none(),
                    )
                    .unwrap();
                    assert!(result.filtered.iter().all(|row| flags.contains_key(row)));
                }
            }
        }
    }
    for kind in [GroupKind::And, GroupKind::Or] {
        let node = Node::Group(Group {
            kind,
            children: vec![],
        });
        let query = |condition| {
            resolve_target(
                &frame,
                &QuerySpec {
                    filters: QueryFilters {
                        condition: Some(condition),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                &columns(&frame),
                &flags,
                &JobContext::none(),
            )
            .unwrap()
        };
        assert_eq!(query(node.clone()), query(general(node)));
    }
}

#[test]
fn typed_columns_keep_the_general_text_adapter() {
    let frame = DataFrame::new_infer_height(vec![
        Series::new("number".into(), [7i64, 8, 9]).into(),
        Series::new("text".into(), [Some("event"), Some("powershell"), None]).into(),
    ])
    .unwrap();
    for search in [
        "7 event",
        "9|powershell",
        "-7 -event",
        "number:8 text:powershell",
    ] {
        let node = search_to_node(search).unwrap().unwrap();
        let query = |condition| {
            resolve_target(
                &frame,
                &QuerySpec {
                    filters: QueryFilters {
                        condition: Some(condition),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                &columns(&frame),
                &HashMap::new(),
                &JobContext::none(),
            )
            .unwrap()
        };
        assert_eq!(query(node.clone()), query(general(node)));
    }
}

#[test]
fn no_eligible_rows_still_validate_conditions_and_observe_cancellation() {
    let frame =
        DataFrame::new_infer_height(vec![Series::new("text".into(), ["powershell event"]).into()])
            .unwrap();
    for node in [
        Node::Condition(Condition {
            column: "missing".into(),
            op: Op::Contains,
            values: vec!["x".into()],
            negated: false,
        }),
        Node::Condition(Condition {
            column: "text".into(),
            op: Op::Regex,
            values: vec!["[".into()],
            negated: false,
        }),
        Node::Condition(Condition {
            column: "text".into(),
            op: Op::Gt,
            values: vec!["invalid bound".into()],
            negated: false,
        }),
    ] {
        assert!(resolve_target(
            &frame,
            &QuerySpec {
                filters: QueryFilters {
                    condition: Some(node),
                    flag_filter: Some("critical".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            &columns(&frame),
            &HashMap::new(),
            &JobContext::none()
        )
        .is_err());
    }
    let guard = queue_job(JobKind::Query, None).unwrap();
    request_cancel(guard.info().id);
    let result = resolve_target(
        &frame,
        &QuerySpec {
            filters: QueryFilters {
                search: Some("-missing event".into()),
                flag_filter: Some("critical".into()),
                ..Default::default()
            },
            ..Default::default()
        },
        &columns(&frame),
        &HashMap::new(),
        &JobContext::with_job(guard, None),
    );
    assert_eq!(result.unwrap_err().to_string(), "Cancelled.");
}

#[test]
fn annotation_prefilter_keeps_source_ids_and_tags_across_reader_batches() {
    use trivium_engine::{
        ops::{
            flags::{update_annotation, UpdateAnnotationPayload},
            rows::{query_project_rows, QueryRowsPayload},
        },
        store::ProjectsStore,
    };

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("input.csv");
    std::fs::write(&path, format!("text\n{}", "event\n".repeat(16_400))).unwrap();
    let store = ProjectsStore::new(directory.path().join("cases")).unwrap();
    let id = crate::common::import(&store, &path);
    let expected = vec![8191, 8192, 16_384];
    for index in &expected {
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index: *index,
                patch: AnnotationPatch {
                    flag: Some("critical".into()),
                    tags: Some(vec!["review".into()]),
                    bookmarked: Some(true),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    for search in [
        None,
        Some("-missing event"),
        Some("@tag:review event"),
        Some("-missing|-absent"),
    ] {
        for (flag_filter, bookmarked_only) in [(Some("critical"), None), (None, Some(true))] {
            let result = query_project_rows(
                &store,
                QueryRowsPayload {
                    project_id: id,
                    spec: QuerySpec {
                        filters: QueryFilters {
                            search: search.map(ToString::to_string),
                            flag_filter: flag_filter.map(ToString::to_string),
                            bookmarked_only,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    offset: Some(0),
                    limit: Some(10),
                },
            )
            .unwrap();
            assert_eq!(result.total_filtered_rows, 3);
            assert_eq!(result.annotated_filtered, 3);
            assert_eq!(result.annotated_total, 3);
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|row| row.row_index)
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
}

#[test]
fn typed_equality_and_its_complement_keep_json_types_and_absent_fields_distinct() {
    use serde_json::json;
    use trivium_engine::ops::rows::query_project_rows;

    let (root, store) = crate::common::workspace();
    let path = root.path().join("values.jsonl");
    std::fs::write(
        &path,
        r#"{"v":"1"}
{"v":1}
{"v":"alpha"}
{"v":null}
{}
"#,
    )
    .unwrap();
    let id = crate::common::import(&store, &path);
    let column = &crate::common::column_ids(&store, id)["/v"];
    let text = |op: &str| json!({"column":column, "op":op, "values":["1"]});
    let kind =
        |negated| json!({"column":column, "op":"kind", "values":["string"], "negated":negated});
    for (join, children, expected) in [
        ("and", [text("eq"), kind(false)], vec![0]),
        ("and", [kind(false), text("in")], vec![0]),
        ("or", [text("ne"), kind(true)], vec![1, 2, 3, 4]),
        ("and", [text("eq"), kind(true)], vec![1]),
        ("or", [text("eq"), kind(false)], vec![0, 1, 2]),
    ] {
        let payload = json!({
            "projectId": id, "condition": {"kind": join, "children":children}
        });
        let result = query_project_rows(&store, serde_json::from_value(payload).unwrap()).unwrap();
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            expected
        );
    }
}
