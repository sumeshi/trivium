//! Calendar grouping shares query scopes and produces exact datetime drill-downs.
use std::{collections::HashMap, fs, path::PathBuf};
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use serde_json::{json, Value};
use trivium_engine::{
    analysis::group_time::GroupGranularity,
    condition::{Condition, Group, GroupKind, Node, Op},
    jobs::JobContext,
    models::{CellKind, ProjectMeta},
    ops::{
        self,
        group::{open_group_csv, GroupTreeNode, GroupTreePayload, GroupTreeResponse},
        projects::ProjectRequest,
        rows::{QueryRowsPayload, QuerySpec},
    },
    store::ProjectsStore,
};
use uuid::Uuid;

use crate::common;

fn setup(
    rows: &[Value],
) -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    HashMap<String, String>,
) {
    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    fs::write(
        &path,
        rows.iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n"),
    )
    .unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    (root, store, id, ids)
}

fn exact_group(store: &ProjectsStore, id: Uuid, columns: &[&str]) -> ProjectMeta {
    let request = serde_json::from_value(json!({"projectId":id, "groupColumns":columns})).unwrap();
    open_group_csv(store, request, &JobContext::none())
        .unwrap()
        .meta
}

fn payload(
    id: Uuid,
    columns: Vec<String>,
    granularities: Vec<GroupGranularity>,
) -> GroupTreePayload {
    GroupTreePayload {
        project_id: id,
        spec: QuerySpec::default(),
        group_columns: columns,
        group_granularities: granularities,
        time_column: None,
    }
}

fn predicate(column: &str, op: Op, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.into(),
        op,
        values: vec![value.into()],
        negated: false,
    })
}

fn query_total(store: &ProjectsStore, id: Uuid, condition: Option<Node>) -> usize {
    ops::rows::query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            offset: None,
            limit: None,
            spec: QuerySpec {
                filters: QueryFilters {
                    condition,
                    ..Default::default()
                },
                sort_key: None,
                sort_direction: None,
            },
        },
    )
    .unwrap()
    .total_filtered_rows
}

fn fixture() -> Vec<Value> {
    vec![
        json!({"parent":"alpha", "ts":"2026-11-14T23:59:59.999999999Z"}),
        json!({"parent":"alpha", "ts":"2026-11-15T08:59:59.999999999+09:00"}),
        json!({"parent":"alpha", "ts":"2026-11-15T00:00:00Z"}),
        json!({"parent":"beta", "ts":"2026-11-15T00:00:00.000000001Z"}),
        json!({"parent":"alpha", "ts":null}),
        json!({"parent":"alpha"}),
        json!({"parent":"alpha", "ts":""}),
        json!({"parent":"alpha", "ts":" \t "}),
        json!({"parent":"beta", "ts":"2026/11/14 02:03:04.123456789"}),
    ]
}

#[test]
fn nested_day_groups_share_offsets_and_drill_down_across_nanosecond_edges() {
    let rows = fixture();
    let (root, store, id, ids) = setup(&rows);
    let parent = common::id(&ids, "/parent");
    let timestamp = common::id(&ids, "/ts");
    let days = ops::group::group_tree(
        &store,
        payload(id, vec![timestamp.clone()], vec![GroupGranularity::Day]),
    )
    .unwrap();
    for node in &days.nodes {
        if node.range.is_some() {
            assert_eq!(node.value_kind, None);
        } else if node.count == 2 {
            assert_eq!(node.value_kind, Some(CellKind::Null));
        } else {
            assert_eq!(node.value_kind, Some(CellKind::String));
        }
    }
    let mut nested = payload(
        id,
        vec![parent.clone(), timestamp.clone()],
        vec![GroupGranularity::Exact, GroupGranularity::Day],
    );
    nested.time_column = Some(timestamp.clone());
    let response = ops::group::group_tree(&store, nested).unwrap();
    assert_eq!(response.total, 9);
    assert_eq!(
        response.nodes.iter().map(|node| node.count).sum::<usize>(),
        9
    );
    for node in &response.nodes {
        assert_eq!(
            node.children.iter().map(|child| child.count).sum::<usize>(),
            node.count
        );
        for child in node.children.iter().filter(|child| child.range.is_some()) {
            let range = child.range.as_ref().unwrap();
            let conditions = Node::Group(Group {
                kind: GroupKind::And,
                children: vec![
                    predicate(&parent, Op::Eq, &node.label),
                    predicate(&timestamp, Op::Ge, &range.start),
                    predicate(&timestamp, Op::Lt, &range.end),
                ],
            });
            assert_eq!(
                query_total(&store, id, Some(conditions)),
                child.count,
                "{} / {}",
                node.label,
                child.label
            );
        }
    }
    let alpha = response
        .nodes
        .iter()
        .find(|node| node.label == "alpha")
        .unwrap();
    assert_eq!(alpha.count, 7);
    let day = alpha
        .children
        .iter()
        .find(|child| child.label == "2026-11-14")
        .unwrap();
    assert_eq!(day.count, 2);
    let first = day.first.as_ref().unwrap();
    assert_eq!(first.timestamp, "2026-11-14T23:59:59.999999999Z");
    assert_eq!(
        (first.row_index, day.last.as_ref().unwrap().row_index),
        (0, 1)
    );
    assert!(alpha
        .children
        .iter()
        .filter(|child| child.range.is_none())
        .all(|child| child.first.is_none() && child.last.is_none()));
    assert_eq!(
        alpha
            .children
            .iter()
            .find(|child| child.label == "2026-11-15")
            .unwrap()
            .count,
        1
    );
    assert_eq!(
        alpha
            .children
            .iter()
            .find(|child| child.value_kind == Some(CellKind::Null))
            .unwrap()
            .count,
        2
    );
    assert_eq!(
        alpha
            .children
            .iter()
            .filter(|child| child.label.is_empty())
            .count(),
        2,
        "null and empty stay distinct"
    );
    let original = ops::rows::query_project_rows(
        &store,
        QueryRowsPayload {
            project_id: id,
            offset: Some(0),
            limit: Some(2),
            spec: QuerySpec::default(),
        },
    )
    .unwrap();
    assert_eq!(
        common::cell_text(&original.rows[0], &timestamp),
        rows[0]["ts"].as_str()
    );
    assert_eq!(
        common::cell_text(&original.rows[1], &timestamp),
        rows[1]["ts"].as_str()
    );
    root.close().unwrap();
}

#[test]
fn hour_groups_respect_search_flag_bookmark_and_condition_together() {
    let (root, store, id, ids) = setup(&fixture());
    let parent = common::id(&ids, "/parent");
    let timestamp = common::id(&ids, "/ts");
    for row_index in [0, 1] {
        common::annotate(
            &store,
            id,
            row_index,
            AnnotationPatch {
                flag: Some("critical".into()),
                bookmarked: Some(row_index == 0),
                ..Default::default()
            },
        )
        .unwrap();
    }
    let mut request = payload(id, vec![timestamp.clone()], vec![GroupGranularity::Hour]);
    request.spec.filters.search = Some("alpha".into());
    request.spec.filters.search_columns = Some(vec![parent]);
    request.spec.filters.flag_filter = Some("critical".into());
    request.spec.filters.bookmarked_only = Some(true);
    request.spec.filters.condition = Some(predicate(&timestamp, Op::Regex, "\\S"));
    let grouped = ops::group::group_tree(&store, request).unwrap();
    assert_eq!(grouped.total, 1);
    assert_eq!(grouped.nodes.len(), 1);
    assert_eq!(grouped.nodes[0].label, "2026-11-14T23:00Z");
    assert_eq!(grouped.nodes[0].count, 1);
    assert_eq!(
        grouped.nodes[0].range.as_ref().unwrap().end,
        "2026-11-15T00:00:00Z"
    );
    root.close().unwrap();
}

#[test]
fn invalid_times_are_reported_and_existing_filters_can_exclude_them() {
    let (root, store, id, ids) = setup(&[
        json!({"ts":"2026-11-14T12:00:00Z"}),
        json!({"ts":"not-a-date"}),
    ]);
    let timestamp = common::id(&ids, "/ts");
    let exact: GroupTreeResponse =
        ops::group::group_tree(&store, payload(id, vec![timestamp.clone()], vec![])).unwrap();
    assert_eq!(exact.total, 2);
    assert!(exact.nodes.iter().all(|node| node.range.is_none()));
    let error = ops::group::group_tree(
        &store,
        payload(id, vec![timestamp.clone()], vec![GroupGranularity::Day]),
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("row 2") && error.contains("recognized datetime"),
        "{error}"
    );
    assert!(
        !error.contains("not-a-date"),
        "do not dump source values into diagnostics"
    );
    let mut filtered = payload(id, vec![timestamp.clone()], vec![GroupGranularity::Day]);
    filtered.spec.filters.condition = Some(predicate(&timestamp, Op::Ne, "not-a-date"));
    let response = ops::group::group_tree(&store, filtered).unwrap();
    assert_eq!(response.total, 1);
    assert_eq!(response.nodes[0].label, "2026-11-14");
    let mismatch = ops::group::group_tree(
        &store,
        payload(
            id,
            vec![timestamp],
            vec![GroupGranularity::Day, GroupGranularity::Hour],
        ),
    )
    .unwrap_err()
    .to_string();
    assert!(mismatch.contains("matching granularity"), "{mismatch}");
    root.close().unwrap();
}

type Endpoint<'a> = (&'a str, usize);

fn endpoints(node: &GroupTreeNode) -> Option<(Endpoint<'_>, Endpoint<'_>)> {
    let first = node.first.as_ref()?;
    let last = node.last.as_ref()?;
    Some((
        (&first.timestamp, first.row_index),
        (&last.timestamp, last.row_index),
    ))
}

#[test]
fn observed_first_and_last_break_timestamp_ties_by_source_row() {
    let (root, store, id, ids) = setup(&[
        json!({"host":"alpha","ts":"2026-11-15T03:12:29.000000002Z","scope":"keep"}),
        json!({"host":"alpha","ts":"2026-11-15T03:12:04.000000001Z","scope":"keep"}),
        json!({"host":"alpha","ts":"2026-11-15T12:12:04.000000001+09:00","scope":"keep"}),
        json!({"host":"alpha","ts":"2026-11-15T12:12:29.000000002+09:00","scope":"keep"}),
        json!({"host":"alpha","ts":"2026-11-15T03:12:29.000000002Z","scope":"exclude"}),
    ]);
    let mut request = payload(id, vec![common::id(&ids, "/host")], vec![]);
    request.time_column = Some(common::id(&ids, "/ts"));
    request.spec.filters.search = Some("keep".into());
    request.spec.filters.search_columns = Some(vec![common::id(&ids, "/scope")]);

    let response = ops::group::group_tree(&store, request).unwrap();
    assert_eq!(response.total, 4);
    assert_eq!(response.nodes.len(), 1);
    assert_eq!(
        endpoints(&response.nodes[0]),
        Some((
            ("2026-11-15T03:12:04.000000001Z", 1),
            ("2026-11-15T03:12:29.000000002Z", 3)
        ))
    );
    root.close().unwrap();
}

#[test]
fn observed_endpoints_use_filtered_rows_and_exact_instants_at_every_level() {
    let (root, store, id, ids) = setup(&[
        json!({"provider":"A","channel":"System","ts":"2026-11-15T03:12:29.000000002Z","scope":"keep"}),
        json!({"provider":"A","channel":"System","ts":"2026-11-15T12:12:04.000000001+09:00","scope":"keep"}),
        json!({"provider":"A","channel":"System","ts":"2026-11-15T03:12:04.000000001Z","scope":"keep"}),
        json!({"provider":"A","channel":"System","ts":"not-a-date","scope":"keep"}),
        json!({"provider":"A","channel":"System","ts":"2026-11-15T00:00:00Z","scope":"exclude"}),
        json!({"provider":"A","channel":"Application","ts":"2026-11-15T04:00:00Z","scope":"keep"}),
        json!({"provider":"A","channel":"Invalid","ts":null,"scope":"keep"}),
        json!({"provider":"B","channel":"System","scope":"keep"}),
    ]);
    let timestamp = common::id(&ids, "/ts");
    let mut request = payload(
        id,
        vec![common::id(&ids, "/provider"), common::id(&ids, "/channel")],
        vec![],
    );
    request.spec.filters.search = Some("keep".into());
    request.spec.filters.search_columns = Some(vec![common::id(&ids, "/scope")]);
    request.time_column = Some(timestamp);
    let response = ops::group::group_tree(&store, request).unwrap();
    assert_eq!(response.total, 7);
    let [a, b] = response.nodes.as_slice() else {
        panic!("expected two providers")
    };
    assert_eq!(a.count, 6);
    assert_eq!(a.label, "A");
    assert_eq!(b.count, 1);
    assert!(endpoints(b).is_none());
    assert_eq!(
        endpoints(a),
        Some((
            ("2026-11-15T03:12:04.000000001Z", 1),
            ("2026-11-15T04:00:00Z", 5)
        ))
    );
    let [application, invalid, system] = a.children.as_slice() else {
        panic!("expected three channels")
    };
    assert_eq!(application.label, "Application");
    assert_eq!(
        endpoints(application),
        Some((("2026-11-15T04:00:00Z", 5), ("2026-11-15T04:00:00Z", 5)))
    );
    assert_eq!(invalid.label, "Invalid");
    assert_eq!(invalid.count, 1);
    assert!(endpoints(invalid).is_none());
    assert_eq!(system.label, "System");
    assert_eq!(system.count, 4);
    assert_eq!(
        endpoints(system),
        Some((
            ("2026-11-15T03:12:04.000000001Z", 1),
            ("2026-11-15T03:12:29.000000002Z", 0)
        ))
    );
    root.close().unwrap();
}

#[test]
fn grouped_csv_opens_sorted_leaf_rows_in_a_temporary_project() {
    let (root, store, id, ids) = setup(&[
        json!({"Provider":"A","Channel":"System","ts":"2015-03-22T14:34:48.921524200Z","scope":"keep"}),
        json!({"Provider":"A","Channel":"System","ts":"2015-03-22T23:33:53.237+09:00","scope":"keep"}),
        json!({"Provider":"A","Channel":"=raw,\ntext","ts":"2026-11-15T01:00:00Z","scope":"keep"}),
        json!({"Provider":"B","Channel":"(missing / null)","ts":null,"scope":"keep"}),
        json!({"Provider":"B","Channel":"","ts":null,"scope":"keep"}),
        json!({"Provider":"B","ts":null,"scope":"keep"}),
        json!({"Provider":"B","Channel":"Excluded","ts":"2026-11-15T00:00:00Z","scope":"exclude"}),
    ]);
    let request = serde_json::from_value(json!({
        "projectId": id,
        "groupColumns": [common::id(&ids, "/Provider"), common::id(&ids, "/Channel")],
        "timeColumn": common::id(&ids, "/ts"),
        "groupSortBy": "count",
        "groupSortDirection": "desc",
        "search": "keep",
        "searchColumns": [common::id(&ids, "/scope")]
    }))
    .unwrap();
    let project = open_group_csv(&store, request, &JobContext::none()).unwrap();
    assert!(ops::projects::is_temporary_project(
        &store,
        &project.meta.id
    ));
    assert_eq!(
        ops::projects::list_projects(&store).unwrap().projects.len(),
        1
    );
    assert_eq!(project.meta.total_records, 5);
    assert_eq!(
        project.meta.source_file_name.as_deref(),
        Some("groups-events.csv")
    );
    assert_eq!(
        project.meta.description.as_deref(),
        Some("Grouped filtered results from events.jsonl (6 rows)")
    );
    let derived_path = PathBuf::from(project.meta.source_path.as_ref().unwrap());
    let mut saved = csv::Reader::from_path(&derived_path).unwrap();
    let headers = [
        "Provider",
        "Channel (group)",
        "Count",
        "First seen",
        "Last seen",
    ];
    assert_eq!(saved.headers().unwrap().iter().collect::<Vec<_>>(), headers);
    let records = saved.records().collect::<Result<Vec<_>, _>>().unwrap();
    let rows: Vec<_> = records
        .iter()
        .map(|row| row.iter().collect::<Vec<_>>())
        .collect();
    assert_eq!(
        rows,
        [
            [
                "A",
                "System",
                "2",
                "2015-03-22T14:33:53.237000000Z",
                "2015-03-22T14:34:48.921524200Z"
            ],
            [
                "A",
                "=raw,\ntext",
                "1",
                "2026-11-15T01:00:00.000000000Z",
                "2026-11-15T01:00:00.000000000Z"
            ],
            ["B", "", "1", "", ""],
            ["B", "(missing / null) 2", "1", "", ""],
            ["B", "(missing / null)", "1", "", ""],
        ]
    );
    drop(saved);
    assert_eq!(project.meta.columns[0].source, "/Provider");
    let output_rows = common::rows(&store, project.meta.id);
    for (row, expected) in output_rows.iter().zip(rows) {
        for (column, expected) in project.meta.columns.iter().zip(expected) {
            let value = (expected != "(missing / null) 2").then_some(expected);
            assert_eq!(common::cell_text(row, &column.id), value);
        }
    }
    ops::projects::delete_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id,
        },
    )
    .unwrap();
    assert!(!derived_path.exists());
    assert_eq!(fs::read_dir(store.staging_root()).unwrap().count(), 0);
    root.close().unwrap();
}

#[test]
fn portable_rules_follow_exact_columns_but_not_calendar_labels_or_missing_markers() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("events.csv");
    fs::write(
        &path,
        concat!(
            "host,time,time (day UTC),Label (group),label\n",
            "A,2026-01-02,x,x,(missing / null)\n",
            "B,2026-01-02T10:10:42Z,x,x\n",
            "C,2026-01-02T12:30:45Z,x,x,present\n",
        ),
    )
    .unwrap();
    let source = ops::projects::create_project(
        &store,
        serde_json::from_value(json!({
            "path":path, "importOptions":{"recover":true}
        }))
        .unwrap(),
    )
    .unwrap()
    .meta;
    let ids = common::column_ids(&store, source.id);
    let grouped = |time: &str, exclude: &str| {
        let request = serde_json::from_value(json!({
            "projectId":source.id, "groupColumns":[ids["host"], ids["time"], ids["label"]],
            "groupGranularities":["exact", time, "exact"],
            "condition":{"column":ids["host"],"op":"ne","values":[exclude]}
        }))
        .unwrap();
        open_group_csv(&store, request, &JobContext::none())
            .unwrap()
            .meta
    };
    let original = grouped("exact", "B");
    let transformed = grouped("day", "A");
    let rules = root.path().join("rules.csv");
    let preset = root.path().join("view.json");
    for (name, value) in [
        ("time", "2026-01-02"),
        ("label", "(missing / null)"),
        ("host", "C"),
    ] {
        fs::write(
            &rules,
            format!("flag,tag,query,column,value\ncritical,check,,{name},{value}\n"),
        )
        .unwrap();
        ops::preset::save_preset(
            &store,
            serde_json::from_value(json!({
                "projectId":source.id, "destination":preset, "allowOverwrite":true,
                "condition":{"column":ids[name],"op":"eq","values":[value]}
            }))
            .unwrap(),
        )
        .unwrap();
        for (target, expected) in [(original.id, true), (transformed.id, name == "host")] {
            let ioc = ops::iocs::prepare_ioc_import(
                &store,
                ops::iocs::ImportIocsPayload {
                    project_id: target,
                    expected: vec![].into(),
                    path: rules.to_string_lossy().into_owned(),
                },
            );
            let view = ops::preset::load_preset(
                &store,
                ops::preset::LoadPresetPayload {
                    project_id: Some(target),
                    source: preset.to_string_lossy().into_owned(),
                },
            );
            assert_eq!(ioc.is_ok(), expected, "{name}");
            assert_eq!(view.is_ok(), expected, "{name}");
        }
    }
    assert_eq!(transformed.columns[1].source, "time (day UTC) (2)");
    assert_eq!(transformed.columns[2].source, "label (group) (2)");
}

#[test]
fn grouped_csv_preserves_a_leading_bom_character_in_the_first_header() {
    let (root, store, id, ids) = setup(&[json!({"\u{feff}Channel": "System"})]);
    let source_column = common::id(&ids, "/\u{feff}Channel");
    let project = exact_group(&store, id, &[&source_column]);
    let column = &project.columns[0];
    assert_eq!(column.label, "\u{feff}Channel");
    let rows = common::rows(&store, project.id);
    assert_eq!(common::cell_text(&rows[0], &column.id), Some("System"));
    root.close().unwrap();
}

#[test]
fn exact_json_groups_retain_pointers_for_presets_and_ioc_rules() {
    use serde_json::{from_value, json};
    let (root, store, id, ids) = setup(&[json!({"event":{"user":"alice"}})]);
    let group = exact_group(&store, id, &[&ids["/event/user"]]);
    assert_eq!(group.columns[0].source, "/event/user");
    assert_eq!(group.columns[0].label, "event/user");
    let preset = root.path().join("preset.json");
    ops::preset::save_preset(
        &store,
        from_value(json!({
            "projectId":id, "destination":preset, "sortKey":"c000001"
        }))
        .unwrap(),
    )
    .unwrap();
    ops::preset::load_preset(
        &store,
        from_value(json!({
            "projectId":group.id, "source":preset
        }))
        .unwrap(),
    )
    .unwrap();
    let rules = root.path().join("rules.csv");
    fs::write(
        &rules,
        "flag,tag,query,column,value\ncritical,test,,/event/user,alice\n",
    )
    .unwrap();
    ops::iocs::prepare_ioc_import(
        &store,
        from_value(json!({
            "projectId":group.id, "expected":[], "path":rules
        }))
        .unwrap(),
    )
    .unwrap();
}

#[test]
fn calendar_regrouping_recognizes_only_the_generated_missing_label() {
    let preview = |store: &ProjectsStore, id: Uuid, column: &str| {
        ops::projects::datetime_format::preview_datetime_format(
            store,
            serde_json::from_value(json!({"projectId":id, "columnId":column})).unwrap(),
        )
        .unwrap()
        .samples
    };
    let (root, store, id, ids) = setup(&[
        json!({"ts":"2026-01-02T10:00:00Z"}),
        json!({"ts":null}),
        json!({}),
    ]);
    let exact = exact_group(&store, id, &[&ids["/ts"]]);
    let days = |id, column| payload(id, vec![column], vec![GroupGranularity::Day]);
    let column = &exact.columns[0].id;
    let kinds = || {
        ops::projects::load_log_schema_with_job(&store, exact.id, &JobContext::none())
            .unwrap()
            .column_kinds
    };
    assert_eq!(kinds()[column], "datetime");
    trivium_engine::storage::remove_setting(&store.project_dir(&exact.id), "column_profile")
        .unwrap();
    assert_eq!(kinds()[column], "datetime");
    let request = json!({"projectId":exact.id, "column":column});
    let time =
        ops::time::time_analysis(&store, serde_json::from_value(request.clone()).unwrap()).unwrap();
    assert_eq!((time.missing, time.invalid), (1, 0));
    let stats = ops::stats::column_stats(&store, serde_json::from_value(request).unwrap()).unwrap();
    assert_eq!(stats.kind, "datetime");
    assert_eq!(stats.missing, 1);
    let samples = preview(&store, exact.id, column);
    assert_eq!(samples.len(), 1);
    assert!(samples[0].iso.is_some());
    let tree = ops::group::group_tree(&store, days(exact.id, column.clone())).unwrap();
    let marker = tree.nodes.iter().find(|n| n.range.is_none()).unwrap();
    assert_eq!(marker.value_kind, Some(CellKind::Null));
    assert_eq!(
        query_total(&store, exact.id, Some(predicate(column, Op::Kind, "null"))),
        1
    );

    let mixed_path = root.path().join("mixed.jsonl");
    fs::write(
        &mixed_path,
        r#"{"ts":"(missing / null)"}
{"ts":"2026-01-02T10:00:00Z"}
{}"#,
    )
    .unwrap();
    let id = common::import(&store, &mixed_path);
    let ids = common::column_ids(&store, id);
    let mixed = exact_group(&store, id, &[&ids["/ts"]]);
    let kinds = ops::projects::load_log_schema_with_job(&store, mixed.id, &JobContext::none())
        .unwrap()
        .column_kinds;
    assert_eq!(kinds[&mixed.columns[0].id], "string");
    let key = &mixed.columns[0].id;
    let diff = ops::diff::diff_projects(
        &store,
        serde_json::from_value(json!({
            "projectIdA":exact.id,"projectIdB":mixed.id,"keyColumns":[key]
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(diff.status_counts["same"], 2);
    assert_eq!(diff.status_counts["only_b"], 1);
    assert!(diff
        .entries
        .iter()
        .any(|e| e.key[key] == "(missing / null)" && e.status == "only_b"));
    let samples = preview(&store, mixed.id, key);
    let invalid: Vec<_> = samples
        .iter()
        .filter(|s| s.iso.is_none())
        .map(|s| &s.text)
        .collect();
    assert_eq!(invalid, ["(missing / null)"]);
    assert!(ops::group::group_tree(&store, days(id, ids["/ts"].clone())).is_err());
}

#[test]
fn comparison_reads_only_included_fields_in_selection_order() {
    let (_root, store, id, ids) = setup(&[json!({"x":1,"y":2}), json!({"x":3,"y":4})]);
    for ignored in [vec![&ids["/y"]], ids.values().collect()] {
        let request = serde_json::from_value(json!({
            "projectId":id, "scope":"selected", "rowIndices":[1,0], "ignoredColumns":ignored
        }))
        .unwrap();
        let rows = ops::cell::get_comparison_rows(&store, request, &JobContext::none()).unwrap();
        assert_eq!([rows[0].index, rows[1].index], [1, 0]);
        assert!(rows
            .iter()
            .all(|r| r.cells.len() == ids.len() - ignored.len()));
        if ignored.len() == 1 {
            assert_eq!(rows[0].cells[&ids["/x"]].text.as_deref(), Some("3"));
        }
    }
}

#[test]
fn comparison_prunes_only_branches_emptied_by_ignored_fields() {
    let (_root, store, id, ids) = setup(&[
        json!({"e":{"a":{"ignore":1},"k":"same"}}),
        json!({"e":{"k":"same"}}),
        json!({"e":{"a":{"ignore":2,"keep":{}},"k":"same"}}),
        json!({"e":"ping"}),
    ]);
    let request = serde_json::from_value(json!({
        "projectId":id, "scope":"selected", "rowIndices":[0,1,2,3],
        "ignoredColumns":[ids["/e/a/ignore"].to_ascii_uppercase()]
    }))
    .unwrap();
    let rows = ops::cell::get_comparison_rows(&store, request, &JobContext::none()).unwrap();
    let parent = |i: usize| rows[i].cells[&ids["/e"]].text.as_deref().unwrap();
    assert!(rows
        .iter()
        .all(|r| !r.cells.contains_key(&ids["/e/a/ignore"])));
    assert_eq!(parent(0), parent(1));
    assert_eq!(parent(1), r#"{"k":"same"}"#);
    assert_eq!(parent(2), r#"{"a":{"keep":{}},"k":"same"}"#);
    assert_eq!(parent(3), "ping");
    let unknown = serde_json::from_value(json!({
        "projectId":id, "scope":"selected", "rowIndices":[0,1], "ignoredColumns":["c999999"]
    }))
    .unwrap();
    assert!(ops::cell::get_comparison_rows(&store, unknown, &JobContext::none()).is_err());
}

#[test]
fn comparison_ignores_only_requested_paths_in_grouped_json() {
    let (_root, store, id, ids) = setup(&[
        json!({"event":{"ts":"2026-01-01T00:00:01Z","a/b":"same","id":9007199254740993u64}}),
        json!({"event":{"ts":"2026-01-01T00:00:02Z","a/b":"same","id":9007199254740993u64}}),
        json!({"event":"ping"}),
    ]);
    let job = JobContext::none();
    let group = open_group_csv(
        &store,
        serde_json::from_value(json!({
            "projectId":id,"groupColumns":[ids["/event/ts"],ids["/event"],ids["/event/a~1b"]],
            "groupGranularities":["day","exact","exact"]
        }))
        .unwrap(),
        &job,
    )
    .unwrap()
    .meta;
    let parent = &group.json_parents.as_ref().unwrap()[0];
    assert!(parent.partial);
    let values = |ignored: &[usize]| {
        let columns: Vec<_> = ignored.iter().map(|&i| &group.columns[i].id).collect();
        let request = serde_json::from_value(json!({
            "projectId":group.id, "scope":"selected","rowIndices":[0,1,2],"ignoredColumns":columns
        }))
        .unwrap();
        ops::cell::get_comparison_rows(&store, request, &job)
            .unwrap()
            .into_iter()
            .map(|row| row.cells[&parent.id].text.clone().unwrap())
            .collect::<Vec<_>>()
    };
    let same = values(&[2]);
    assert!(same.iter().all(|v| !v.contains("same")));
    for second in ["01Z", "02Z"] {
        assert!(same.iter().any(|v| v.contains(second)));
    }
    assert!(values(&[0]).iter().all(|v| !v.contains("2026-")));
    let both = values(&[0, 2]);
    assert_eq!(
        both.iter()
            .filter(|v| *v == r#"{"id":9007199254740993}"#)
            .count(),
        2
    );
    assert!(both.iter().any(|v| v == "ping"));
}

#[test]
fn nearby_row_number_reserves_the_exported_heading_of_a_grouped_json_field() {
    let (root, store, id, ids) = setup(&[json!({
        "Source row":"original", "SOURCE ROW":"other", "ts":"2026-01-01T01:02:03Z"
    })]);
    let job = JobContext::none();
    let group = exact_group(&store, id, &[&ids["/Source row"], &ids["/ts"]]);
    let nearby = ops::nearby::open_nearby_csv(
        &store,
        serde_json::from_value(json!({
            "projectId":group.id, "rowIndex":0, "columnId":group.columns[1].id, "minutes":1
        }))
        .unwrap(),
        &job,
    )
    .unwrap()
    .meta;
    let path = root.path().join("nearby.csv");
    ops::export::export_project(
        &store,
        serde_json::from_value(json!({
            "projectId":nearby.id, "destination":path, "includeAnnotations":false,
            "columns":[nearby.columns[1].id.to_ascii_uppercase(), nearby.columns[0].id]
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["Source row,Source row (2)", "original,1"]
    );
}

#[test]
fn exact_json_groups_export_original_headings_even_when_labels_are_reserved_or_ambiguous() {
    let (root, store, id, ids) = setup(&[json!({"A":1,"a":2,"tag":3,"c000001":4,"name":5})]);
    let columns = ["/A", "/a", "/tag", "/c000001", "/name"].map(|key| ids[key].as_str());
    let group = exact_group(&store, id, &columns);
    let path = root.path().join("group.csv");
    ops::export::export_project(
        &store,
        serde_json::from_value(json!({
            "projectId":group.id,"destination":path,"includeAnnotations":false
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        fs::read_to_string(path).unwrap().lines().next(),
        Some("A,a,tag,c000001,name,Count")
    );
}
