use crate::common;
use std::{fs, path::Path};

use serde_json::json;
use trivium_engine::{
    jobs::JobContext,
    models::{JsonParent, LoadProjectResponse},
    ops::{
        export::{export_project, ExportProjectPayload},
        group::open_group_csv,
        nearby::{open_nearby_csv, OpenNearbyCsvPayload},
        projects::{create_project, load_project, CreateProjectPayload, ProjectRequest},
    },
    store::ProjectsStore,
};
use uuid::Uuid;

fn import(store: &ProjectsStore, path: &Path, restore: bool) -> Uuid {
    create_project(
        store,
        CreateProjectPayload {
            restore_annotations: Some(restore),
            ..common::import_payload(path)
        },
    )
    .unwrap()
    .meta
    .id
}

fn load(store: &ProjectsStore, project_id: Uuid) -> LoadProjectResponse {
    load_project(store, ProjectRequest { project_id }).unwrap()
}

fn export_without_history(
    store: &ProjectsStore,
    detail: &LoadProjectResponse,
    path: &Path,
) -> String {
    let columns = detail
        .columns
        .iter()
        .filter(|id| !detail.annotation_source_columns.contains(id))
        .filter(|id| !detail.possible_annotation_columns.contains(id))
        .cloned()
        .collect();
    let result = export_project(
        store,
        ExportProjectPayload {
            project_id: detail.project.meta.id,
            destination: path.to_string_lossy().into_owned(),
            allow_overwrite: false,
            scope: None,
            spec: Default::default(),
            columns: Some(columns),
            row_indices: None,
            include_annotations: Some(false),
        },
    )
    .unwrap();
    assert!(result.warnings.is_empty());
    fs::read_to_string(path).unwrap()
}

#[test]
fn complete_blocks_after_a_data_column_and_beyond_the_width_allowance_are_excludable() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("roundtrip.csv");
    let mut headers = Vec::new();
    let mut values = Vec::new();
    for round in (1..=18).rev() {
        let suffix = if round == 1 {
            String::new()
        } else {
            format!("_{round}")
        };
        for name in [
            "safe",
            "suspicious",
            "critical",
            "memo",
            "tags-json",
            "bookmarked",
        ] {
            headers.push(format!("trivium-{name}{suffix}"));
        }
        values.extend(["0", "0", "0", "private", "[]", "0"]);
        if round == 18 {
            headers.push("name".into());
            values.push("Alice");
        }
    }
    fs::write(
        &source,
        format!("{}\n{}\n", headers.join(","), values.join(",")),
    )
    .unwrap();
    for restore in [true, false] {
        let detail = load(&store, import(&store, &source, restore));
        assert_eq!(detail.annotation_source_columns.len(), 18 * 6);
        assert!(detail.possible_annotation_columns.is_empty());
        let output = root.path().join(format!("clean-{restore}.csv"));
        assert_eq!(
            export_without_history(&store, &detail, &output)
                .lines()
                .collect::<Vec<_>>(),
            ["name", "Alice"]
        );
    }
}

#[test]
fn legacy_tag_columns_are_data_with_a_sharing_warning() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("old.csv");
    fs::write(
        &source,
        "name,trivium-tags,trivium-tags_2\nAlice,private;internal,secret\n",
    )
    .unwrap();
    let detail = load(&store, import(&store, &source, false));
    assert!(detail.annotation_source_columns.is_empty());
    assert_eq!(detail.possible_annotation_columns, detail.columns[1..]);
    let result = export_project(
        &store,
        ExportProjectPayload {
            project_id: detail.project.meta.id,
            destination: root
                .path()
                .join("shared.csv")
                .to_string_lossy()
                .into_owned(),
            allow_overwrite: false,
            scope: None,
            spec: Default::default(),
            columns: None,
            row_indices: None,
            include_annotations: Some(false),
        },
    )
    .unwrap();
    assert!(result
        .warnings
        .iter()
        .any(|message| message.contains("older Trivium annotations")));
}

#[test]
fn missing_markers_keep_each_renamed_annotation_candidate_visible_to_export() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("events.csv");
    fs::write(
        &path,
        "name,trivium-memo,trivium-memo_2\nA,private,older\nB\n",
    )
    .unwrap();
    let source = create_project(
        &store,
        serde_json::from_value(json!({"path":path,"importOptions":{"recover":true}})).unwrap(),
    )
    .unwrap();
    let group = open_group_csv(
        &store,
        serde_json::from_value(json!({
            "projectId": source.meta.id,
            "groupColumns": load(&store, source.meta.id).columns
        }))
        .unwrap(),
        &JobContext::none(),
    )
    .unwrap();
    let detail = load(&store, group.meta.id);
    assert_eq!(detail.project.meta.columns[1].source, "trivium-memo_3");
    assert_eq!(detail.project.meta.columns[2].source, "trivium-memo_4");
    assert_eq!(detail.possible_annotation_columns, detail.columns[1..3]);
}

#[test]
fn restored_columns_follow_source_ids_into_nearby_and_group_results() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("restored.csv");
    fs::write(
        &source,
        concat!("trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,date,name\n",
            "0,0,0,private,[],0,2026-01-01T00:00:00Z,Alice\n"),
    )
    .unwrap();
    let restored = load(&store, import(&store, &source, true));
    let nearby = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: restored.project.meta.id,
            column_id: restored.columns[6].clone(),
            row_index: 0,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap();
    let detail = load(&store, nearby.meta.id);
    assert_eq!(detail.annotation_source_columns, detail.columns[1..7]);
    let text = export_without_history(&store, &detail, &root.path().join("nearby.csv"));
    assert!(!text.contains("private"));
    assert!(text.contains("Alice"));
    let group = open_group_csv(
        &store,
        serde_json::from_value(json!({
            "projectId": nearby.meta.id,
            "groupColumns": [detail.columns[4], detail.columns[8]]
        }))
        .unwrap(),
        &JobContext::none(),
    )
    .unwrap();
    let detail = load(&store, group.meta.id);
    assert_eq!(detail.annotation_source_columns, detail.columns[..1]);
    let text = export_without_history(&store, &detail, &root.path().join("group.csv"));
    assert!(!text.contains("private"));
    assert!(text.contains("Alice"));
}

#[test]
fn timeline_export_warns_only_for_annotation_fields_in_the_event() {
    use trivium_engine::ops::{
        flags::update_annotation,
        logs::{count_log, open_logs_csv, LogInput, LogQuery, OpenLogsPayload},
    };

    let (root, store) = common::workspace();
    let path = root.path().join("restored.csv");
    fs::write(&path, concat!(
        "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,time,msg,trivium-tags\n",
        "0,0,0,previous memo,[],0,2024-01-01T00:00:00Z,hello,previous tag\n"
    )).unwrap();
    let project_id = import(&store, &path, true);
    update_annotation(
        &store,
        serde_json::from_value(json!({
            "projectId":project_id, "row_index":0, "memo":null
        }))
        .unwrap(),
    )
    .unwrap();
    let ids = common::column_ids(&store, project_id);
    let job = JobContext::none();
    let log = |field: &str, literal: &str| {
        let query = || LogQuery {
            project_id,
            time: Some(ids["time"].clone()),
            literal: literal.into(),
            filters: Default::default(),
        };
        LogInput {
            count: count_log(&store, query(), &job).unwrap(),
            query: query(),
            name: field.into(),
            fields: vec![ids[field].to_ascii_uppercase()],
        }
    };
    for (field, expected, warning) in [
        ("trivium-memo", "previous memo", "previous memos"),
        ("trivium-tags", "previous tag", "older Trivium annotations"),
        ("msg", "hello", ""),
    ] {
        let logs = vec![log(field, ""), log("trivium-memo", "no matches")];
        let result = open_logs_csv(&store, OpenLogsPayload { project_id, logs }, &job).unwrap();
        let detail = load(&store, result.meta.id);
        let event = common::column_ids(&store, result.meta.id)["Event"].clone();
        assert_eq!(
            detail.annotation_source_columns.contains(&event),
            field == "trivium-memo"
        );
        assert_eq!(
            detail.possible_annotation_columns.contains(&event),
            field == "trivium-tags"
        );

        let extracted = trivium_engine::ops::extract::extract_values(
            &store,
            serde_json::from_value(json!({
                "projectId":result.meta.id, "columns":[event], "scope":"all",
                "format":{"id":"word","name":"Word","pattern":"previous|hello"}
            }))
            .unwrap(),
            &job,
        )
        .unwrap();
        let value = extracted.meta.columns[0].id.clone();
        let extracted = load(&store, extracted.meta.id);
        assert_eq!(
            extracted.annotation_source_columns.contains(&value),
            field == "trivium-memo"
        );
        assert_eq!(
            extracted.possible_annotation_columns.contains(&value),
            field == "trivium-tags"
        );

        let output = root.path().join(format!("{field}.csv"));
        let export = export_project(
            &store,
            serde_json::from_value(json!({
                "projectId":result.meta.id, "destination":output, "includeAnnotations":false
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(fs::read_to_string(output).unwrap().contains(expected));
        if warning.is_empty() {
            assert!(export.warnings.is_empty());
        } else {
            assert!(export
                .warnings
                .iter()
                .any(|message| message.contains(warning)));
            let clean = root.path().join(format!("clean-{field}.csv"));
            assert!(!export_without_history(&store, &detail, &clean).contains(expected));
        }
    }
}

#[test]
fn generated_columns_reserve_the_actual_json_export_headers() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("case.jsonl");
    fs::write(
        &path,
        r#"{"Count":7,"count":8,"trivium-memo":"source","TRIVIUM-MEMO":"other"}"#,
    )
    .unwrap();
    let source = load(&store, import(&store, &path, false));
    let grouped = open_group_csv(
        &store,
        serde_json::from_value(json!({
            "projectId":source.project.meta.id, "groupColumns":source.columns
        }))
        .unwrap(),
        &JobContext::none(),
    )
    .unwrap();
    for id in [source.project.meta.id, grouped.meta.id] {
        let output = root.path().join(format!("{id}.csv"));
        let result = export_project(
            &store,
            serde_json::from_value(json!({
                "projectId":id, "destination":output, "includeAnnotations":true
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(result.columns[3], "trivium-memo_2");
        assert_eq!(
            result.columns[6..10],
            ["Count", "count", "trivium-memo", "TRIVIUM-MEMO"]
        );
        if id == grouped.meta.id {
            assert_eq!(result.columns[10], "Count (2)");
        }
        let restored = load(&store, import(&store, &output, true));
        assert_eq!(restored.annotation_source_columns, restored.columns[..6]);
    }
}

#[test]
fn json_parent_warnings_follow_projections_and_generated_column_ids() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("mixed.jsonl");
    fs::write(
        &source,
        concat!(
            r#"{"date":"2026-01-01T00:00:00Z","user":null,"user/name":"flat"}"#,
            "\n",
            r#"{"date":"2026-01-01T00:00:01Z","user":{"name":"Alice","note":"UNSHARED"}}"#,
        ),
    )
    .unwrap();
    let detail = load(&store, import(&store, &source, false));
    let id = |label: &str| {
        detail
            .project
            .meta
            .columns
            .iter()
            .find(|column| column.label == label)
            .unwrap()
            .id
            .clone()
    };
    let parent = |id: String, children: Vec<String>, partial| {
        Some(vec![JsonParent {
            id,
            children,
            partial,
        }])
    };
    assert_eq!(
        detail.project.meta.json_parents,
        parent(id("user"), vec![id("user/name"), id("user/note")], false)
    );

    let group = |levels: &[&str]| {
        let result = open_group_csv(
            &store,
            serde_json::from_value(json!({
                "projectId": detail.project.meta.id,
                "groupColumns": levels.iter().map(|label| id(label)).collect::<Vec<_>>()
            }))
            .unwrap(),
            &JobContext::none(),
        )
        .unwrap();
        load(&store, result.meta.id)
    };
    let export =
        |detail: &LoadProjectResponse, exclude: &str, expect_warning: bool, has_value: bool| {
            let path = root.path().join(format!("{}.csv", Uuid::new_v4()));
            let columns: Vec<_> = detail
                .project
                .meta
                .columns
                .iter()
                .filter(|column| column.label != exclude)
                .map(|column| &column.id)
                .collect();
            let result = export_project(
                &store,
                serde_json::from_value(json!({
                    "projectId": detail.project.meta.id, "destination": path, "columns": columns,
                    "includeAnnotations":false
                }))
                .unwrap(),
            )
            .unwrap();
            assert_eq!(
                result.warnings.iter().any(|w| w.contains("JSON parent")),
                expect_warning
            );
            assert_eq!(
                fs::read_to_string(path).unwrap().contains("UNSHARED"),
                has_value
            );
        };
    let full = group(&["date", "user/name", "user", "user/note"]);
    assert_eq!(
        full.project.meta.json_parents,
        parent(
            full.columns[2].clone(),
            vec![full.columns[1].clone(), full.columns[3].clone()],
            false
        )
    );
    export(&full, "user/note (group)", true, true);
    export(&full, "Count", false, true);

    let partial = group(&["date", "user", "user/name"]);
    assert_eq!(
        partial.project.meta.json_parents,
        parent(
            partial.columns[1].clone(),
            partial.columns[2..3].to_vec(),
            true
        )
    );
    let comparison = trivium_engine::ops::cell::get_comparison_rows(
        &store,
        serde_json::from_value(json!({
            "projectId":partial.project.meta.id, "scope":"selected", "rowIndices":[0,1],
            "ignoredColumns":[partial.columns[2]]
        }))
        .unwrap(),
        &JobContext::none(),
    )
    .unwrap();
    let remainders: Vec<_> = comparison
        .iter()
        .filter_map(|row| row.cells[&partial.columns[1]].text.as_deref())
        .filter(|value| value.starts_with('{'))
        .collect();
    assert_eq!(remainders, [r#"{"note":"UNSHARED"}"#]);
    export(&partial, "", true, true);
    export(&partial, "user (group)", false, false);
    let nearby = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: partial.project.meta.id,
            column_id: partial.columns[0].clone(),
            row_index: 0,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap();
    let nearby = load(&store, nearby.meta.id);
    assert_eq!(
        nearby.project.meta.json_parents,
        parent(
            nearby.columns[2].clone(),
            nearby.columns[3..4].to_vec(),
            true
        )
    );
    export(&nearby, "", true, true);

    let csv = root.path().join("ordinary.csv");
    fs::write(&csv, "user,user/name\nAlice,Bob\n").unwrap();
    let plain = load(&store, import(&store, &csv, false));
    assert!(plain.project.meta.json_parents.is_none());
    export(&plain, "user/name", false, false);
}

#[test]
fn derived_tabs_reject_swapped_rows_even_when_the_count_matches() {
    use trivium_engine::ops::{
        extract::extract_values, flags::update_annotation, group::group_tree,
        rows::query_project_rows,
    };

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("rows.csv");
    fs::write(&source, "name\nalpha\nbeta\ngamma\n").unwrap();
    let id = import(&store, &source, false);
    let column = &load(&store, id).columns[0];
    let job = JobContext::none();
    let flag = |row, value| {
        update_annotation(
            &store,
            serde_json::from_value(json!({
                "projectId":id, "row_index":row, "flag":value
            }))
            .unwrap(),
        )
        .unwrap();
    };
    flag(0, "critical");
    flag(1, "critical");
    let query =
        json!({"projectId":id, "flagFilter":"critical", "sortKey":column, "sortDirection":"desc"});
    let rows = query_project_rows(&store, serde_json::from_value(query.clone()).unwrap()).unwrap();
    assert_eq!(rows.rows[0].row_index, 1);
    let mut extraction = query;
    extraction["columns"] = json!([column]);
    extraction["format"] = json!({"id":"word","name":"Word","pattern":"alpha|beta|gamma"});
    extraction["expectedResultToken"] = json!(rows.result_token.unwrap());
    let extract = || {
        extract_values(
            &store,
            serde_json::from_value(extraction.clone()).unwrap(),
            &job,
        )
    };
    let mut groups = json!({"projectId":id, "groupColumns":[column], "flagFilter":"critical"});
    let tree = group_tree(&store, serde_json::from_value(groups.clone()).unwrap()).unwrap();
    groups["expectedResultToken"] = json!(tree.result_token.unwrap());
    let open = || {
        open_group_csv(
            &store,
            serde_json::from_value(groups.clone()).unwrap(),
            &job,
        )
    };
    assert_eq!(extract().unwrap().meta.total_records, 2);
    assert_eq!(open().unwrap().meta.total_records, 2);
    flag(0, "safe");
    flag(2, "critical");
    for result in [extract(), open()] {
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("current results changed"));
    }
}

#[test]
fn groups_and_nearby_validate_only_the_time_settings_used_by_the_view() {
    use trivium_engine::ops::{group::group_tree, projects::datetime_format::save_datetime_format};

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("time.csv");
    fs::write(
        &source,
        "time,other\n2026-04-12 00:01:00,2026-04-12\n2026-04-11 23:59:00,2026-04-11\n",
    )
    .unwrap();
    let id = import(&store, &source, false);
    let columns = load(&store, id).columns;
    let time = &columns[0];
    let job = JobContext::none();
    let change = |column: &str, expected, pattern: &str| {
        save_datetime_format(
            &store,
            serde_json::from_value(json!({
                "projectId":id,"columnId":column,"pattern":pattern
            }))
            .unwrap(),
            expected,
        )
        .unwrap();
    };
    let mut groups = json!({"projectId":id, "groupColumns":[time], "groupGranularities":["month"]});
    let tree = group_tree(&store, serde_json::from_value(groups.clone()).unwrap()).unwrap();
    assert_eq!(tree.datetime_formats.get(time), Some(&None));
    groups["expectedDatetimeFormats"] = json!(tree.datetime_formats);
    let open = || {
        open_group_csv(
            &store,
            serde_json::from_value(groups.clone()).unwrap(),
            &job,
        )
    };
    let nearby = || {
        open_nearby_csv(
            &store,
            serde_json::from_value(json!({
                "projectId":id, "columnId":time, "minutes":5, "rowIndex":0,
                "expectedDatetimeFormats":tree.datetime_formats,
            }))
            .unwrap(),
            &job,
        )
    };
    change(&columns[1], None, "yyyy-dd-MM");
    assert_eq!(open().unwrap().meta.total_records, 1);
    assert_eq!(nearby().unwrap().meta.total_records, 2);
    change(time, None, "yyyy-dd-MM HH:mm:ss");
    for result in [open(), nearby()] {
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Date/time settings changed"));
    }
    change(time, Some("yyyy-dd-MM HH:mm:ss"), "dd/MM/yyyy");
    assert!(open()
        .unwrap_err()
        .to_string()
        .contains("Date/time settings changed"));
}
