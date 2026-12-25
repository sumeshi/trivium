//! Portable preset files: save and load across projects.

use crate::common;
use std::fs;
use std::path::Path;
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::condition::{Condition, Group, GroupKind, Node, Op, TagCondition};
use trivium_engine::formats::FormatDefinition;
use trivium_engine::ops;
use trivium_engine::ops::preset::PresetFilters;
use trivium_engine::ops::preset::{load_preset, save_preset, LoadPresetPayload, SavePresetPayload};
use trivium_engine::store::ProjectsStore;

fn write_csv(path: &Path, rows: usize) {
    let mut text = String::from("EventID,host,user,proc\n");
    for index in 0..rows {
        text.push_str(&format!(
            "{},WS{:02},user{},{}\n",
            index + 1,
            index + 1,
            index % 3,
            if index % 2 == 0 { "powershell" } else { "cmd" }
        ));
    }
    fs::write(path, text).expect("failed to write fixture");
}

fn setup() -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let (root, store) = common::workspace();

    let path_a = root.path().join("a.csv");
    write_csv(&path_a, 12);
    let path_b = root.path().join("b.csv");
    write_csv(&path_b, 8);

    let id_a = common::import(&store, &path_a);
    let id_b = common::import(&store, &path_b);
    let ids = common::column_ids(&store, id_a);
    (root, store, id_a, id_b, ids)
}

fn nested_condition(ids: &std::collections::HashMap<String, String>) -> Node {
    Node::Group(Group {
        kind: GroupKind::And,
        children: vec![
            Node::Condition(Condition {
                column: common::id(ids, "host"),
                op: Op::Contains,
                values: vec!["WS".into()],
                negated: false,
            }),
            Node::Group(Group {
                kind: GroupKind::Or,
                children: vec![
                    Node::Condition(Condition {
                        column: common::id(ids, "user"),
                        op: Op::Eq,
                        values: vec!["alice".into()],
                        negated: false,
                    }),
                    Node::Condition(Condition {
                        column: common::id(ids, "proc"),
                        op: Op::Eq,
                        values: vec!["cmd".into()],
                        negated: true,
                    }),
                    Node::Tag(TagCondition {
                        tag: "c000002".into(),
                        negated: false,
                    }),
                ],
            }),
        ],
    })
}

fn save_payload(
    project_id: Uuid,
    ids: &std::collections::HashMap<String, String>,
    destination: &Path,
) -> SavePresetPayload {
    SavePresetPayload {
        patterns: Vec::new(),
        filters: None,
        allow_overwrite: false,
        project_id,
        name: Some("Hunt".into()),
        condition: Some(nested_condition(ids)),
        hidden_columns: vec![common::id(ids, "host")],
        sort_key: Some(common::id(ids, "EventID")),
        sort_direction: Some("desc".into()),
        column_order: None,
        column_widths: None,
        destination: destination.to_string_lossy().to_string(),
    }
}

fn load_payload(project_id: Option<Uuid>, source: &Path) -> LoadPresetPayload {
    LoadPresetPayload {
        project_id,
        source: source.to_string_lossy().to_string(),
    }
}

#[test]
fn preset_round_trips_between_projects() {
    let (root, store, id_a, id_b, ids) = setup();
    let destination = root.path().join("preset.json");
    save_preset(&store, save_payload(id_a, &ids, &destination)).expect("save failed");

    let loaded = load_preset(&store, load_payload(Some(id_b), &destination)).expect("load failed");
    assert_eq!(loaded.name.as_deref(), Some("Hunt"));
    assert_eq!(loaded.condition, Some(nested_condition(&ids)));
    assert_eq!(loaded.hidden_columns, vec![common::id(&ids, "host")]);
    assert_eq!(loaded.sort_key, Some(common::id(&ids, "EventID")));
    assert_eq!(loaded.sort_direction.as_deref(), Some("desc"));
    assert_eq!(loaded.unknown_columns, Vec::<String>::new());
    assert!(loaded.column_order.is_none());
    assert!(loaded.column_widths.is_none());
}

#[test]
fn unscoped_rule_uses_the_restored_search_columns_after_reordering() {
    let (root, store, source, _, ids) = setup();
    let target_csv = root.path().join("reordered.csv");
    fs::write(&target_csv, "proc,host\ncmd,powershell\npowershell,other\n").unwrap();
    let target = common::import(&store, &target_csv);
    let destination = root.path().join("search-scope.json");
    let mut payload = save_payload(source, &ids, &destination);
    let condition = Node::Condition(Condition {
        column: String::new(),
        op: Op::Contains,
        values: vec!["powershell".into()],
        negated: false,
    });
    payload.condition = Some(condition.clone());
    payload.hidden_columns.clear();
    payload.sort_key = None;
    payload.filters = Some(PresetFilters {
        search: String::new(),
        search_columns: vec![common::id(&ids, "proc")],
        flag_filter: "all".into(),
        bookmarked_only: false,
    });
    save_preset(&store, payload).unwrap();
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert!(
        loaded.unknown_columns.is_empty(),
        "{:?}",
        loaded.unknown_columns
    );
    assert_eq!(loaded.condition, Some(condition));
    let page = ops::rows::query_project_rows(
        &store,
        ops::rows::QueryRowsPayload {
            project_id: target,
            spec: ops::rows::QuerySpec {
                filters: QueryFilters {
                    condition: loaded.condition,
                    search_columns: Some(loaded.filters.unwrap().search_columns),
                    ..Default::default()
                },
                ..Default::default()
            },
            offset: None,
            limit: None,
        },
    )
    .unwrap();
    assert_eq!(page.total_filtered_rows, 1);
    assert_eq!(page.rows[0].row_index, 1);
}

#[test]
fn joined_preset_keeps_explicit_and_all_column_order_after_reordering() {
    let (root, store, _, _, _) = setup();
    let source_csv = root.path().join("joined-source.csv");
    let target_csv = root.path().join("joined-target.csv");
    fs::write(&source_csv, "a,b\nfoo,bar\nbar,foo\n").unwrap();
    fs::write(&target_csv, "b,extra,a\nbar,,foo\nfoo,,bar\n").unwrap();
    let source = common::import(&store, &source_csv);
    let target = common::import(&store, &target_csv);
    let source_ids = common::column_ids(&store, source);
    let target_ids = common::column_ids(&store, target);
    let destination = root.path().join("joined-preset.json");
    let condition = Node::Condition(Condition {
        column: String::new(),
        op: Op::Regex,
        values: vec![r"\Afoo bar\z".into()],
        negated: false,
    });
    let preset = |project_id, search_columns| SavePresetPayload {
        patterns: Vec::new(),
        project_id,
        name: None,
        condition: Some(condition.clone()),
        filters: Some(PresetFilters {
            search: String::new(),
            search_columns,
            flag_filter: "all".into(),
            bookmarked_only: false,
        }),
        hidden_columns: vec![],
        sort_key: None,
        sort_direction: None,
        column_order: None,
        column_widths: None,
        destination: destination.to_string_lossy().into_owned(),
        allow_overwrite: true,
    };
    for (search_columns, implicit) in [
        (
            vec![source_ids["a"].clone(), source_ids["b"].clone()],
            false,
        ),
        (vec![], true),
    ] {
        save_preset(&store, preset(source, search_columns)).unwrap();
        let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
        let scope = loaded.filters.unwrap().search_columns;
        let mut expected = vec![target_ids["a"].clone(), target_ids["b"].clone()];
        if implicit {
            expected.push(target_ids["extra"].clone());
        }
        assert_eq!(scope, expected);
        let page = ops::rows::query_project_rows(
            &store,
            ops::rows::QueryRowsPayload {
                project_id: target,
                spec: ops::rows::QuerySpec {
                    filters: QueryFilters {
                        condition: loaded.condition,
                        search_columns: Some(scope),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        assert_eq!(page.total_filtered_rows, 1);
        assert_eq!(page.rows[0].row_index, 0);
    }

    let duplicate_csv = root.path().join("joined-duplicate.csv");
    fs::write(&duplicate_csv, "b,a,a\nbar,foo,multiple\n").unwrap();
    let duplicate = common::import(&store, &duplicate_csv);
    let error = load_preset(&store, load_payload(Some(duplicate), &destination)).unwrap_err();
    assert!(String::from(error).contains("Preset join column is ambiguous: a"));

    save_preset(&store, preset(duplicate, vec![])).unwrap();
    let unchanged = load_preset(&store, load_payload(Some(duplicate), &destination)).unwrap();
    assert!(unchanged.filters.unwrap().search_columns.is_empty());
    let error = load_preset(&store, load_payload(Some(target), &destination)).unwrap_err();
    assert!(String::from(error).contains("Preset join column is ambiguous: a"));
}

#[test]
fn preset_reports_unknown_columns_case_insensitively() {
    let (root, store, id_a, id_b, ids) = setup();
    let destination = root.path().join("preset.json");
    let condition = Node::Group(Group {
        kind: GroupKind::And,
        children: vec![
            Node::Condition(Condition {
                column: common::id(&ids, "host").to_uppercase(),
                op: Op::Contains,
                values: vec!["WS".into()],
                negated: false,
            }),
            Node::Condition(Condition {
                column: "orwell".into(),
                op: Op::Eq,
                values: vec!["1984".into()],
                negated: false,
            }),
        ],
    });
    save_preset(
        &store,
        SavePresetPayload {
            patterns: Vec::new(),
            filters: None,
            allow_overwrite: false,
            project_id: id_a,
            name: None,
            condition: Some(condition),
            hidden_columns: Vec::new(),
            sort_key: None,
            sort_direction: None,
            column_order: None,
            column_widths: None,
            destination: destination.to_string_lossy().to_string(),
        },
    )
    .expect("save failed");

    let loaded = load_preset(&store, load_payload(Some(id_b), &destination)).expect("load failed");
    assert_eq!(loaded.unknown_columns, vec!["orwell".to_string()]);
}

#[test]
fn preset_accepts_patch_releases() {
    let (root, store, _, _, _) = setup();
    let path = root.path().join("preset.json");
    let mut version = semver::Version::parse(env!("CARGO_PKG_VERSION")).unwrap();
    version.patch += 1;
    fs::write(&path, serde_json::json!({"version": version}).to_string()).unwrap();
    let loaded = load_preset(&store, load_payload(None, &path)).unwrap();
    assert_eq!(loaded.version, version.to_string());
}

#[test]
fn preset_rejects_unsupported_version() {
    let (root, store, _id_a, id_b, _ids) = setup();
    let destination = root.path().join("preset.json");
    for version in ["0.6.2", "99.0.1"] {
        let json = serde_json::json!({"version": version, "unrecognized": true});
        let original = serde_json::to_vec(&json).unwrap();
        fs::write(&destination, &original).unwrap();
        let error = load_preset(&store, load_payload(Some(id_b), &destination))
            .expect_err("unsupported versions must fail");
        assert!(error.to_string().contains(version), "{error}");
        assert_eq!(fs::read(&destination).unwrap(), original);
    }
}

#[test]
fn preset_without_condition_loads_sort_and_columns() {
    let (root, store, id_a, id_b, ids) = setup();
    let destination = root.path().join("preset.json");
    save_preset(
        &store,
        SavePresetPayload {
            patterns: Vec::new(),
            filters: None,
            allow_overwrite: false,
            project_id: id_a,
            name: None,
            condition: None,
            hidden_columns: vec![common::id(&ids, "host")],
            sort_key: Some(common::id(&ids, "EventID")),
            sort_direction: Some("asc".into()),
            column_order: None,
            column_widths: None,
            destination: destination.to_string_lossy().to_string(),
        },
    )
    .expect("save failed");

    let loaded = load_preset(&store, load_payload(Some(id_b), &destination)).expect("load failed");
    assert_eq!(loaded.condition, None);
    assert_eq!(loaded.hidden_columns, vec![common::id(&ids, "host")]);
    assert_eq!(loaded.sort_key, Some(common::id(&ids, "EventID")));
    assert_eq!(loaded.sort_direction.as_deref(), Some("asc"));
    assert_eq!(loaded.unknown_columns, Vec::<String>::new());
}

#[test]
fn preset_maps_rules_hidden_columns_and_sort_after_source_reordering() {
    let (root, store, id_a, _id_b, ids) = setup();
    let reordered = root.path().join("reordered.csv");
    fs::write(
        &reordered,
        "proc,user,EventID,host\npowershell,alice,1,WS01\n",
    )
    .unwrap();
    let target = common::import(&store, &reordered);
    let target_ids = common::column_ids(&store, target);
    let destination = root.path().join("preset.json");
    save_preset(&store, save_payload(id_a, &ids, &destination)).unwrap();
    let file: serde_json::Value = serde_json::from_slice(&fs::read(&destination).unwrap()).unwrap();
    assert_eq!(file["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(file["columns"][1]["source"], "host");
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert_ne!(ids["host"], target_ids["host"]);
    assert_eq!(loaded.condition, Some(nested_condition(&target_ids)));
    assert_eq!(loaded.hidden_columns, vec![target_ids["host"].clone()]);
    assert_eq!(loaded.sort_key, Some(target_ids["EventID"].clone()));
    assert!(loaded.unknown_columns.is_empty());
}

#[test]
fn preset_rejects_missing_or_ambiguous_source_names_in_a_different_schema() {
    let (root, store, id_a, _id_b, ids) = setup();
    let destination = root.path().join("preset.json");
    save_preset(&store, save_payload(id_a, &ids, &destination)).unwrap();
    for (name, header) in [
        ("missing", "EventID,other,user,proc"),
        ("ambiguous", "host,EventID,user,proc,host"),
    ] {
        let input = root.path().join(format!("{name}.csv"));
        let values = if name == "ambiguous" {
            "WS01,1,alice,cmd,WS02"
        } else {
            "1,WS01,alice,cmd"
        };
        fs::write(&input, format!("{header}\n{values}\n")).unwrap();
        let target = common::import(&store, &input);
        let error = load_preset(&store, load_payload(Some(target), &destination)).unwrap_err();
        assert!(
            String::from(error).contains("missing or ambiguous: host"),
            "{name}"
        );
    }
}

#[test]
fn matching_duplicate_header_schemas_preserve_their_source_positions() {
    let (root, store, _id_a, _id_b, _ids) = setup();
    let mut projects = Vec::new();
    for name in ["first", "second"] {
        let input = root.path().join(format!("duplicate-{name}.csv"));
        fs::write(&input, "host,host,score\nleft,right,1\n").unwrap();
        projects.push(common::import(&store, &input));
    }
    let source = store.try_find(&projects[0]).unwrap().unwrap();
    let target = store.try_find(&projects[1]).unwrap().unwrap();
    let destination = root.path().join("duplicate.json");
    save_preset(
        &store,
        SavePresetPayload {
            patterns: Vec::new(),
            filters: None,
            allow_overwrite: false,
            project_id: projects[0],
            name: None,
            condition: None,
            hidden_columns: vec![source.columns[1].id.clone()],
            sort_key: Some(source.columns[0].id.clone()),
            sort_direction: Some("asc".into()),
            column_order: None,
            column_widths: None,
            destination: destination.to_string_lossy().to_string(),
        },
    )
    .unwrap();
    let loaded = load_preset(&store, load_payload(Some(projects[1]), &destination)).unwrap();
    assert_eq!(loaded.hidden_columns, vec![target.columns[1].id.clone()]);
    assert_eq!(loaded.sort_key, Some(target.columns[0].id.clone()));
    assert!(loaded.unknown_columns.is_empty());
}

#[test]
fn presets_cannot_move_a_rule_to_a_different_copy_of_the_same_header() {
    let (root, store) = common::workspace();
    let input = root.path().join("ip.csv");
    let destination = root.path().join("hunt.json");
    fs::write(&input, "time,ip,ip,ip\n00:01,a,b,c\n00:02,b,a,c\n").unwrap();
    let project = |drop: &[usize]| {
        let mut payload = common::import_payload(&input);
        payload.import_options = Some(trivium_engine::import::options::ImportOptions {
            excluded_columns: drop.iter().map(|&i| (i, "ip".into())).collect(),
            ..Default::default()
        });
        ops::projects::create_project(&store, payload)
            .unwrap()
            .meta
            .id
    };
    for (saved, other) in [
        (project(&[2]), project(&[1])),
        (project(&[2, 3]), project(&[1, 3])),
    ] {
        for mut settings in [
            serde_json::json!({"condition":{"column":"c000002","op":"eq","values":["a"]}}),
            serde_json::json!({"filters":{"search":"c000002:a","searchColumns":[],"flagFilter":"all","bookmarkedOnly":false}}),
        ] {
            settings["projectId"] = serde_json::json!(saved);
            settings["destination"] = serde_json::json!(destination);
            settings["allowOverwrite"] = true.into();
            save_preset(&store, serde_json::from_value(settings).unwrap()).unwrap();
            assert!(load_preset(&store, load_payload(Some(saved), &destination)).is_ok());
            let error = load_preset(&store, load_payload(Some(other), &destination)).unwrap_err();
            assert!(error.to_string().contains("Preset"), "{error}");
        }
    }
}

#[test]
fn projected_preset_columns_keep_their_original_occurrence() {
    use serde_json::{from_value, json};
    let (root, store) = common::workspace();
    let destination = root.path().join("columns.json");
    let project = |name: &str, data: &str, drop: &[(usize, &str)]| {
        let path = root.path().join(name);
        fs::write(&path, data).unwrap();
        ops::projects::create_project(
            &store,
            from_value(json!({
                "path": path, "importOptions": {"excludedColumns": drop}
            }))
            .unwrap(),
        )
        .unwrap()
        .meta
        .id
    };
    for (saved, target, id) in [
        (
            project("mixed.csv", "id,USER,user\n1,bob,alpha\n", &[(1, "USER")]),
            project("plain.csv", "user,id\nalpha,1\n", &[]),
            "c000002",
        ),
        (
            project("empty.jsonl", r#"{"":"alpha","name":"x"}"#, &[]),
            project("moved.jsonl", r#"{"name":"x","":"alpha"}"#, &[]),
            "c000001",
        ),
    ] {
        save_preset(
            &store,
            from_value(json!({
                "projectId":saved,"destination":destination,"allowOverwrite":true,
                "condition":{"column":id,"op":"eq","values":["alpha"]}
            }))
            .unwrap(),
        )
        .unwrap();
        let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
        let result = ops::rows::query_project_rows(
            &store,
            from_value(json!({
                "projectId":target, "condition":loaded.condition
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(result.total_filtered_rows, 1);
    }
    let a = project("a.csv", "host,host,x\na,b,0\n", &[(0, "host"), (2, "x")]);
    let b = project("b.csv", "x,host,host\n0,a,b\n", &[(0, "x"), (2, "host")]);
    let mixed = project(
        "mixed.csv",
        "HOST,host,host\n0,a,b\n",
        &[(0, "HOST"), (2, "host")],
    );
    let c = project("c.csv", "host,host,x\na,b,0\n", &[]);
    let d = project("d.csv", "host,host,x\na,b,0\n", &[(2, "x")]);
    for (saved, target, column, query, valid) in [
        (a, b, "c000001", "host:b", false),
        (a, mixed, "c000001", "host:b", false),
        (c, d, "c000002", "c000002:b", true),
        (d, a, "c000002", r#""host (column 2)":b"#, true),
    ] {
        for mut args in [
            json!({"condition":{"column":column,"op":"eq","values":["b"]}}),
            json!({"filters":{"search":query,"searchColumns":[],"flagFilter":"all","bookmarkedOnly":false}}),
        ] {
            args["projectId"] = json!(saved);
            args["destination"] = json!(destination);
            args["allowOverwrite"] = json!(true);
            save_preset(&store, from_value(args).unwrap()).unwrap();
            let loaded = load_preset(&store, load_payload(Some(target), &destination));
            assert_eq!(loaded.is_ok(), valid, "{query}: {loaded:?}");
        }
    }
    for (file, body, lower, upper) in [
        ("ip.csv", "ip,IP\nalice,bob\nbob,alice\n", "ip", "IP"),
        (
            "ip.jsonl",
            "{\"ip\":\"alice\",\"IP\":\"bob\"}\n{\"ip\":\"bob\",\"IP\":\"alice\"}\n",
            "/ip",
            "/IP",
        ),
    ] {
        let first = project(file, body, &[(1, upper)]);
        let second = project(file, body, &[(0, lower)]);
        save_preset(&store, from_value(json!({
            "projectId":first, "destination":destination, "allowOverwrite":true,
            "filters":{"search":"ip:alice","searchColumns":[],"flagFilter":"all","bookmarkedOnly":false},
        })).unwrap()).unwrap();
        assert!(load_preset(&store, load_payload(Some(first), &destination)).is_ok());
        assert!(load_preset(&store, load_payload(Some(second), &destination)).is_err());
    }
}

#[test]
fn an_unmapped_id_never_silently_binds_to_an_extra_target_column() {
    let (root, store, id_a, _id_b, ids) = setup();
    let destination = root.path().join("preset.json");
    let mut payload = save_payload(id_a, &ids, &destination);
    payload.hidden_columns = vec!["c000005".into()];
    save_preset(&store, payload).unwrap();
    let input = root.path().join("extra.csv");
    fs::write(
        &input,
        "EventID,host,user,proc,extra\n1,WS01,alice,cmd,data\n",
    )
    .unwrap();
    let target = common::import(&store, &input);
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert_eq!(loaded.unknown_columns, vec!["c000005"]);
}

#[test]
fn preset_output_never_overwrites_source_and_preserves_case_storage() {
    let (root, store, id_a, _id_b, ids) = setup();
    let source = root.path().join("a.csv");
    let parquet = store.project_dir(&id_a).join("data.parquet");
    let database = store.project_dir(&id_a).join("project.sqlite");
    for destination in [&source, &parquet, &database] {
        let before = fs::read(destination).unwrap();
        for allow_overwrite in [false, true] {
            let mut payload = save_payload(id_a, &ids, destination);
            payload.allow_overwrite = allow_overwrite;
            let error = save_preset(&store, payload).unwrap_err();
            let message = String::from(error);
            if destination == &source {
                assert!(
                    message.contains("original evidence file"),
                    "unexpected error: {message}"
                );
            } else {
                assert!(
                    message.contains("managed case storage"),
                    "unexpected error: {message}"
                );
            }
            assert_eq!(fs::read(destination).unwrap(), before);
        }
    }
}

#[test]
fn preset_layout_remaps_reordered_sources_and_preserves_omission_and_resets() {
    let (root, store, source, _other, ids) = setup();
    let input = root.path().join("reordered-layout.csv");
    fs::write(&input, "proc,user,EventID,host\ncmd,alice,1,WS01\n").unwrap();
    let target = common::import(&store, &input);
    let target_ids = common::column_ids(&store, target);
    let destination = root.path().join("layout.json");
    let mut payload = save_payload(source, &ids, &destination);
    payload.column_order = Some(vec![ids["proc"].clone(), ids["host"].clone()]);
    payload.column_widths = Some([(ids["host"].clone(), 347.0)].into());
    save_preset(&store, payload).unwrap();
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert_eq!(
        loaded.column_order,
        Some(vec![target_ids["proc"].clone(), target_ids["host"].clone()])
    );
    assert_eq!(
        loaded.column_widths,
        Some([(target_ids["host"].clone(), 347.0)].into())
    );
    assert!(loaded.unknown_columns.is_empty());

    let mut payload = save_payload(source, &ids, &destination);
    payload.allow_overwrite = true;
    payload.column_order = Some(Vec::new());
    payload.column_widths = Some(Default::default());
    save_preset(&store, payload).unwrap();
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert_eq!(loaded.column_order, Some(Vec::new()));
    assert_eq!(loaded.column_widths, Some(Default::default()));

    let mut payload = save_payload(source, &ids, &destination);
    payload.allow_overwrite = true;
    save_preset(&store, payload).unwrap();
    let file: serde_json::Value = serde_json::from_slice(&fs::read(&destination).unwrap()).unwrap();
    assert!(file.get("columnOrder").is_none());
    assert!(file.get("columnWidths").is_none());
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert!(loaded.column_order.is_none());
    assert!(loaded.column_widths.is_none());
}

#[test]
fn invalid_preset_layout_is_rejected_before_replacing_a_file_or_applying() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("invalid-layout.json");
    fs::write(&destination, "keep existing output").unwrap();
    let mut invalid_order = save_payload(source, &ids, &destination);
    invalid_order.column_order = Some(vec![ids["host"].clone(), ids["host"].to_uppercase()]);
    assert!(save_preset(&store, invalid_order).is_err());
    assert_eq!(
        fs::read_to_string(&destination).unwrap(),
        "keep existing output"
    );
    for width in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        let mut invalid = save_payload(source, &ids, &destination);
        invalid.column_widths = Some([(ids["host"].clone(), width)].into());
        assert!(save_preset(&store, invalid).is_err(), "{width}");
        assert_eq!(
            fs::read_to_string(&destination).unwrap(),
            "keep existing output"
        );
    }
    for layout in [
        serde_json::json!({"columnOrder": [ids["host"], ids["host"]]}),
        serde_json::json!({"columnWidths": {ids["host"].clone(): 0}}),
        serde_json::json!({"columnWidths": {"": 200}}),
    ] {
        let mut file =
            serde_json::json!({"version": env!("CARGO_PKG_VERSION"), "hiddenColumns": []});
        file.as_object_mut()
            .unwrap()
            .extend(layout.as_object().unwrap().clone());
        fs::write(&destination, serde_json::to_vec(&file).unwrap()).unwrap();
        assert!(load_preset(&store, load_payload(Some(target), &destination)).is_err());
    }
}

#[test]
fn preset_layout_unknown_ids_and_ambiguous_names_cannot_bind_silently() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("unknown-layout.json");
    let mut payload = save_payload(source, &ids, &destination);
    payload.column_order = Some(vec!["missing-order".into()]);
    payload.column_widths = Some([("missing-width".into(), 347.0)].into());
    save_preset(&store, payload).unwrap();
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert_eq!(
        loaded.unknown_columns,
        vec!["missing-order", "missing-width"]
    );

    let mut payload = save_payload(source, &ids, &destination);
    payload.allow_overwrite = true;
    payload.condition = None;
    payload.hidden_columns.clear();
    payload.sort_key = None;
    payload.column_order = Some(vec![ids["host"].clone()]);
    payload.column_widths = Some([(ids["host"].clone(), 347.0)].into());
    save_preset(&store, payload).unwrap();
    let input = root.path().join("duplicate-layout.csv");
    fs::write(&input, "proc,host,user,host\ncmd,left,alice,right\n").unwrap();
    let ambiguous = common::import(&store, &input);
    let error = load_preset(&store, load_payload(Some(ambiguous), &destination)).unwrap_err();
    assert!(String::from(error).contains("missing or ambiguous: host"));
}

#[test]
fn filter_snapshot_survives_disk_reopen_and_reordered_source_query() {
    let (root, store, source, _other, ids) = setup();
    let reordered = root.path().join("reordered-filters.csv");
    let original = fs::read_to_string(root.path().join("a.csv")).unwrap();
    let mut text = String::from("proc,user,EventID,host\n");
    for record in original.lines().skip(1) {
        let values: Vec<_> = record.split(',').collect();
        text.push_str(&format!(
            "{},{},{},{}\n",
            values[3], values[2], values[0], values[1]
        ));
    }
    fs::write(&reordered, text).unwrap();
    let target = common::import(&store, &reordered);
    let target_ids = common::column_ids(&store, target);
    for project_id in [source, target] {
        for (row_index, flag, bookmarked) in [
            (0, "safe", true),
            (1, "safe", true),
            (2, "critical", true),
            (4, "critical", false),
            (6, "suspicious", true),
            (8, "", true),
        ] {
            ops::flags::update_annotation(
                &store,
                ops::flags::UpdateAnnotationPayload {
                    project_id,
                    row_index,
                    patch: AnnotationPatch {
                        flag: Some(flag.into()),
                        memo: Some(Some("<XML>調査, \"quoted\"</XML>\r\n".into())),
                        tags: Some(vec!["review".into()]),
                        bookmarked: Some(bookmarked),
                        ..Default::default()
                    },
                },
            )
            .unwrap();
        }
    }
    let destination = root.path().join("filter-snapshot.json");
    let filters = PresetFilters {
        search: "powershell -\"日本語, <XML>ignored</XML>\"".into(),
        search_columns: vec![ids["proc"].clone()],
        flag_filter: "safe|critical".into(),
        bookmarked_only: true,
    };
    let mut payload = save_payload(source, &ids, &destination);
    payload.filters = Some(filters.clone());
    save_preset(&store, payload).unwrap();
    let bytes = fs::read(&destination).unwrap();
    let file: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(file["filters"], serde_json::to_value(&filters).unwrap());
    drop(store);

    let reopened = ProjectsStore::new(root.path().to_owned()).unwrap();
    let loaded = load_preset(&reopened, load_payload(Some(target), &destination)).unwrap();
    let restored = loaded.filters.unwrap();
    assert_eq!(
        restored.search, filters.search,
        "the exact entered search is retained"
    );
    assert_ne!(ids["proc"], target_ids["proc"]);
    assert_eq!(restored.search_columns, vec![target_ids["proc"].clone()]);
    assert_eq!(restored.flag_filter, "safe|critical");
    assert!(restored.bookmarked_only);
    assert!(loaded.unknown_columns.is_empty());
    let page = ops::rows::query_project_rows(
        &reopened,
        ops::rows::QueryRowsPayload {
            project_id: target,
            spec: ops::rows::QuerySpec {
                filters: QueryFilters {
                    search: Some(restored.search),
                    search_columns: Some(restored.search_columns),
                    flag_filter: Some(restored.flag_filter),
                    bookmarked_only: Some(restored.bookmarked_only),
                    condition: loaded.condition,
                },
                sort_key: loaded.sort_key,
                sort_direction: loaded.sort_direction,
            },
            offset: Some(0),
            limit: Some(20),
        },
    )
    .unwrap();
    assert_eq!(page.total_filtered_rows, 2);
    assert_eq!(
        page.rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>(),
        vec![2, 0]
    );
    assert_eq!(page.rows[0].flag, "critical");
    assert_eq!(page.rows[1].flag, "safe");
    assert!(page.rows.iter().all(|row| row.bookmarked));
    assert_eq!(
        page.rows[0].memo.as_deref(),
        Some("<XML>調査, \"quoted\"</XML>\r\n")
    );
    assert_eq!(
        fs::read(&destination).unwrap(),
        bytes,
        "loading never rewrites the preset"
    );
}

#[test]
fn absent_filter_snapshot_and_explicit_default_reset_remain_distinct() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("optional-filters.json");
    save_preset(&store, save_payload(source, &ids, &destination)).unwrap();
    let file: serde_json::Value = serde_json::from_slice(&fs::read(&destination).unwrap()).unwrap();
    assert!(
        file.get("filters").is_none(),
        "partial saves omit the filter snapshot"
    );
    assert!(
        load_preset(&store, load_payload(Some(target), &destination))
            .unwrap()
            .filters
            .is_none()
    );
    let defaults = PresetFilters {
        search: String::new(),
        search_columns: Vec::new(),
        flag_filter: "all".into(),
        bookmarked_only: false,
    };
    let mut payload = save_payload(source, &ids, &destination);
    payload.allow_overwrite = true;
    payload.filters = Some(defaults.clone());
    save_preset(&store, payload).unwrap();
    let file: serde_json::Value = serde_json::from_slice(&fs::read(&destination).unwrap()).unwrap();
    assert_eq!(
        file["filters"],
        serde_json::json!({
            "search": "", "searchColumns": [], "flagFilter": "all", "bookmarkedOnly": false,
        })
    );
    assert_eq!(
        load_preset(&store, load_payload(Some(target), &destination))
            .unwrap()
            .filters,
        Some(defaults)
    );
}

#[test]
fn invalid_rules_and_patterns_cannot_replace_or_load_a_saved_preset() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("working-preset.json");
    save_preset(&store, save_payload(source, &ids, &destination)).unwrap();
    let original = fs::read(&destination).unwrap();
    let invalid_path = root.path().join("invalid-preset.json");
    let reject = |condition: Option<Node>, patterns: Vec<FormatDefinition>, expected: &str| {
        let mut file: serde_json::Value = serde_json::from_slice(&original).unwrap();
        file["condition"] = serde_json::to_value(&condition).unwrap();
        file["patterns"] = serde_json::to_value(&patterns).unwrap();
        fs::write(&invalid_path, file.to_string()).unwrap();
        let error = load_preset(&store, load_payload(Some(target), &invalid_path))
            .unwrap_err()
            .to_string();
        assert!(error.contains(expected), "{error}");

        let mut payload = save_payload(source, &ids, &destination);
        payload.condition = condition;
        payload.patterns = patterns;
        payload.allow_overwrite = true;
        let error = save_preset(&store, payload).unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
        assert_eq!(fs::read(&destination).unwrap(), original);
    };
    for (op, value, expected) in [
        (Op::Regex, "[", "["),
        (Op::Ge, "not a number or time", "not a number or time"),
        (Op::Kind, "integer", "source cell type"),
    ] {
        let rule = Node::Group(Group {
            kind: GroupKind::Or,
            children: vec![
                nested_condition(&ids),
                Node::Condition(Condition {
                    column: ids["EventID"].clone(),
                    op,
                    values: vec![value.into()],
                    negated: false,
                }),
            ],
        });
        reject(Some(rule), Vec::new(), expected);
    }

    let pattern = |text: &str| FormatDefinition {
        id: "login".into(),
        name: "Login".into(),
        pattern: text.into(),
        value_group: None,
        validation: None,
        examples: None,
    };
    reject(None, vec![pattern("[")], "Invalid format regex");
    let regex = Node::Condition(Condition {
        column: ids["host"].clone(),
        op: Op::Regex,
        values: vec!["host".into(); 32],
        negated: false,
    });
    reject(Some(regex), vec![pattern("login")], "32 compiled patterns");
    let tag = Node::Tag(TagCondition {
        tag: "a".into(),
        negated: false,
    });
    let wide = Node::Group(Group {
        kind: GroupKind::Or,
        children: vec![tag; 1022],
    });
    reject(Some(wide), vec![pattern("login")], "1024 nodes");
}

#[test]
fn sort_direction_is_validated_even_without_preset_filters() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("sort.json");
    for direction in [None, Some("asc"), Some("desc")] {
        let mut payload = save_payload(source, &ids, &destination);
        payload.allow_overwrite = true;
        payload.sort_direction = direction.map(str::to_owned);
        save_preset(&store, payload).unwrap();
        let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
        assert_eq!(loaded.sort_direction.as_deref(), direction);
    }
    let original = fs::read(&destination).unwrap();
    let mut payload = save_payload(source, &ids, &destination);
    payload.allow_overwrite = true;
    payload.sort_direction = Some("dsec".into());
    assert!(save_preset(&store, payload)
        .unwrap_err()
        .to_string()
        .contains("dsec"));
    assert_eq!(fs::read(&destination).unwrap(), original);
    let mut external: serde_json::Value = serde_json::from_slice(&original).unwrap();
    external["sortDirection"] = "dsec".into();
    let invalid_path = root.path().join("external.json");
    fs::write(&invalid_path, external.to_string()).unwrap();
    assert!(
        load_preset(&store, load_payload(Some(target), &invalid_path))
            .unwrap_err()
            .to_string()
            .contains("dsec")
    );
}

#[test]
fn invalid_filter_snapshots_cannot_overwrite_a_saved_file_or_load() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("valid-filters.json");
    save_preset(&store, save_payload(source, &ids, &destination)).unwrap();
    let original = fs::read(&destination).unwrap();
    let defaults = PresetFilters {
        search: String::new(),
        search_columns: Vec::new(),
        flag_filter: "all".into(),
        bookmarked_only: false,
    };
    for invalid in [
        PresetFilters {
            search: "|".into(),
            ..defaults.clone()
        },
        PresetFilters {
            search: "\"\"".into(),
            ..defaults.clone()
        },
        PresetFilters {
            flag_filter: "critical|bogus".into(),
            ..defaults.clone()
        },
        PresetFilters {
            search_columns: vec!["".into()],
            ..defaults.clone()
        },
        PresetFilters {
            search_columns: vec![" \t ".into()],
            ..defaults.clone()
        },
        PresetFilters {
            search_columns: vec![ids["proc"].clone(), ids["proc"].to_uppercase()],
            ..defaults.clone()
        },
    ] {
        let mut payload = save_payload(source, &ids, &destination);
        payload.allow_overwrite = true;
        payload.filters = Some(invalid.clone());
        assert!(save_preset(&store, payload).is_err(), "{invalid:?}");
        assert_eq!(
            fs::read(&destination).unwrap(),
            original,
            "invalid snapshots must fail before replacement"
        );
    }
    let saved_meta = serde_json::to_value(store.try_find(&target).unwrap().unwrap()).unwrap();
    for (index, filters) in [
        serde_json::json!({}),
        serde_json::json!({"search": null, "searchColumns": [], "flagFilter": "all", "bookmarkedOnly": false}),
        serde_json::json!({"search": "|", "searchColumns": [], "flagFilter": "all", "bookmarkedOnly": false}),
        serde_json::json!({"search": "", "searchColumns": [], "flagFilter": "safe|invalid", "bookmarkedOnly": false}),
        serde_json::json!({"search": "", "searchColumns": [ids["proc"], ids["proc"]], "flagFilter": "all", "bookmarkedOnly": false}),
    ].into_iter().enumerate() {
        let path = root.path().join(format!("invalid-filters-{index}.json"));
        let bytes = serde_json::to_vec(&serde_json::json!({"version": env!("CARGO_PKG_VERSION"), "hiddenColumns": [], "filters": filters})).unwrap();
        fs::write(&path, &bytes).unwrap();
        assert!(load_preset(&store, load_payload(Some(target), &path)).is_err(), "case {index}");
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(serde_json::to_value(store.try_find(&target).unwrap().unwrap()).unwrap(), saved_meta,
            "rejected loads must not change case settings");
    }
    assert_eq!(fs::read(&destination).unwrap(), original);
}

#[test]
fn search_scope_unknown_ids_and_ambiguous_source_names_cannot_bind_silently() {
    let (root, store, source, _other, ids) = setup();
    let destination = root.path().join("search-scope.json");
    let mut payload = save_payload(source, &ids, &destination);
    payload.condition = None;
    payload.hidden_columns.clear();
    payload.sort_key = None;
    payload.filters = Some(PresetFilters {
        search: "needle".into(),
        search_columns: vec!["c000005".into()],
        flag_filter: "all".into(),
        bookmarked_only: false,
    });
    save_preset(&store, payload).unwrap();
    let input = root.path().join("extra-search-column.csv");
    fs::write(
        &input,
        "EventID,host,user,proc,extra\n1,WS01,alice,cmd,needle\n",
    )
    .unwrap();
    let target = common::import(&store, &input);
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    assert_eq!(loaded.unknown_columns, vec!["c000005"]);
    assert_eq!(loaded.filters.unwrap().search_columns, vec!["c000005"]);

    let mut payload = save_payload(source, &ids, &destination);
    payload.allow_overwrite = true;
    payload.condition = None;
    payload.hidden_columns.clear();
    payload.sort_key = None;
    payload.filters = Some(PresetFilters {
        search: "WS01".into(),
        search_columns: vec![ids["host"].clone()],
        flag_filter: "all".into(),
        bookmarked_only: false,
    });
    save_preset(&store, payload).unwrap();
    for (name, header, values) in [
        ("missing", "EventID,other,user,proc", "1,WS01,alice,cmd"),
        (
            "ambiguous",
            "host,proc,user,EventID,host",
            "WS01,cmd,alice,1,WS02",
        ),
    ] {
        let input = root.path().join(format!("{name}-search-source.csv"));
        fs::write(&input, format!("{header}\n{values}\n")).unwrap();
        let target = common::import(&store, &input);
        let error = load_preset(&store, load_payload(Some(target), &destination)).unwrap_err();
        assert!(
            String::from(error).contains("missing or ambiguous: host"),
            "{name}"
        );
    }
}

#[test]
fn qualified_search_is_checked_before_replacing_the_preset_file_or_view() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("qualified-search.json");
    let mut payload = save_payload(source, &ids, &destination);
    payload.condition = None;
    payload.hidden_columns.clear();
    payload.sort_key = None;
    payload.filters = Some(PresetFilters {
        search: "host:WS01".into(),
        search_columns: Vec::new(),
        flag_filter: "all".into(),
        bookmarked_only: false,
    });
    save_preset(&store, payload).unwrap();
    let original = fs::read(&destination).unwrap();
    for search in [
        "missing:word",
        "-missing:\"two words\"",
        "host:WS01|missing:WS02",
    ] {
        let mut payload = save_payload(source, &ids, &destination);
        payload.allow_overwrite = true;
        payload.filters = Some(PresetFilters {
            search: search.into(),
            search_columns: Vec::new(),
            flag_filter: "all".into(),
            bookmarked_only: false,
        });
        assert!(String::from(save_preset(&store, payload).unwrap_err())
            .contains("Unknown search column: missing"));
        assert_eq!(fs::read(&destination).unwrap(), original);
    }
    let input = root.path().join("missing-qualified-column.csv");
    fs::write(&input, "proc\npowershell\n").unwrap();
    let missing = common::import(&store, &input);
    let error = load_preset(&store, load_payload(Some(missing), &destination)).unwrap_err();
    assert!(String::from(error).contains("Unknown search column: host"));
    let input = root.path().join("ambiguous-qualified-column.csv");
    fs::write(&input, "host,host\nleft,right\n").unwrap();
    let ambiguous = common::import(&store, &input);
    let error = load_preset(&store, load_payload(Some(ambiguous), &destination)).unwrap_err();
    assert!(String::from(error).contains("Ambiguous search column: host"));
    assert_eq!(fs::read(&destination).unwrap(), original);
    assert!(load_preset(&store, load_payload(Some(target), &destination)).is_ok());
}

#[test]
fn qualified_source_labels_keep_their_text_and_result_after_schema_reordering() {
    let (root, store, source, _target, ids) = setup();
    let input = root.path().join("reordered-qualified-columns.csv");
    fs::write(&input, "host,proc\nWS01,powershell\nWS02,cmd\n").unwrap();
    let target = common::import(&store, &input);
    let destination = root.path().join("reordered-qualified-search.json");
    let search = "proc:powershell|cmd -host:\"WS02\"";
    let mut payload = save_payload(source, &ids, &destination);
    payload.condition = None;
    payload.hidden_columns.clear();
    payload.sort_key = None;
    payload.filters = Some(PresetFilters {
        search: search.into(),
        search_columns: Vec::new(),
        flag_filter: "all".into(),
        bookmarked_only: false,
    });
    save_preset(&store, payload).unwrap();
    let loaded = load_preset(&store, load_payload(Some(target), &destination)).unwrap();
    let filters = loaded.filters.unwrap();
    assert_eq!(
        filters.search, search,
        "preflight must not rewrite entered text"
    );
    let page = ops::rows::query_project_rows(
        &store,
        ops::rows::QueryRowsPayload {
            project_id: target,
            spec: ops::rows::QuerySpec {
                filters: QueryFilters {
                    search: Some(filters.search),
                    ..Default::default()
                },
                ..Default::default()
            },
            offset: Some(0),
            limit: Some(10),
        },
    )
    .unwrap();
    assert_eq!(page.total_filtered_rows, 1);
    assert_eq!(page.rows[0].row_index, 0);
}

#[test]
fn qualified_unicode_labels_keep_their_text_and_result_after_schema_reordering() {
    let (root, store, _, _, ids) = setup();
    let input = root.path().join("unicode-saved.csv");
    fs::write(&input, "ΟΣ,İ\nneedle,correct value\n").unwrap();
    let source = common::import(&store, &input);
    let input = root.path().join("unicode-reordered.csv");
    fs::write(
        &input,
        "İ,ΟΣ\ncorrect value,needle\ncorrect value,miss\nother,needle\n",
    )
    .unwrap();
    let target = common::import(&store, &input);
    let destination = root.path().join("unicode-qualified-search.json");
    let search = "οσ:needle İ:\"correct value\"";
    let mut payload = save_payload(source, &ids, &destination);
    payload.condition = None;
    payload.hidden_columns.clear();
    payload.sort_key = None;
    payload.filters = Some(PresetFilters {
        search: search.into(),
        search_columns: Vec::new(),
        flag_filter: "all".into(),
        bookmarked_only: false,
    });
    save_preset(&store, payload).unwrap();
    let filters = load_preset(&store, load_payload(Some(target), &destination))
        .unwrap()
        .filters
        .unwrap();
    assert_eq!(filters.search, search);
    let page = ops::rows::query_project_rows(
        &store,
        ops::rows::QueryRowsPayload {
            project_id: target,
            spec: ops::rows::QuerySpec {
                filters: QueryFilters {
                    search: Some(filters.search),
                    ..Default::default()
                },
                ..Default::default()
            },
            offset: Some(0),
            limit: Some(10),
        },
    )
    .unwrap();
    assert_eq!(page.total_filtered_rows, 1);
    assert_eq!(page.rows[0].row_index, 0);
}

#[test]
fn qualified_search_preflight_keeps_literal_colons_and_tags() {
    let (root, store, source, target, ids) = setup();
    let destination = root.path().join("qualified-search-special.json");
    for search in ["\"missing:literal\"", "@tag:review", "-@tag:*"] {
        let mut payload = save_payload(source, &ids, &destination);
        payload.allow_overwrite = true;
        payload.condition = None;
        payload.hidden_columns.clear();
        payload.sort_key = None;
        payload.filters = Some(PresetFilters {
            search: search.into(),
            search_columns: Vec::new(),
            flag_filter: "all".into(),
            bookmarked_only: false,
        });
        save_preset(&store, payload).unwrap();
        assert_eq!(
            load_preset(&store, load_payload(Some(target), &destination))
                .unwrap()
                .filters
                .unwrap()
                .search,
            search
        );
    }
}

#[test]
fn qualified_internal_ids_cannot_silently_target_another_source_after_reordering() {
    let (root, store, source, same_schema, ids) = setup();
    let destination = root.path().join("qualified-internal-id.json");
    let mut payload = save_payload(source, &ids, &destination);
    payload.condition = None;
    payload.hidden_columns.clear();
    payload.sort_key = None;
    let search = format!("{}:WS01", ids["host"]);
    payload.filters = Some(PresetFilters {
        search: search.clone(),
        search_columns: Vec::new(),
        flag_filter: "all".into(),
        bookmarked_only: false,
    });
    save_preset(&store, payload).unwrap();
    let loaded = load_preset(&store, load_payload(Some(same_schema), &destination)).unwrap();
    assert_eq!(loaded.filters.unwrap().search, search);
    let input = root.path().join("swapped-internal-id.csv");
    fs::write(&input, "host,proc\nWS01,powershell\n").unwrap();
    let swapped = common::import(&store, &input);
    let error = load_preset(&store, load_payload(Some(swapped), &destination)).unwrap_err();
    assert!(String::from(error).contains("refers to a different source"));

    let mut preset: serde_json::Value =
        serde_json::from_slice(&fs::read(&destination).unwrap()).unwrap();
    preset.as_object_mut().unwrap().remove("columns");
    for columns in [None, Some(serde_json::json!([]))] {
        if let Some(columns) = columns {
            preset["columns"] = columns;
        }
        fs::write(&destination, preset.to_string()).unwrap();
        let error = load_preset(&store, load_payload(Some(swapped), &destination)).unwrap_err();
        assert!(String::from(error).contains("Unknown search column"));
    }
}

#[test]
fn a_portable_search_cannot_rebind_an_id_like_header_or_a_duplicate_header() {
    let (root, store, _, _, _) = setup();
    for (name, first_csv, next_csv, search) in [
        (
            "id-like",
            "c000003,other\nneedle,0\nabsent,0\n",
            "c000003,other,unrelated\nneedle,0,absent\nabsent,0,needle\n",
            "c000003:\"needle\"",
        ),
        (
            "duplicate",
            "host,host,x\nabsent,needle,0\nneedle,absent,0\n",
            "x,host,host\n0,absent,needle\n0,needle,absent\n",
            "c000002:needle",
        ),
    ] {
        let case = |filename: &str, data: &str| {
            let path = root.path().join(format!("{name}-{filename}.csv"));
            fs::write(&path, data).unwrap();
            common::import(&store, &path)
        };
        let first = case("first", first_csv);
        let next = case("next", next_csv);
        let result_row = |project_id| {
            let page = ops::rows::query_project_rows(
                &store,
                ops::rows::QueryRowsPayload {
                    project_id,
                    spec: ops::rows::QuerySpec {
                        filters: QueryFilters {
                            search: Some(search.into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    offset: None,
                    limit: Some(10),
                },
            )
            .unwrap();
            assert_eq!(page.total_filtered_rows, 1);
            page.rows[0].row_index
        };
        assert_eq!((result_row(first), result_row(next)), (0, 1));
        let path = root.path().join(format!("{name}.json"));
        save_preset(
            &store,
            SavePresetPayload {
                patterns: Vec::new(),
                project_id: first,
                name: None,
                condition: None,
                hidden_columns: vec![],
                sort_key: None,
                sort_direction: None,
                column_order: None,
                column_widths: None,
                destination: path.to_string_lossy().into(),
                allow_overwrite: false,
                filters: Some(PresetFilters {
                    search: search.into(),
                    search_columns: vec![],
                    flag_filter: "all".into(),
                    bookmarked_only: false,
                }),
            },
        )
        .unwrap();
        assert!(load_preset(&store, load_payload(Some(first), &path)).is_ok());
        let error = load_preset(&store, load_payload(Some(next), &path)).unwrap_err();
        assert!(
            error.to_string().contains("Preset search column"),
            "{error}"
        );
    }
}

#[test]
fn preset_search_rejects_display_aliases_that_rebind_to_other_sources() {
    let (root, store, _, _, ids) = setup();
    for (filename, source_text, target_text, search, source_scope) in [
        (
            "unnamed.csv",
            ",message\nalpha,clear\nclear,alpha\n",
            "column 1,,message\nalpha,clear,clear\nclear,alpha,clear\n",
            r#""column 1":alpha"#,
            "c000002:alpha",
        ),
        (
            "nested.jsonl",
            "{\"actor\":{\"name\":\"alpha\"}}\n{\"actor\":{\"name\":\"clear\"}}\n",
            "actor/name,/actor/name\nalpha,clear\nclear,alpha\n",
            r#""actor/name":alpha"#,
            "/actor/name:alpha",
        ),
    ] {
        let source = root.path().join(filename);
        let target = root.path().join(format!("{filename}-target.csv"));
        fs::write(&source, source_text).unwrap();
        fs::write(&target, target_text).unwrap();
        let source = common::import(&store, &source);
        let target = common::import(&store, &target);
        let matched = |project_id, search: &str| {
            let page = ops::rows::query_project_rows(
                &store,
                ops::rows::QueryRowsPayload {
                    project_id,
                    spec: ops::rows::QuerySpec {
                        filters: QueryFilters {
                            search: Some(search.into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    offset: None,
                    limit: None,
                },
            )
            .unwrap();
            assert_eq!(page.total_filtered_rows, 1);
            page.rows[0].row_index
        };
        assert_eq!(
            (
                matched(source, search),
                matched(target, search),
                matched(target, source_scope)
            ),
            (0, 0, 1)
        );
        let path = root.path().join(format!("{filename}-preset.json"));
        let mut payload = save_payload(source, &ids, &path);
        payload.condition = None;
        payload.hidden_columns.clear();
        payload.sort_key = None;
        payload.filters = Some(PresetFilters {
            search: search.into(),
            search_columns: Vec::new(),
            flag_filter: "all".into(),
            bookmarked_only: false,
        });
        save_preset(&store, payload).unwrap();
        assert_eq!(
            load_preset(&store, load_payload(Some(source), &path))
                .unwrap()
                .filters
                .unwrap()
                .search,
            search
        );
        let error = load_preset(&store, load_payload(Some(target), &path))
            .unwrap_err()
            .to_string();
        assert!(error.contains("refers to a different source"), "{error}");
    }
}

#[test]
fn named_preset_search_preserves_matching_csv_and_json_fields() {
    let (root, store, _, _, ids) = setup();
    let csv = root.path().join("named-search.csv");
    let json = root.path().join("named-search.jsonl");
    fs::write(&csv, "host,Host Name\nalpha,matched phrase\nalpha,other\n").unwrap();
    fs::write(
        &json,
        concat!(
            "{\"HOST NAME\":\"matched phrase\",\"host\":\"alpha\"}\n",
            "{\"HOST NAME\":\"other\",\"host\":\"alpha\"}\n",
        ),
    )
    .unwrap();
    let csv = common::import(&store, &csv);
    let json = common::import(&store, &json);
    let search = r#"host:alpha "Host Name":"matched phrase""#;
    for (index, (source, target)) in [(csv, json), (json, csv)].into_iter().enumerate() {
        let path = root.path().join(format!("cross-format-{index}.json"));
        let mut payload = save_payload(source, &ids, &path);
        payload.condition = None;
        payload.hidden_columns.clear();
        payload.sort_key = None;
        payload.filters = Some(PresetFilters {
            search: search.into(),
            search_columns: Vec::new(),
            flag_filter: "all".into(),
            bookmarked_only: false,
        });
        save_preset(&store, payload).unwrap();
        let filters = load_preset(&store, load_payload(Some(target), &path))
            .unwrap()
            .filters
            .unwrap();
        assert_eq!(filters.search, search);
        let page = ops::rows::query_project_rows(
            &store,
            ops::rows::QueryRowsPayload {
                project_id: target,
                spec: ops::rows::QuerySpec {
                    filters: QueryFilters {
                        search: Some(filters.search),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        assert_eq!(page.total_filtered_rows, 1);
        assert_eq!(page.rows[0].row_index, 0);
    }
}

#[test]
fn transformed_group_keys_cannot_swap_duplicate_source_columns() {
    use serde_json::{from_value, json};
    let (root, store) = common::workspace();
    let destination = root.path().join("columns.json");
    let path = root.path().join("source.csv");
    for (data, granularity) in [
        ("t,time,time\n1,2025-01-01,2025-01-02\n", "day"),
        ("t,ip,ip\n1,bad,safe\n2\n", "exact"),
    ] {
        fs::write(&path, data).unwrap();
        let source = ops::projects::create_project(
            &store,
            from_value(json!({
                "path":path, "importOptions":{"recover":true}
            }))
            .unwrap(),
        )
        .unwrap();
        let group = |column| {
            ops::group::open_group_csv(&store, from_value(json!({
            "projectId":source.meta.id, "groupColumns":[column], "groupGranularities":[granularity]
        })).unwrap(), &trivium_engine::jobs::JobContext::none()).unwrap().meta.id
        };
        let first = group("c000002");
        save_preset(&store, from_value(json!({
            "projectId":first,"destination":destination,"allowOverwrite":true,"sortKey":"c000001"
        })).unwrap()).unwrap();
        assert!(load_preset(&store, load_payload(Some(group("c000002")), &destination)).is_ok());
        assert!(load_preset(&store, load_payload(Some(group("c000003")), &destination)).is_err());
    }
}

#[test]
fn group_presets_bind_to_the_input_and_missing_marker_not_the_generated_heading() {
    use serde_json::{from_value, json};
    let (root, store) = common::workspace();
    let path = root.path().join("events.csv");
    let preset = root.path().join("rules.json");
    let group = |data: &str, options: serde_json::Value, granularity: &str| {
        fs::write(&path, data).unwrap();
        let source = ops::projects::create_project(
            &store,
            from_value(json!({
                "path":path, "importOptions":options
            }))
            .unwrap(),
        )
        .unwrap();
        ops::group::open_group_csv(&store, from_value(json!({
            "projectId":source.meta.id,"groupColumns":["c000001"],"groupGranularities":[granularity]
        })).unwrap(), &trivium_engine::jobs::JobContext::none()).unwrap().meta.id
    };
    let save = |id: Uuid, text: &str| {
        save_preset(
            &store,
            from_value(json!({
                "projectId":id, "destination":preset, "allowOverwrite":true,
                "condition":{"column":"c000001","op":"eq","values":[text]}
            }))
            .unwrap(),
        )
        .unwrap();
    };
    let load = |id| load_preset(&store, load_payload(Some(id), &preset));
    let csv = "column 1,column 1 (day UTC)\n2026-03-02,x\n";
    save(group(csv, json!({}), "day"), "2026-03-02");
    load(group(
        csv,
        json!({"excludedColumns":[[1,"column 1 (day UTC)"]]}),
        "day",
    ))
    .unwrap();
    assert!(load(group("2026-03-02,x\n", json!({"hasHeaders":false}), "day")).is_err());

    let json = root.path().join("sparse.jsonl");
    let sparse = |value: &str| {
        fs::write(&json, format!("{{\"name\":\"{value}\"}}\n{{}}\n")).unwrap();
        let id = common::import(&store, &json);
        ops::group::open_group_csv(
            &store,
            from_value(json!({
                "projectId":id,"groupColumns":["c000001"]
            }))
            .unwrap(),
            &trivium_engine::jobs::JobContext::none(),
        )
        .unwrap()
        .meta
        .id
    };
    save(sparse("alice"), "(missing / null)");
    load(sparse("bob")).unwrap();
    assert!(load(sparse("(missing / null)")).is_err());
}
