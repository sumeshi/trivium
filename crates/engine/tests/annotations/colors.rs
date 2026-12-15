//! Conditional row colors: persistence, query coloring, single-row coloring,
//! validation, and clearing.

use trivium_engine::annotation::AnnotationPatch;
use std::fs;
use std::path::PathBuf;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::condition::{Condition, Group, GroupKind, Node, Op, TagCondition};
use trivium_engine::models::ColorRule;
use trivium_engine::ops;
use trivium_engine::ops::flags::UpdateAnnotationPayload;
use trivium_engine::ops::projects::{CreateProjectPayload, ProjectRequest};
use trivium_engine::ops::rows::{
    query_project_rows, QueryRowsPayload, QueryRowsResponse, QuerySpec,
};
use trivium_engine::ops::rules::{color_rules, save_color_rules, SaveColorRulesPayload};
use trivium_engine::storage::{load_setting_bytes, save_setting_bytes};
use trivium_engine::store::ProjectsStore;

use crate::common;

// 12 rows: first 6 are alice, last 6 are bob. EventID varies per row.
fn write_fixture(root: &std::path::Path) -> PathBuf {
    let path = root.join("colors.csv");
    let body = "ts,EventID,host,user,proc\n\
2024-01-01T00:00:01,4688,WS01,alice,powershell\n\
2024-01-01T00:00:02,4624,WS02,alice,explorer\n\
2024-01-01T00:00:03,4625,WS03,alice,cmd\n\
2024-01-01T00:00:04,4624,WS04,alice,explorer\n\
2024-01-01T00:00:05,4625,WS05,alice,cmd\n\
2024-01-01T00:00:06,4688,WS06,alice,powershell\n\
2024-01-01T00:00:07,4624,WS07,bob,explorer\n\
2024-01-01T00:00:08,4625,WS08,bob,cmd\n\
2024-01-01T00:00:09,4688,WS09,bob,powershell\n\
2024-01-01T00:00:10,4624,WS10,bob,explorer\n\
2024-01-01T00:00:11,4625,WS11,bob,cmd\n\
2024-01-01T00:00:12,4688,WS12,bob,powershell\n";
    fs::write(&path, body).expect("failed to write fixture");
    path
}

fn setup() -> (
    PathBuf,
    ProjectsStore,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let root = std::env::temp_dir().join(format!("trivium-colors-{}", Uuid::new_v4()));
    fs::create_dir_all(&root).expect("failed to create temp dir");
    let store = ProjectsStore::new(root.clone()).expect("failed to create store");
    let csv = write_fixture(&root);
    let summary = ops::projects::create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: csv.to_string_lossy().to_string(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .expect("failed to create project");
    let ids = common::column_ids(&store, summary.meta.id);
    (root, store, summary.meta.id, ids)
}

fn condition(column: &str, op: Op, values: &[&str]) -> Node {
    Node::Condition(Condition {
        column: column.to_string(),
        op,
        values: values.iter().map(|value| value.to_string()).collect(),
        negated: false,
    })
}

fn rule(name: &str, condition: Node, color: &str) -> ColorRule {
    ColorRule {
        name: name.to_string(),
        condition,
        color: color.to_string(),
    }
}

fn save(store: &ProjectsStore, id: Uuid, rules: Vec<ColorRule>) -> Vec<ColorRule> {
    save_color_rules(
        store,
        SaveColorRulesPayload {
            project_id: id,
            rules,
        },
    )
    .expect("save color rules failed")
    .rules
}

fn load(store: &ProjectsStore, id: Uuid) -> Vec<ColorRule> {
    color_rules(store, ProjectRequest { project_id: id })
        .expect("load color rules failed")
        .rules
}

fn query(store: &ProjectsStore, id: Uuid) -> QueryRowsResponse {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec: QuerySpec {
                filters: QueryFilters::default(),
                sort_key: None,
                sort_direction: None,
            },
            offset: None,
            limit: None,
        },
    )
    .expect("query failed")
}

fn sorted_query(store: &ProjectsStore, id: Uuid, event_id: &str) -> QueryRowsResponse {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec: QuerySpec {
                filters: QueryFilters::default(),
                sort_key: Some(event_id.to_string()),
                sort_direction: Some("asc".to_string()),
            },
            offset: None,
            limit: None,
        },
    )
    .expect("sorted query failed")
}

fn event_ids(rows: &[trivium_engine::models::ProjectRow], event_id: &str) -> Vec<String> {
    rows.iter()
        .map(|row| common::cell_text(row, event_id).unwrap_or("").to_string())
        .collect()
}

#[test]
fn color_rules_save_and_load_roundtrip() {
    let (root, store, id, ids) = setup();
    let user_id = common::id(&ids, "user");
    let rules = vec![
        rule(
            "alice-red",
            condition(&user_id, Op::Contains, &["alice"]),
            "#FF0000",
        ),
        rule(
            "bob-short",
            condition(&user_id, Op::Contains, &["bob"]),
            "#FF5",
        ),
    ];

    let saved = save(&store, id, rules.clone());
    assert_eq!(saved.len(), 2);
    assert_eq!(saved[0].color, "#ff0000");
    assert_eq!(saved[1].color, "#ff5");

    let loaded = load(&store, id);
    assert_eq!(loaded, saved);
    assert_eq!(loaded[0].name, "alice-red");
    assert_eq!(loaded[0].condition, rules[0].condition);
    assert_eq!(loaded[1].name, "bob-short");

    let _ = fs::remove_dir_all(root);
}

#[test]
fn query_colors_matching_rows_and_keeps_order_and_counts() {
    let (root, store, id, ids) = setup();
    let user_id = common::id(&ids, "user");
    let event_id = common::id(&ids, "EventID");
    let before = sorted_query(&store, id, &event_id);
    assert!(before.rows.iter().all(|row| row.color.is_none()));

    save(
        &store,
        id,
        vec![rule(
            "alice-red",
            condition(&user_id, Op::Contains, &["alice"]),
            "#ff0000",
        )],
    );

    let after = sorted_query(&store, id, &event_id);
    assert_eq!(after.total_filtered_rows, before.total_filtered_rows);
    assert_eq!(
        event_ids(&after.rows, &event_id),
        event_ids(&before.rows, &event_id)
    );
    assert_eq!(
        after
            .rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>(),
        before
            .rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>()
    );

    for row in &after.rows {
        let user = common::cell_text(row, &user_id).unwrap_or_default();
        if user == "alice" {
            assert_eq!(
                row.color.as_deref(),
                Some("#ff0000"),
                "row {:?}",
                row.row_index
            );
        } else {
            assert!(row.color.is_none(), "row {:?}", row.row_index);
        }
    }

    let _ = fs::remove_dir_all(root);
}

#[test]
fn flag_update_then_query_returns_matching_row_color() {
    let (root, store, id, ids) = setup();
    let user_id = common::id(&ids, "user");
    save(
        &store,
        id,
        vec![rule(
            "alice-red",
            condition(&user_id, Op::Contains, &["alice"]),
            "#ff0000",
        )],
    );

    let updated = ops::flags::update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index: 0,
            patch: AnnotationPatch {
                flag: Some("suspicious".to_string()),
                ..Default::default()
            },
        },
    )
    .expect("update flag failed");
    assert_eq!(updated.entry.expect("entry missing").flag, "suspicious");

    let rows = query(&store, id).rows;
    let alice = rows.iter().find(|row| row.row_index == 0).expect("row 0");
    assert_eq!(common::cell_text(alice, &user_id), Some("alice"));
    assert_eq!(alice.color.as_deref(), Some("#ff0000"));

    ops::flags::update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index: 6,
            patch: AnnotationPatch {
                flag: Some("safe".to_string()),
                ..Default::default()
            },
        },
    )
    .expect("update flag failed");

    let rows = query(&store, id).rows;
    let bob = rows.iter().find(|row| row.row_index == 6).expect("row 6");
    assert_eq!(bob.color, None);

    let _ = fs::remove_dir_all(root);
}

#[test]
fn invalid_colors_and_too_many_rules_fail_and_missing_columns_are_ignored() {
    let (root, store, id, ids) = setup();
    let user_id = common::id(&ids, "user");

    let invalid = save_color_rules(
        &store,
        SaveColorRulesPayload {
            project_id: id,
            rules: vec![rule(
                "bad",
                condition(&user_id, Op::Contains, &["alice"]),
                "#red",
            )],
        },
    )
    .expect_err("invalid color must fail");
    assert!(
        invalid.to_string().contains("Invalid color"),
        "unexpected error: {invalid}"
    );

    let too_many: Vec<ColorRule> = (0..51)
        .map(|index| {
            rule(
                &format!("rule-{index}"),
                condition(&user_id, Op::Contains, &["alice"]),
                "#ff0000",
            )
        })
        .collect();
    let overflow = save_color_rules(
        &store,
        SaveColorRulesPayload {
            project_id: id,
            rules: too_many,
        },
    )
    .expect_err("51 rules must fail");
    assert!(
        overflow
            .to_string()
            .contains("Too many color rules (max 50)."),
        "unexpected error: {overflow}"
    );

    save(
        &store,
        id,
        vec![rule(
            "missing-column",
            condition("not_exists", Op::Contains, &["anything"]),
            "#00ff00",
        )],
    );
    let response = query(&store, id);
    assert_eq!(response.total_filtered_rows, 12);
    assert!(response.rows.iter().all(|row| row.color.is_none()));

    let _ = fs::remove_dir_all(root);
}

#[test]
fn annotation_tag_color_rules_are_rejected_on_save_and_ignored_on_load() {
    let (root, store, id, ids) = setup();
    let project_dir = store.project_dir(&id);
    let valid = save(
        &store,
        id,
        vec![rule(
            "alice-red",
            condition(&common::id(&ids, "user"), Op::Eq, &["alice"]),
            "#ff0000",
        )],
    );
    let original = load_setting_bytes(&project_dir, "colors").unwrap();
    let invalid = rule(
        "without-review",
        Node::Group(Group {
            kind: GroupKind::And,
            children: vec![Node::Group(Group {
                kind: GroupKind::Or,
                children: vec![Node::Tag(TagCondition {
                    tag: "review".into(),
                    negated: true,
                })],
            })],
        }),
        "#00ff00",
    );
    let mut replacement = valid.clone();
    replacement[0].color = "#0000ff".into();
    replacement.push(invalid.clone());
    let error = save_color_rules(
        &store,
        SaveColorRulesPayload {
            project_id: id,
            rules: replacement,
        },
    )
    .expect_err("nested tag predicate must be rejected");
    assert!(error.to_string().contains("annotation tags"), "{error}");
    assert_eq!(
        load_setting_bytes(&project_dir, "colors").unwrap(),
        original
    );

    let stored = serde_json::to_vec(&[invalid, valid[0].clone()]).unwrap();
    save_setting_bytes(&project_dir, "colors", &stored).unwrap();
    assert_eq!(load(&store, id), valid);
    let response = query(&store, id);
    assert_eq!(response.rows[0].color.as_deref(), Some("#ff0000"));
    assert_eq!(response.rows[6].color, None);
    assert_eq!(
        load_setting_bytes(&project_dir, "colors").unwrap(),
        Some(stored)
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn clearing_rules_removes_colors_from_query_results() {
    let (root, store, id, ids) = setup();
    let user_id = common::id(&ids, "user");
    save(
        &store,
        id,
        vec![rule(
            "alice-red",
            condition(&user_id, Op::Contains, &["alice"]),
            "#ff0000",
        )],
    );
    assert!(query(&store, id).rows.iter().any(|row| row.color.is_some()));

    let cleared = save(&store, id, Vec::new());
    assert!(cleared.is_empty());
    assert!(load(&store, id).is_empty());
    assert!(query(&store, id).rows.iter().all(|row| row.color.is_none()));

    let _ = fs::remove_dir_all(root);
}

#[test]
fn hidden_color_inputs_keep_the_same_meaning_as_search() {
    let (root, store, id, ids) = setup();
    let user = common::id(&ids, "user");
    let visible = vec![common::id(&ids, "host")];
    let conditions = [
        condition("", Op::Contains, &["powershell"]),
        condition("", Op::Regex, &["alice powershell$"]),
        condition(&user.to_uppercase(), Op::Eq, &["alice"]),
    ];
    for predicate in conditions {
        save(
            &store,
            id,
            vec![rule("highlight", predicate.clone(), "#abc")],
        );
        let page = |condition| {
            ops::rows::query_project_rows_with_projection(
                &store,
                QueryRowsPayload {
                    project_id: id,
                    spec: QuerySpec {
                        filters: QueryFilters {
                            condition,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    offset: None,
                    limit: None,
                },
                Some(&visible),
                &trivium_engine::jobs::JobContext::none(),
            )
            .unwrap()
            .rows
        };
        let expected: Vec<_> = page(Some(predicate))
            .into_iter()
            .map(|row| row.row_index)
            .collect();
        assert!(!expected.is_empty());
        let colored: Vec<_> = page(None)
            .into_iter()
            .filter_map(|row| {
                assert_eq!(row.cells.len(), 1);
                row.color.map(|_| row.row_index)
            })
            .collect();
        assert_eq!(colored, expected);
    }
    let _ = fs::remove_dir_all(root);
}

#[test]
fn invalid_color_predicates_cannot_break_pages_or_overwrite_valid_rules() {
    let (root, store, id, ids) = setup();
    let user = common::id(&ids, "user");
    let valid = rule("alice", condition(&user, Op::Eq, &["alice"]), "#abc");
    let invalid = rule("bad regex", condition(&user, Op::Regex, &["["]), "#def");
    save(&store, id, vec![valid.clone()]);
    let rules = vec![invalid, valid.clone()];
    assert!(save_color_rules(
        &store,
        SaveColorRulesPayload {
            project_id: id,
            rules: rules.clone()
        }
    )
    .is_err());
    assert_eq!(load(&store, id), vec![valid]);
    let bytes = serde_json::to_vec(&rules).unwrap();
    let dir = store.project_dir(&id);
    save_setting_bytes(&dir, "colors", &bytes).unwrap();
    let page = query(&store, id);
    assert_eq!(page.rows.len(), 12);
    assert_eq!(page.rows[0].color.as_deref(), Some("#abc"));
    assert!(page.rows[6].color.is_none());
    assert_eq!(load_setting_bytes(&dir, "colors").unwrap(), Some(bytes));
    let _ = fs::remove_dir_all(root);
}
