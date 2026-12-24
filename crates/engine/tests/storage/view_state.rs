//! Per-project view state: independent from annotations, atomic on disk.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use trivium_engine::annotation::AnnotationPatch;

use serde_json::json;
use uuid::Uuid;

use trivium_engine::models::{ViewState, VIEW_STATE_VERSION};
use trivium_engine::ops;
use trivium_engine::ops::flags::UpdateAnnotationPayload;
use trivium_engine::ops::projects::{self, ProjectRequest};
use trivium_engine::ops::view::{
    load_view_state, save_view_state, SaveViewStatePayload, ViewStateRequest,
};
use trivium_engine::storage::{load_setting_bytes, project_database_path, save_setting_bytes};
use trivium_engine::store::ProjectsStore;

use crate::common;

fn write_csv(path: &Path, rows: usize) {
    let mut text = String::from("host,user,proc\n");
    for index in 0..rows {
        text.push_str(&format!(
            "WS{:02},user{},proc{}\n",
            index + 1,
            index % 3,
            index
        ));
    }
    fs::write(path, text).expect("failed to write fixture");
}

fn setup() -> (tempfile::TempDir, ProjectsStore, Uuid, Uuid) {
    let (root, store) = common::workspace();

    let path_a = root.path().join("a.csv");
    write_csv(&path_a, 6);
    let path_b = root.path().join("b.csv");
    write_csv(&path_b, 4);

    let id_a = common::import(&store, &path_a);
    let id_b = common::import(&store, &path_b);
    (root, store, id_a, id_b)
}

fn load(store: &ProjectsStore, project_id: Uuid) -> Option<ViewState> {
    load_view_state(store, ViewStateRequest { project_id })
        .expect("failed to load view state")
        .state
}

fn load_status(store: &ProjectsStore, project_id: Uuid) -> String {
    load_view_state(store, ViewStateRequest { project_id })
        .expect("failed to load view state")
        .status
        .as_str()
        .to_string()
}

fn save(store: &ProjectsStore, project_id: Uuid, state: &ViewState) {
    save_view_state(
        store,
        SaveViewStatePayload {
            expected_revision: None,
            project_id,
            state: state.clone(),
        },
    )
    .expect("failed to save view state");
}

fn sample_state() -> ViewState {
    let mut widths = BTreeMap::new();
    widths.insert("c000001".to_string(), 176.0);
    widths.insert("c000002".to_string(), 324.5);
    ViewState {
        version: VIEW_STATE_VERSION,
        search: "powershell".to_string(),
        search_columns: vec!["c000002".to_string()],
        condition: Some(json!({
            "type": "group",
            "id": "root",
            "kind": "and",
            "collapsed": false,
            "children": [{
                "type": "condition",
                "id": "leaf-1",
                "column": "c000003",
                "op": "eq",
                "value": "proc1",
                "negated": true
            }]
        })),
        flag_filter: "suspicious".to_string(),
        bookmarked_only: true,
        sort_key: Some("c000001".to_string()),
        sort_direction: "desc".to_string(),
        hidden_columns: vec!["c000003".to_string()],
        column_widths: widths,
        note_column_width: Some(154.0),
        column_order: Some(vec![
            "c000002".to_string(),
            "c000001".to_string(),
            "c000003".to_string(),
        ]),
        column_formats: Some(BTreeMap::from([("c000003".to_string(), "iso".to_string())])),
        frozen_through: None,
        group_panel: Some(serde_json::from_value(json!({
            "open":true,"columns":["c000003"],"granularities":{"c000003":"exact"},
            "sortBy":"count","sortDirection":"desc","timeColumn":"c000001",
            "filter":{"ids":["filter"],"selection":{"columns":["c000002"],"path":[
                {"label":"1","value":"1","valueKind":"string","quoted":true,"count":2,"children":[]}
            ]}}
        })).unwrap()),
        logical_row: 17,
    }
}

#[test]
fn equivalent_views_keep_the_revision_but_a_real_change_retires_it() {
    let (_root, store, project_id, _) = setup();
    let mut state = sample_state();
    let panel = state.group_panel.as_mut().unwrap();
    panel.columns.push("c000001".into());
    panel
        .granularities
        .insert("c000001".into(), panel.granularities["c000003"]);
    state
        .column_formats
        .as_mut()
        .unwrap()
        .insert("c000002".into(), "+09:00".into());
    let write = |state: &ViewState, expected: Option<&str>| {
        save_view_state(
            &store,
            SaveViewStatePayload {
                project_id,
                state: state.clone(),
                expected_revision: expected.map(str::to_owned),
            },
        )
        .unwrap()
    };
    let initial = write(&state, None).unwrap();
    let mut input = serde_json::to_value(&state).unwrap();
    for path in [
        "/condition",
        "/condition/children/0",
        "/columnWidths",
        "/columnFormats",
        "/groupPanel/granularities",
    ] {
        let fields = input.pointer_mut(path).unwrap().as_object_mut().unwrap();
        let key = fields.keys().next().unwrap().clone();
        let value = fields.remove(&key).unwrap();
        fields.insert(key, value);
    }
    let mut reordered: ViewState = serde_json::from_value(input).unwrap();
    assert_eq!(write(&reordered, Some(&initial)).as_ref(), Some(&initial));
    reordered.search = "new search".into();
    let changed = write(&reordered, Some(&initial)).unwrap();
    assert_ne!(initial, changed);
    assert_eq!(write(&state, Some(&initial)), None);
    assert_eq!(load(&store, project_id), Some(reordered));
}

#[test]
fn view_state_round_trips_all_fields() {
    let (_root, store, id, _) = setup();
    let state = sample_state();

    save(&store, id, &state);
    let loaded = load(&store, id).expect("expected saved view state");

    assert_eq!(loaded, state);
    assert_eq!(loaded.version, VIEW_STATE_VERSION);
}

#[test]
fn saved_view_search_uses_the_shared_search_trim_rule() {
    let (_root, store, id, _) = setup();
    let mut state = sample_state();
    state.search = " \u{feff} ".into();
    save(&store, id, &state);
    assert_eq!(load(&store, id).unwrap().search, "");
}

#[test]
fn saved_views_validate_search_syntax_and_size_before_replacing_the_view() {
    let (_root, store, id, _) = setup();
    let original = sample_state();
    save(&store, id, &original);

    for (search, expected) in [
        ("|".to_string(), "Invalid search query"),
        ("missing:login".to_string(), "Unknown search column"),
        ("powershell |".to_string(), "Invalid search query"),
        ("a".repeat(64 * 1024 + 1), "64 KiB"),
    ] {
        let mut invalid = sample_state();
        invalid.search = search;
        let error = save_view_state(
            &store,
            SaveViewStatePayload {
                project_id: id,
                state: invalid,
                expected_revision: None,
            },
        )
        .expect_err("invalid search must be rejected");
        assert!(
            error.to_string().contains(expected),
            "unexpected error: {error}"
        );
        assert_eq!(load(&store, id), Some(original.clone()));
    }
}

#[test]
fn legacy_invalid_search_is_cleared_on_load_and_can_be_saved() {
    let (_root, store, id, _) = setup();
    let directory = store.project_dir(&id);
    let mut invalid = sample_state();
    invalid.search = "|".into();
    save_setting_bytes(
        &directory,
        "view_state",
        &serde_json::to_vec(&invalid).unwrap(),
    )
    .unwrap();
    assert_eq!(load_status(&store, id), "ok");
    let loaded = load(&store, id).expect("legacy invalid search should still load");
    assert_eq!(loaded.search, "");
    assert_eq!(loaded.search_columns, invalid.search_columns);
    assert_eq!(loaded.flag_filter, invalid.flag_filter);
    assert_eq!(loaded.condition, invalid.condition);
    let mut repaired = loaded;
    repaired.search = "powershell".into();
    save(&store, id, &repaired);
    assert_eq!(load(&store, id), Some(repaired));
}

#[test]
fn saved_views_validate_pattern_rules_before_replacing_the_view() {
    let (_root, store, id, _) = setup();
    let state = |pattern: &str| ViewState {
        condition: Some(json!({
            "type": "group", "id": "root", "kind": "and", "collapsed": false,
            "children": [{
                "type": "format", "id": "leaf", "columns": ["c000001"], "negated": false,
                "format": {"schemaVersion": 1, "id": "test-format", "name": "Test", "pattern": pattern,
                    "examples": [{"text": "a", "values": ["a"]}]}
            }]
        })),
        ..Default::default()
    };
    for pattern in ["(?<=x)y", "b"] {
        assert!(save_view_state(
            &store,
            SaveViewStatePayload {
                project_id: id,
                state: state(pattern),
                expected_revision: None,
            }
        )
        .is_err());
    }
    assert!(load(&store, id).is_none());
    save(&store, id, &state("a"));
    assert!(load(&store, id).is_some());
}

#[test]
fn minimal_view_payload_saves_without_a_flag_filter_or_rules() {
    let (_root, store, id, _) = setup();
    let payload = serde_json::from_value(json!({
        "projectId": id,
        "state": {"version": VIEW_STATE_VERSION, "search": "powershell", "hiddenColumns": []}
    }))
    .unwrap();

    save_view_state(&store, payload).unwrap();
    let bytes = load_setting_bytes(&store.project_dir(&id), "view_state")
        .unwrap()
        .unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(stored["flagFilter"], "all");
    let state = load(&store, id).unwrap();
    assert_eq!(state.search, "powershell");
    assert_eq!(state.flag_filter, "all");
    assert!(state.condition.is_none());
    assert!(state.hidden_columns.is_empty());
}

#[test]
fn broken_view_state_does_not_block_project_or_annotations() {
    let (_root, store, id, _) = setup();
    let flags = ops::flags::update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index: 0,
            patch: AnnotationPatch {
                flag: Some("safe".to_string()),
                memo: Some(Some("keep me".to_string())),
                bookmarked: Some(true),
                ..Default::default()
            },
        },
    )
    .expect("failed to annotate row");
    assert!(flags.entry.is_some());

    let unreadable = b"{ this is not json";
    save_setting_bytes(&store.project_dir(&id), "view_state", unreadable)
        .expect("inject malformed canonical view state");

    assert!(load(&store, id).is_none());
    assert_eq!(load_status(&store, id), "unreadable");
    assert!(save_view_state(
        &store,
        SaveViewStatePayload {
            project_id: id,
            expected_revision: None,
            state: sample_state()
        },
    )
    .is_err());
    assert_eq!(
        load_setting_bytes(&store.project_dir(&id), "view_state")
            .unwrap()
            .unwrap(),
        unreadable
    );
    let loaded = projects::load_project(&store, ProjectRequest { project_id: id })
        .expect("a broken view state must not block loading the project");

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    assert_eq!(loaded.project.meta.total_records, 6);
    assert_eq!(loaded_rows.len(), 6);
    assert_eq!(loaded_rows[0].flag, "safe");
    assert_eq!(loaded_rows[0].memo.as_deref(), Some("keep me"));
    assert!(loaded_rows[0].bookmarked);
}

#[test]
fn unsupported_saved_view_shapes_are_unreadable_and_preserved() {
    let (_root, store, id, _) = setup();
    let directory = store.project_dir(&id);
    for value in [
        json!({"version": 0, "search": "old"}),
        json!({"search": "unknown"}),
        json!({"version": VIEW_STATE_VERSION, "flagFilter": ""}),
        json!({"version": VIEW_STATE_VERSION, "flagFilter": "future"}),
        json!({"version": VIEW_STATE_VERSION, "searchColumns": ["unknown"]}),
        json!({"version": VIEW_STATE_VERSION, "hiddenColumns": ["c000004"]}),
        json!({"version": VIEW_STATE_VERSION, "condition": {"type":"group", "id":"root", "kind":"and", "collapsed":false, "children":[{"type":"unknown","id":"bad"}]}}),
        json!({"version": VIEW_STATE_VERSION, "groupPanel":{"open":true,"columns":["c000001"],
            "granularities":{},"sortBy":"count","sortDirection":"desc","filter":{"ids":["x"],
            "selection":{"columns":["c000001"],"path":[{"label":"x","value":"x","count":0,"children":[]}]}}}}),
        json!([VIEW_STATE_VERSION]),
        json!({"version": VIEW_STATE_VERSION, "search": "keep", "offset": 42}),
    ] {
        let content = serde_json::to_vec(&value).unwrap();
        save_setting_bytes(&directory, "view_state", &content).unwrap();
        assert!(load(&store, id).is_none());
        assert_eq!(load_status(&store, id), "unreadable");
        assert!(save_view_state(
            &store,
            SaveViewStatePayload {
                project_id: id,
                expected_revision: None,
                state: sample_state()
            },
        )
        .is_err());
        assert_eq!(
            load_setting_bytes(&directory, "view_state")
                .unwrap()
                .unwrap(),
            content
        );
    }
}

#[test]
fn unsupported_save_versions_leave_the_current_view_unchanged() {
    let (_root, store, id, _) = setup();
    let original = sample_state();
    save(&store, id, &original);
    for version in [0, VIEW_STATE_VERSION + 1] {
        let mut unsupported = original.clone();
        unsupported.version = version;
        unsupported.search = "cannot replace current state".into();
        assert!(save_view_state(
            &store,
            SaveViewStatePayload {
                project_id: id,
                expected_revision: None,
                state: unsupported
            },
        )
        .is_err());
        assert_eq!(load(&store, id), Some(original.clone()));
    }
}

#[test]
fn newer_view_state_is_ignored_and_not_overwritten() {
    let (_root, store, id, _) = setup();
    let project_dir = store.project_dir(&id);
    let content = serde_json::to_vec(&json!({
        "version": VIEW_STATE_VERSION + 1,
        "search": "future",
        "newOption": true,
        "logicalRow": 99
    }))
    .expect("failed to serialize");
    save_setting_bytes(&project_dir, "view_state", &content)
        .expect("write future canonical view state");

    assert!(load(&store, id).is_none());
    assert_eq!(load_status(&store, id), "newer");
    // A save from an old frontend must not replace the newer file either.
    let error = save_view_state(
        &store,
        SaveViewStatePayload {
            expected_revision: None,
            project_id: id,
            state: sample_state(),
        },
    )
    .expect_err("an older version must not overwrite a newer view state");
    assert!(
        error.to_string().contains("unsupported version"),
        "unexpected error: {error}"
    );
    let after = load_setting_bytes(&project_dir, "view_state")
        .expect("read canonical view state")
        .expect("future view state should remain");
    assert_eq!(after, content);
}

#[test]
fn atomic_save_replaces_the_sqlite_setting() {
    let (_root, store, id, _) = setup();
    let mut first = sample_state();
    first.search = "first".to_string();
    save(&store, id, &first);

    let project_dir = store.project_dir(&id);
    assert!(project_database_path(&project_dir).exists());
    let bytes = load_setting_bytes(&project_dir, "view_state")
        .unwrap()
        .unwrap();
    assert_eq!(serde_json::from_slice::<ViewState>(&bytes).unwrap(), first);

    let mut second = sample_state();
    second.search = "second".to_string();
    save(&store, id, &second);
    assert_eq!(
        load(&store, id).expect("expected view state").search,
        "second"
    );
}

#[test]
fn failed_save_keeps_existing_canonical_view_state() {
    let (root, store, id, _) = setup();
    let mut original = sample_state();
    original.search = "keep".to_string();
    save(&store, id, &original);
    let project_dir = store.project_dir(&id);
    let before = load_setting_bytes(&project_dir, "view_state")
        .unwrap()
        .unwrap();
    let connection = rusqlite::Connection::open(project_database_path(&project_dir)).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER reject_view BEFORE UPDATE OF value ON settings
         WHEN OLD.key='view_state'
         BEGIN SELECT RAISE(ABORT, 'injected view state failure'); END;",
        )
        .expect("inject view state write failure");
    let mut changed = original.clone();
    changed.search = "cannot-write".to_string();
    save_view_state(
        &store,
        SaveViewStatePayload {
            expected_revision: None,
            project_id: id,
            state: changed,
        },
    )
    .expect_err("save must report the failed transaction");
    assert_eq!(
        load(&store, id).expect("original view state must remain"),
        original
    );
    assert_eq!(
        load_setting_bytes(&project_dir, "view_state")
            .unwrap()
            .unwrap(),
        before
    );
    drop(connection);
    drop(store);
    let reopened = ProjectsStore::new(root.path().to_owned()).unwrap();
    assert_eq!(
        load(&reopened, id).expect("original view after reopen"),
        original
    );
}

#[test]
fn projects_keep_independent_view_state() {
    let (_root, store, id_a, id_b) = setup();
    let mut state_a = sample_state();
    state_a.search = "only-a".to_string();
    state_a.logical_row = 3;
    let mut state_b = sample_state();
    state_b.search = "only-b".to_string();
    state_b.flag_filter = "critical".to_string();
    state_b.logical_row = 1;

    save(&store, id_a, &state_a);
    save(&store, id_b, &state_b);

    assert_eq!(load(&store, id_a).expect("view A").search, "only-a");
    assert_eq!(load(&store, id_b).expect("view B").search, "only-b");
    assert_eq!(load(&store, id_a).expect("view A").logical_row, 3);
    assert_eq!(load(&store, id_b).expect("view B").logical_row, 1);
}

#[test]
fn deleting_a_project_removes_its_view_state() {
    let (_root, store, id, _) = setup();
    save(&store, id, &sample_state());
    let project_dir = store.project_dir(&id);
    let view_path = project_database_path(&project_dir);
    assert!(view_path.exists());
    assert!(load_setting_bytes(&project_dir, "view_state")
        .unwrap()
        .is_some());

    projects::delete_project(&store, ProjectRequest { project_id: id })
        .expect("failed to delete project");

    assert!(!view_path.exists());
    assert!(!project_dir.exists());
    assert!(load_view_state(&store, ViewStateRequest { project_id: id }).is_err());
}

#[test]
fn column_ids_are_stable_for_saved_widths() {
    // Saved widths and search scopes use the same internal column ids as query
    // and sort keys.
    let (_root, store, id, _) = setup();
    let ids = common::column_ids(&store, id);
    let host = common::id(&ids, "host");
    let mut state = sample_state();
    state.search_columns = vec![host.to_ascii_uppercase()];
    state.sort_key = Some(host.to_ascii_uppercase());
    state.column_widths.insert(host.clone(), 222.0);
    save(&store, id, &state);

    let loaded = load(&store, id).expect("view state");
    save_setting_bytes(
        &store.project_dir(&id),
        "view_state",
        &serde_json::to_vec(&state).unwrap(),
    )
    .unwrap();
    assert_eq!(load(&store, id).unwrap(), loaded);
    assert!(loaded.search_columns.contains(&host));
    assert_eq!(loaded.sort_key.as_deref(), Some(host.as_str()));
    assert_eq!(loaded.column_widths.get(&host), Some(&222.0));
}

#[test]
fn frozen_boundary_and_explicit_unfreeze_round_trip_with_an_optional_default() {
    let (root, store, id_a, id_b) = setup();
    let defaults: ViewState =
        serde_json::from_value(json!({"version": VIEW_STATE_VERSION})).unwrap();
    assert_eq!(defaults.frozen_through, None);
    assert!(serde_json::to_value(&defaults)
        .unwrap()
        .get("frozenThrough")
        .is_none());

    let mut state = sample_state();
    state.frozen_through = Some("c000003".to_string());
    state.hidden_columns = vec!["c000002".into(), "c000003".into()];
    save(&store, id_a, &state);
    assert_eq!(load(&store, id_a), Some(state.clone()));
    assert!(
        load(&store, id_b).is_none(),
        "frozen columns are case-specific"
    );
    drop(store);
    let reopened = ProjectsStore::new(root.path().to_owned()).unwrap();
    assert_eq!(
        load(&reopened, id_a).unwrap().frozen_through.as_deref(),
        Some("c000003")
    );
    state.frozen_through = Some(String::new());
    save(&reopened, id_a, &state);
    assert_eq!(
        load(&reopened, id_a).unwrap().frozen_through.as_deref(),
        Some("")
    );
    assert_eq!(
        serde_json::to_value(&state).unwrap()["frozenThrough"],
        json!("")
    );
}
