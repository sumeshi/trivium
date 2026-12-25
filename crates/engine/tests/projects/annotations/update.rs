//! T13: a single annotation update does not read project data.
//!
//! The update path reads only the target row's annotation, updates the
//! whole-project count by the difference for that row, and returns the entry
//! plus a durable revision.

use std::fs;
use std::path::{Path, PathBuf};
use trivium_engine::annotation::AnnotationPatch;

use uuid::Uuid;

use trivium_engine::models::{AnnotationChange, UpdateFlagResponse};
use trivium_engine::ops::flags::{update_annotation, UpdateAnnotationPayload};
use trivium_engine::storage::{load_page_flag_snapshot, project_database_path, project_revision};
use trivium_engine::store::ProjectsStore;

fn load_flag(
    path: &Path,
    index: usize,
) -> anyhow::Result<Option<trivium_engine::models::FlagEntry>> {
    Ok(load_page_flag_snapshot(path, &[index])?.0.remove(&index))
}

fn write_fixture(root: &Path, rows: usize) -> PathBuf {
    let path = root.join("annotations.csv");
    let mut body = String::from("id,value\n");
    for index in 0..rows {
        body.push_str(&format!("{index},value-{index}\n"));
    }
    fs::write(&path, body).expect("failed to write fixture");
    path
}

fn setup(rows: usize) -> (tempfile::TempDir, ProjectsStore, Uuid) {
    let (root, store) = crate::common::workspace();
    let csv = write_fixture(root.path(), rows);
    let id = crate::common::import(&store, &csv);
    (root, store, id)
}

fn update(
    store: &ProjectsStore,
    id: Uuid,
    row_index: usize,
    flag: Option<&str>,
    memo: Option<Option<&str>>,
    tags: Option<Vec<&str>>,
    bookmarked: Option<bool>,
) -> Result<UpdateFlagResponse, trivium_engine::error::AppError> {
    update_annotation(
        store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index,
            patch: AnnotationPatch {
                flag: flag.map(str::to_string),
                memo: memo.map(|value| value.map(str::to_string)),
                tags: tags.map(|values| values.into_iter().map(str::to_string).collect()),
                bookmarked,
                ..Default::default()
            },
        },
    )
}

fn database_path(store: &ProjectsStore, id: Uuid) -> PathBuf {
    store.database_path(&id)
}

#[test]
fn annotation_change_describes_the_committed_transition() {
    let (_root, store, id) = setup(1);
    let added = update(
        &store,
        id,
        0,
        Some("safe"),
        None,
        Some(vec!["review"]),
        Some(true),
    )
    .unwrap();
    assert_eq!(
        added.change,
        Some(AnnotationChange {
            previous_flag: String::new(),
            flag: "safe".into(),
            bookmarked: true,
            bookmark_changed: true,
            tags_changed: true,
        })
    );

    let note = Some(Some("investigation"));
    let annotated = update(&store, id, 0, None, note, None, None).unwrap();
    assert_eq!(
        annotated.change,
        Some(AnnotationChange {
            previous_flag: "safe".into(),
            flag: "safe".into(),
            bookmarked: true,
            bookmark_changed: false,
            tags_changed: false,
        })
    );
    let unchanged = update(&store, id, 0, None, note, None, None).unwrap();
    assert_eq!(unchanged.change, None);
    assert_eq!(unchanged.revision, annotated.revision);

    let cleared = update(
        &store,
        id,
        0,
        Some(""),
        Some(None),
        Some(vec![]),
        Some(false),
    )
    .unwrap();
    assert_eq!(cleared.entry, None);
    assert_eq!(
        cleared.change,
        Some(AnnotationChange {
            previous_flag: "safe".into(),
            flag: String::new(),
            bookmarked: false,
            bookmark_changed: true,
            tags_changed: true,
        })
    );
}

#[test]
fn edits_check_the_committed_tags_against_search_and_exact_rules() {
    let (_root, store, id) = setup(1);
    let apply = |tags: &[&str], search: &str, exact: &[&str]| {
        let request = serde_json::from_value(serde_json::json!({
            "projectId":id, "row_index":0, "tags":tags,
            "tagFilter":{"search":search, "condition": { "kind": "and",
                "children":exact.iter().map(|tag| serde_json::json!({"tag":tag})).collect::<Vec<_>>() }}
        }))
        .unwrap();
        let update =
            trivium_engine::ops::flags::update_annotation_checked(&store, request).unwrap();
        assert!(update.change.unwrap().tags_changed);
        update.tag_match_changed.unwrap()
    };
    assert!(apply(&["review"], "@tag:*", &[]));
    assert!(!apply(&["review", "extra"], "@tag:*", &[]));
    assert!(!apply(&["Review"], "-@tag:review", &[]));
    assert!(apply(&["review"], "@tag:review", &["Review"]));
    assert!(apply(&["hello world"], "@tag:other|hello%20world", &[]));
    assert!(!apply(
        &["hello world", "x"],
        r#"@tag:"hello world""#,
        &["y"]
    ));
    assert!(apply(&[], "@tag:*", &[]));
    assert!(apply(&["red"], "@tag:red|@tag:blue", &[]));
    assert!(!apply(&["blue"], "@tag:red|@tag:blue", &[]));
    assert!(apply(&["red", "blue"], "@tag:red @tag:blue", &[]));
    assert!(!apply(&["blue"], "@tag:other", &["red"]));
    assert!(apply(&["red"], "a @tag:red|b @tag:blue", &[]));
}

#[test]
fn oversized_tag_filter_search_is_rejected_before_the_annotation_changes() {
    let (_root, store, id) = setup(1);
    let request = serde_json::from_value(serde_json::json!({
        "projectId": id,
        "row_index": 0,
        "tags": ["review"],
        "tagFilter": {"search": "x".repeat(64 * 1024 + 1)}
    }))
    .unwrap();
    let error = trivium_engine::ops::flags::update_annotation_checked(&store, request)
        .expect_err("oversized tag-filter search must be rejected");
    assert!(error.to_string().contains("64 KiB"), "{error}");
    assert_eq!(load_flag(&database_path(&store, id), 0).unwrap(), None);
}

#[test]
fn mixed_tag_search_uses_only_a_current_match() {
    let (_root, store, id) = setup(1);
    let edit = |tags: &[&str], generation: Option<uuid::Uuid>| {
        let request = serde_json::from_value(serde_json::json!({
            "projectId":id, "row_index":0, "tags":tags,
            "tagFilter":{"search":"actor:a @tag:red|actor:b @tag:blue", "matchedGeneration":generation}
        }))
        .unwrap();
        trivium_engine::ops::flags::update_annotation_checked(&store, request).unwrap()
    };
    let red = edit(&["red"], None);
    let both = edit(&["red", "blue"], Some(red.generation));
    assert_eq!(both.tag_match_changed, Some(false));
    assert_eq!(
        edit(&["red"], Some(both.generation)).tag_match_changed,
        Some(true)
    );
    assert_eq!(
        edit(&["red", "blue"], Some(red.generation)).tag_match_changed,
        Some(true)
    );
}

#[test]
fn updating_one_row_does_not_touch_other_annotations() {
    let (_root, store, id) = setup(20);
    let path = database_path(&store, id);

    update(&store, id, 0, Some("suspicious"), None, None, None).expect("row 0 update failed");
    update(&store, id, 1, Some("critical"), None, None, None).expect("row 1 update failed");
    let before = load_flag(&path, 1)
        .expect("failed to read row 1")
        .expect("row 1 entry missing");

    update(&store, id, 0, None, Some(Some("changed")), None, None)
        .expect("row 0 memo update failed");

    let after = load_flag(&path, 1)
        .expect("failed to read row 1")
        .expect("row 1 entry missing");
    assert_eq!(before, after, "the other row's entry must be unchanged");

    let updated = load_flag(&path, 0)
        .expect("failed to read row 0")
        .expect("row 0 entry missing");
    assert_eq!(updated.flag, "suspicious");
    assert_eq!(updated.memo.as_deref(), Some("changed"));
}

#[test]
fn flagged_count_changes_by_difference_and_revision_increases() {
    let (_root, store, id) = setup(10);

    let first = update(&store, id, 0, Some("safe"), None, None, None).expect("update failed");
    let second =
        update(&store, id, 1, Some("suspicious"), None, None, None).expect("update failed");
    let third = update(&store, id, 2, Some("critical"), None, None, None).expect("update failed");
    assert_eq!(first.flagged_records, 1);
    assert_eq!(second.flagged_records, 2);
    assert_eq!(third.flagged_records, 3);

    let added = update(&store, id, 3, Some("safe"), None, None, None).expect("update failed");
    assert_eq!(added.flagged_records, 4);
    assert!(added.revision > third.revision);

    let cleared = update(&store, id, 3, Some(""), None, None, None).expect("update failed");
    assert!(
        cleared.entry.is_none(),
        "the cleared row had no other annotation"
    );
    assert_eq!(cleared.flagged_records, 3);
    assert!(cleared.revision > added.revision);

    let memo_only =
        update(&store, id, 4, None, Some(Some("memo")), None, None).expect("update failed");
    assert_eq!(memo_only.flagged_records, 3);
    assert!(memo_only.revision > cleared.revision);

    let meta = store
        .try_find(&id)
        .unwrap()
        .expect("project metadata missing");
    assert_eq!(meta.flagged_records, 3);
}

#[test]
fn update_before_project_load_preserves_saved_sqlite_annotations() {
    let (root, store, id) = setup(10);

    update(
        &store,
        id,
        0,
        Some("safe"),
        Some(Some("saved memo")),
        Some(vec!["saved"]),
        Some(true),
    )
    .expect("initial update failed");
    drop(store);

    let reopened = ProjectsStore::new(root.path().to_owned()).expect("failed to reopen store");
    assert_eq!(
        reopened
            .try_find(&id)
            .unwrap()
            .expect("project")
            .flagged_records,
        1,
        "saved metadata is available before any project data is loaded"
    );
    update(&reopened, id, 1, Some("critical"), None, None, None)
        .expect("update before load_project failed");

    let path = database_path(&reopened, id);
    let row0 = load_flag(&path, 0)
        .expect("read row 0")
        .expect("saved row 0 disappeared");
    assert_eq!(row0.flag, "safe");
    assert_eq!(row0.memo.as_deref(), Some("saved memo"));
    assert_eq!(row0.tags, vec!["saved".to_string()]);
    assert!(row0.bookmarked);
    assert_eq!(
        load_flag(&path, 1)
            .expect("read row 1")
            .expect("row 1 missing")
            .flag,
        "critical"
    );
}

#[test]
fn count_write_failure_rolls_back_annotation_count_and_revision() {
    let (_root, store, id) = setup(5);
    let revision = project_revision(&store.project_dir(&id)).unwrap();
    let connection = rusqlite::Connection::open(project_database_path(&store.project_dir(&id)))
        .expect("open canonical database");
    connection
        .execute_batch(
            "CREATE TRIGGER reject_count BEFORE UPDATE OF flagged_count ON project_state
         BEGIN SELECT RAISE(ABORT, 'injected annotation count write failure'); END;",
        )
        .expect("inject count failure");

    let result = update(&store, id, 0, Some("safe"), None, None, None);
    result.expect_err("an annotation must not claim success if its count transaction fails");
    assert_eq!(
        load_flag(&database_path(&store, id), 0).expect("read row 0"),
        None
    );
    assert_eq!(
        store
            .try_find(&id)
            .unwrap()
            .expect("project")
            .flagged_records,
        0
    );
    assert_eq!(project_revision(&store.project_dir(&id)).unwrap(), revision);

    connection
        .execute_batch("DROP TRIGGER reject_count")
        .expect("remove failure injection");
    drop(connection);
    let saved = update(&store, id, 0, Some("safe"), None, None, None)
        .expect("retry must save annotation and count together");
    assert_eq!(saved.flagged_records, 1);
    assert!(saved.revision > revision);
    assert_eq!(
        load_flag(&database_path(&store, id), 0)
            .unwrap()
            .unwrap()
            .flag,
        "safe"
    );
    assert_eq!(
        store
            .try_find(&id)
            .unwrap()
            .expect("project")
            .flagged_records,
        1
    );
}

#[test]
fn row_index_outside_the_project_is_rejected() {
    let (_root, store, id) = setup(10);

    let error = update(&store, id, 10, Some("safe"), None, None, None)
        .expect_err("row 10 must be out of range");
    assert!(
        error.to_string().contains("Row index out of range."),
        "unexpected error: {error}"
    );
    assert_eq!(
        load_flag(&database_path(&store, id), 10).expect("failed to read row 10"),
        None
    );
}

#[test]
fn annotations_and_flagged_count_survive_reopening_the_store() {
    let (root, store, id) = setup(20);

    update(
        &store,
        id,
        0,
        Some("suspicious"),
        Some(Some("note")),
        Some(vec!["pc"]),
        Some(true),
    )
    .expect("row 0 update failed");
    update(&store, id, 1, Some("safe"), None, None, None).expect("row 1 update failed");

    let path = database_path(&store, id);
    let expected = load_flag(&path, 0)
        .expect("failed to read row 0")
        .expect("row 0 entry missing");
    drop(store);

    let reopened = ProjectsStore::new(root.path().to_owned()).expect("failed to reopen store");
    let meta = reopened
        .try_find(&id)
        .unwrap()
        .expect("project metadata missing after reopen");
    assert_eq!(meta.flagged_records, 2);
    assert_eq!(
        load_flag(&database_path(&reopened, id), 0).expect("failed to read row 0"),
        Some(expected)
    );
    assert_eq!(
        load_flag(&database_path(&reopened, id), 1)
            .expect("failed to read row 1")
            .expect("row 1 entry missing")
            .flag,
        "safe"
    );
}
