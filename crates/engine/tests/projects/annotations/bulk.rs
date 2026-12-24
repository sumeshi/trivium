//! Bulk annotation over selected, filtered, and all rows, with one-level undo.

use std::fs;
use std::path::PathBuf;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::error::{AppError, BulkUndoRejection};
use trivium_engine::jobs::JobContext;
use trivium_engine::models::IocEntry;
use trivium_engine::ops;
use trivium_engine::ops::bulk::{
    bulk_preview, bulk_preview_with_job, bulk_undo, bulk_update, bulk_update_with_job,
    BulkAnnotatePayload, BulkApplyPayload, BulkUndoPayload,
};
use trivium_engine::ops::flags::{update_annotation, UpdateAnnotationPayload};
use trivium_engine::ops::iocs::SaveIocsPayload;
use trivium_engine::ops::rows::{
    query_project_rows, QueryRowsPayload, QueryRowsResponse, QuerySpec,
};
use trivium_engine::storage::load_flags;
use trivium_engine::store::ProjectsStore;

use crate::common;

// 12 rows: the first 6 are alice, the last 6 are bob.
// EventID is spread evenly: 4624 / 4625 / 4688 four rows each.
fn write_fixture(root: &std::path::Path) -> PathBuf {
    let path = root.join("bulk.csv");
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

fn setup(
    with_ioc: bool,
) -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let (root, store) = common::workspace();
    let csv = write_fixture(root.path());
    let id = common::import(&store, &csv);
    let ids = common::column_ids(&store, id);

    if with_ioc {
        ops::iocs::save_iocs(
            &store,
            SaveIocsPayload {
                project_id: id,
                expected: vec![].into(),
                entries: vec![IocEntry {
                    flag: "critical".to_string(),
                    tag: "logon-fail".to_string(),
                    query: common::search(&ids, "EventID", "4625"),
                    pending_apply: false,
                    cell: None,
                }],
            },
        )
        .expect("failed to save iocs");
    }

    (root, store, id, ids)
}

fn payload(
    id: Uuid,
    target: &str,
    search: Option<&str>,
    row_indices: Option<Vec<usize>>,
    flag: &str,
    memo: Option<&str>,
) -> BulkAnnotatePayload {
    BulkAnnotatePayload {
        project_id: id,
        target: target.to_string(),
        row_indices,
        spec: QuerySpec {
            filters: QueryFilters {
                search: search.map(|value| value.to_string()),
                ..Default::default()
            },
            ..Default::default()
        },
        patch: AnnotationPatch {
            flag: Some(flag.to_string()),
            memo: memo.map(|value| Some(value.to_string())),
            tags: None,
            bookmarked: None,
            ..Default::default()
        },
    }
}

fn previewed(store: &ProjectsStore, payload: BulkAnnotatePayload) -> BulkApplyPayload {
    let preview = bulk_preview(store, payload.clone()).expect("preview failed");
    payload.with_preview(preview.preview_token)
}

fn query(store: &ProjectsStore, id: Uuid, search: Option<&str>) -> QueryRowsResponse {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec: QuerySpec {
                filters: QueryFilters {
                    search: search.map(|value| value.to_string()),
                    ..Default::default()
                },
                sort_key: None,
                sort_direction: None,
            },
            offset: None,
            limit: None,
        },
    )
    .expect("query failed")
}

/// Per-row (flag, memo), indexed by row_index.
fn query_flags(store: &ProjectsStore, id: Uuid) -> Vec<(String, Option<String>)> {
    let response = query(store, id, None);
    let mut by_index: Vec<(String, Option<String>)> =
        vec![(String::new(), None); response.total_rows];
    for row in &response.rows {
        by_index[row.row_index] = (row.flag.clone(), row.memo.clone());
    }
    by_index
}

fn flagged(store: &ProjectsStore, id: Uuid) -> usize {
    store
        .try_find(&id)
        .unwrap()
        .expect("meta missing")
        .flagged_records
}

fn undo(store: &ProjectsStore, id: Uuid) -> usize {
    bulk_undo(store, BulkUndoPayload { project_id: id })
        .expect("undo failed")
        .updated
}

fn update_single(
    store: &ProjectsStore,
    id: Uuid,
    row_index: usize,
    flag: Option<&str>,
    memo: Option<Option<&str>>,
    tags: Option<Vec<&str>>,
    bookmarked: Option<bool>,
) {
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
    .expect("single update failed");
}

type Annotations = (String, Option<String>, Vec<String>, bool);

/// Per-row (flag, memo, tags, bookmark), indexed by row_index.
fn annotations(store: &ProjectsStore, id: Uuid) -> Vec<Annotations> {
    let response = query(store, id, None);
    let mut by_index: Vec<Annotations> =
        vec![(String::new(), None, Vec::new(), false); response.total_rows];
    for row in &response.rows {
        by_index[row.row_index] = (
            row.flag.clone(),
            row.memo.clone(),
            row.tags.clone(),
            row.bookmarked,
        );
    }
    by_index
}

/// Counts flagged rows directly from the annotation database.
fn flagged_from_db(store: &ProjectsStore, id: Uuid) -> usize {
    load_flags(&store.database_path(&id))
        .expect("failed to load flags")
        .values()
        .filter(|entry| !entry.flag.trim().is_empty())
        .count()
}

#[test]
fn bulk_all_applies_and_undo_restores() {
    let (_root, store, id, _ids) = setup(false);

    let preview = bulk_preview(
        &store,
        payload(id, "all", None, None, "suspicious", Some("bulk")),
    )
    .expect("preview failed");
    assert_eq!(preview.count, 12);

    let applied = bulk_update(
        &store,
        previewed(
            &store,
            payload(id, "all", None, None, "suspicious", Some("bulk")),
        ),
    )
    .expect("bulk update failed");
    assert_eq!(applied.updated, 12);
    assert_eq!(
        applied.revision,
        query(&store, id, None).annotation_revision
    );

    let rows = query_flags(&store, id);
    assert_eq!(rows.len(), 12);
    for (index, (flag, memo)) in rows.iter().enumerate() {
        assert_eq!(flag, "suspicious", "row {index}");
        assert_eq!(memo.as_deref(), Some("bulk"), "row {index}");
    }
    assert_eq!(flagged(&store, id), 12);

    let undone = bulk_undo(&store, BulkUndoPayload { project_id: id }).expect("undo failed");
    assert_eq!(undone.updated, 12);
    assert_eq!(undone.revision, applied.revision + 1);
    assert_eq!(undone.revision, query(&store, id, None).annotation_revision);
    for (index, (flag, memo)) in query_flags(&store, id).iter().enumerate() {
        assert_eq!(flag, "", "row {index}");
        assert_eq!(memo, &None, "row {index}");
    }
    assert_eq!(flagged(&store, id), 0);

    let second =
        bulk_undo(&store, BulkUndoPayload { project_id: id }).expect_err("second undo must fail");
    assert!(
        second.to_string().contains("No bulk operation to undo."),
        "unexpected error: {second}"
    );
}

#[test]
fn bulk_filter_matches_the_query_path() {
    let (_root, store, id, ids) = setup(false);

    let preview = bulk_preview(
        &store,
        payload(
            id,
            "filtered",
            Some(&common::search(&ids, "user", "alice")),
            None,
            "suspicious",
            None,
        ),
    )
    .expect("preview failed");
    assert_eq!(preview.count, 6);
    assert_eq!(
        preview.count,
        query(&store, id, Some(&common::search(&ids, "user", "alice"))).total_filtered_rows,
        "preview must agree with the query path"
    );

    let applied = bulk_update(
        &store,
        previewed(
            &store,
            payload(
                id,
                "filtered",
                Some(&common::search(&ids, "user", "alice")),
                None,
                "suspicious",
                None,
            ),
        ),
    )
    .expect("bulk update failed");
    assert_eq!(applied.updated, 6);

    let rows = query_flags(&store, id);
    for (index, (flag, _)) in rows.iter().enumerate() {
        let expected = if index < 6 { "suspicious" } else { "" };
        assert_eq!(flag, expected, "row {index}");
    }
    assert_eq!(flagged(&store, id), 6);

    assert_eq!(undo(&store, id), 6);
    for (index, (flag, _)) in query_flags(&store, id).iter().enumerate() {
        assert_eq!(flag, "", "row {index}");
    }
    assert_eq!(flagged(&store, id), 0);
}

#[test]
fn unrestricted_results_keep_the_reviewed_scope_and_annotation_version() {
    let (_root, store, id, _) = setup(false);
    let mut request = previewed(&store, payload(id, "filtered", None, None, "safe", None));
    let original = request.clone();
    request.edit.target = "all".into();
    assert!(bulk_update(&store, request).is_err());
    assert_eq!(bulk_update(&store, original.clone()).unwrap().updated, 12);
    assert!(bulk_update(&store, original).is_err());
    assert_eq!(undo(&store, id), 12);
    let mut invalid = payload(id, "filtered", None, None, "safe", None);
    invalid.spec.sort_direction = Some("invalid".into());
    assert!(bulk_preview(&store, invalid).is_err());
}

#[test]
fn bulk_rejects_conflicting_row_ids_even_with_a_valid_preview_token() {
    let (_root, store, id, _ids) = setup(false);
    for scope in ["filtered", "all"] {
        let mut request = previewed(&store, payload(id, scope, None, None, "safe", None));
        for ids in [vec![1], vec![999], vec![]] {
            request.edit.row_indices = Some(ids);
            assert!(bulk_preview(&store, request.edit.clone())
                .unwrap_err()
                .to_string()
                .contains("rowIndices"));
            assert!(bulk_update(&store, request.clone())
                .unwrap_err()
                .to_string()
                .contains("rowIndices"));
        }
    }
    assert_eq!(flagged(&store, id), 0);
}

#[test]
fn bulk_selection_dedupes_and_rejects_out_of_range() {
    let (_root, store, id, _ids) = setup(false);

    let preview = bulk_preview(
        &store,
        payload(id, "selection", None, Some(vec![1, 1, 4]), "safe", None),
    )
    .expect("preview failed");
    assert_eq!(preview.count, 2);

    let applied = bulk_update(
        &store,
        previewed(
            &store,
            payload(id, "selection", None, Some(vec![1, 1, 4]), "safe", None),
        ),
    )
    .expect("bulk update failed");
    assert_eq!(applied.updated, 2);

    let rows = query_flags(&store, id);
    assert_eq!(rows[1].0, "safe");
    assert_eq!(rows[4].0, "safe");
    for index in [0usize, 2, 3, 5] {
        assert_eq!(rows[index].0, "", "row {index}");
    }

    assert_eq!(undo(&store, id), 2);

    let error = bulk_update(
        &store,
        payload(id, "selection", None, Some(vec![1, 99]), "safe", None)
            .with_preview("invalid".into()),
    )
    .expect_err("out-of-range selection must fail");
    assert!(
        error.to_string().contains("Row index out of range: 99."),
        "unexpected error: {error}"
    );

    let mut filtered = payload(id, "selection", None, Some(vec![99]), "safe", None);
    filtered.spec.filters.search = Some("WS".into());
    assert!(matches!(
        bulk_preview(&store, filtered),
        Err(AppError::StaleResult(_))
    ));

    let before = flagged(&store, id);
    let preview_all =
        bulk_preview(&store, payload(id, "all", None, None, "safe", None)).expect("preview failed");
    assert_eq!(preview_all.count, 12);
    assert_eq!(flagged(&store, id), before, "preview must not change state");
}

#[test]
fn bulk_selection_respects_supplied_filters_even_without_a_result_token() {
    let (_root, store, id, _ids) = setup(false);
    let job = JobContext::none();
    update_single(&store, id, 0, Some("critical"), None, None, None);
    let mut selected = payload(id, "selection", None, Some(vec![0]), "safe", None);
    selected.spec.filters.flag_filter = Some("critical".into());
    let preview = bulk_preview_with_job(&store, selected.clone(), &job).unwrap();
    assert_eq!(preview.count, 1);

    update_single(&store, id, 0, Some(""), None, None, None);
    for error in [
        bulk_preview_with_job(&store, selected.clone(), &job).unwrap_err(),
        bulk_update_with_job(
            &store,
            selected.clone().with_preview(preview.preview_token),
            &job,
        )
        .unwrap_err(),
    ] {
        assert!(error
            .to_string()
            .contains("no longer in the current result"));
    }
    assert_eq!(query_flags(&store, id)[0].0, "");

    selected.spec.filters = QueryFilters {
        search: Some("bob".into()),
        ..Default::default()
    };
    assert!(bulk_preview(&store, selected.clone())
        .unwrap_err()
        .to_string()
        .contains("no longer in the current result"));
    selected.spec.filters = QueryFilters::default();
    assert_eq!(
        bulk_update(&store, previewed(&store, selected))
            .unwrap()
            .updated,
        1
    );
    assert_eq!(query_flags(&store, id)[0].0, "safe");
}

#[test]
fn bulk_update_preserves_unapplied_ioc_definitions_and_undo_restores_user_flags() {
    let (_root, store, id, _ids) = setup(true);

    // A saved IOC definition does not flag or tag any row by itself.
    let initial = query_flags(&store, id);
    for (index, (flag, memo)) in initial.iter().enumerate() {
        assert_eq!(flag, "", "row {index}");
        assert_eq!(memo, &None, "row {index}");
    }

    let applied = bulk_update(
        &store,
        previewed(&store, payload(id, "all", None, None, "safe", None)),
    )
    .expect("bulk update failed");
    assert_eq!(applied.updated, 12);

    let rows = query_flags(&store, id);
    for (index, (flag, memo)) in rows.iter().enumerate() {
        assert_eq!(flag, "safe", "user flag must apply on row {index}");
        assert_eq!(memo, &None, "row {index} must not gain an IOC tag");
    }
    assert_eq!(undo(&store, id), 12);
    let restored = query_flags(&store, id);
    for (index, (flag, _)) in restored.iter().enumerate() {
        assert_eq!(flag, "", "row {index}");
    }
    assert_eq!(flagged(&store, id), 0);
}

#[test]
fn bulk_clear_leaves_rows_unflagged_with_saved_ioc_definitions() {
    let (_root, store, id, _ids) = setup(true);

    bulk_update(
        &store,
        previewed(&store, payload(id, "all", None, None, "suspicious", None)),
    )
    .expect("bulk update failed");
    assert_eq!(flagged(&store, id), 12);

    let cleared = bulk_update(
        &store,
        previewed(&store, payload(id, "all", None, None, "", None)),
    )
    .expect("bulk clear failed");
    assert_eq!(cleared.updated, 12);
    assert_eq!(flagged(&store, id), 0);

    let rows = query_flags(&store, id);
    for (index, (flag, _)) in rows.iter().enumerate() {
        assert_eq!(flag, "", "row {index}");
    }
}

#[test]
fn bulk_flag_only_keeps_existing_memo_tags_and_bookmark() {
    let (_root, store, id, _ids) = setup(false);

    update_single(
        &store,
        id,
        0,
        Some("suspicious"),
        Some(Some("note")),
        Some(vec!["pc", "gpu"]),
        Some(true),
    );
    update_single(
        &store,
        id,
        1,
        Some("critical"),
        Some(Some("second")),
        Some(vec!["server"]),
        Some(false),
    );
    let before = annotations(&store, id);

    let applied = bulk_update(
        &store,
        previewed(
            &store,
            payload(id, "selection", None, Some(vec![0, 1]), "safe", None),
        ),
    )
    .expect("bulk flag update failed");
    assert_eq!(applied.updated, 2);

    let after = annotations(&store, id);
    assert_eq!(after[0].0, "safe");
    assert_eq!(after[1].0, "safe");
    assert_eq!(after[0].1, before[0].1, "row 0 memo changed");
    assert_eq!(after[0].2, before[0].2, "row 0 tags changed");
    assert_eq!(after[0].3, before[0].3, "row 0 bookmark changed");
    assert_eq!(after[1].1, before[1].1, "row 1 memo changed");
    assert_eq!(after[1].2, before[1].2, "row 1 tags changed");
    assert_eq!(after[1].3, before[1].3, "row 1 bookmark changed");
    assert_eq!(after[2], before[2], "an unselected row changed");
}

#[test]
fn bulk_clear_undo_restores_memo_tags_and_bookmark() {
    let (_root, store, id, _ids) = setup(false);

    update_single(
        &store,
        id,
        0,
        Some("suspicious"),
        Some(Some("note")),
        Some(vec!["pc", "gpu"]),
        Some(true),
    );
    update_single(
        &store,
        id,
        1,
        Some("critical"),
        Some(Some("second")),
        Some(vec!["server"]),
        Some(false),
    );

    bulk_update(
        &store,
        previewed(&store, payload(id, "all", None, None, "", None)),
    )
    .expect("bulk clear failed");
    // Clearing the flag keeps the other fields of each entry.
    let cleared = annotations(&store, id);
    assert_eq!(cleared[0].0, "");
    assert_eq!(cleared[0].1.as_deref(), Some("note"));
    assert_eq!(cleared[0].2, vec!["pc".to_string(), "gpu".to_string()]);
    assert!(cleared[0].3);
    assert_eq!(flagged(&store, id), 0);
    assert_eq!(flagged_from_db(&store, id), 0);

    assert_eq!(
        undo(&store, id),
        2,
        "only the two previously flagged rows changed"
    );

    let restored = annotations(&store, id);
    assert_eq!(restored[0].0, "suspicious");
    assert_eq!(restored[0].1.as_deref(), Some("note"));
    assert_eq!(restored[0].2, vec!["pc".to_string(), "gpu".to_string()]);
    assert!(restored[0].3);
    assert_eq!(restored[1].0, "critical");
    assert_eq!(restored[1].1.as_deref(), Some("second"));
    assert_eq!(restored[1].2, vec!["server".to_string()]);
    assert!(!restored[1].3);
    for row in &restored[2..] {
        assert_eq!(row.0, "");
        assert_eq!(row.1, None);
        assert!(row.2.is_empty());
        assert!(!row.3);
    }
    assert_eq!(flagged(&store, id), 2);
    assert_eq!(flagged_from_db(&store, id), 2);
}

#[test]
fn undo_is_independent_per_project() {
    let (_root_a, store_a, id_a, _ids_a) = setup(false);
    let (_root_b, store_b, id_b, _ids_b) = setup(false);

    bulk_update(
        &store_a,
        previewed(&store_a, payload(id_a, "all", None, None, "safe", None)),
    )
    .expect("bulk update A failed");
    bulk_update(
        &store_b,
        previewed(
            &store_b,
            payload(id_b, "all", None, None, "suspicious", None),
        ),
    )
    .expect("bulk update B failed");

    // Undoing A must not remove or consume B's undo entry.
    assert_eq!(undo(&store_a, id_a), 12);
    for (index, (flag, _)) in query_flags(&store_a, id_a).iter().enumerate() {
        assert_eq!(flag, "", "A row {index}");
    }
    for (index, (flag, _)) in query_flags(&store_b, id_b).iter().enumerate() {
        assert_eq!(flag, "suspicious", "B row {index}");
    }

    assert_eq!(undo(&store_b, id_b), 12);
    for (index, (flag, _)) in query_flags(&store_b, id_b).iter().enumerate() {
        assert_eq!(flag, "", "B row {index}");
    }
}

#[test]
fn undo_refuses_to_overwrite_a_later_update() {
    let (_root, store, id, _ids) = setup(false);

    assert!(matches!(
        bulk_undo(&store, BulkUndoPayload { project_id: id }),
        Err(AppError::BulkUndoRejected(BulkUndoRejection::NoOperation))
    ));
    bulk_update(
        &store,
        previewed(&store, payload(id, "all", None, None, "safe", None)),
    )
    .expect("bulk update failed");

    update_single(
        &store,
        id,
        3,
        Some("critical"),
        Some(Some("after bulk")),
        Some(vec!["manual"]),
        Some(true),
    );
    let before = annotations(&store, id);

    let error = bulk_undo(&store, BulkUndoPayload { project_id: id })
        .expect_err("undo must not overwrite a later update");
    assert!(matches!(
        error,
        AppError::BulkUndoRejected(BulkUndoRejection::AnnotationChanged)
    ));
    assert!(
        error
            .to_string()
            .contains("Annotation changed since the bulk operation; undo would overwrite it."),
        "unexpected error: {error}"
    );
    assert_eq!(
        annotations(&store, id),
        before,
        "failed undo must not write"
    );
    assert_eq!(flagged_from_db(&store, id), 12);

    // The conflict leaves the undo entry in place, so a retry reports the same
    // conflict instead of silently applying the old snapshot.
    let retry = bulk_undo(&store, BulkUndoPayload { project_id: id })
        .expect_err("undo entry must remain after a conflict");
    assert!(
        retry
            .to_string()
            .contains("Annotation changed since the bulk operation; undo would overwrite it."),
        "unexpected error: {retry}"
    );
    assert_eq!(annotations(&store, id), before, "retry must not write");
}

#[test]
fn bulk_and_undo_update_flagged_counts_by_difference() {
    let (_root, store, id, ids) = setup(false);

    update_single(&store, id, 0, Some("safe"), None, None, None);
    update_single(&store, id, 1, None, None, None, Some(true));
    update_single(&store, id, 2, Some("suspicious"), None, None, None);
    assert_eq!(flagged(&store, id), 2);
    assert_eq!(flagged_from_db(&store, id), 2);

    let applied = bulk_update(
        &store,
        previewed(
            &store,
            payload(
                id,
                "filtered",
                Some(&common::search(&ids, "user", "alice")),
                None,
                "safe",
                None,
            ),
        ),
    )
    .expect("bulk update failed");
    assert_eq!(applied.updated, 5, "row 0 was already Safe");

    // Rows 0-5 are now flagged; the bookmark-only row 1 gained a flag, and
    // rows 6-11 were outside the target.
    assert_eq!(flagged(&store, id), 6);
    assert_eq!(flagged(&store, id), flagged_from_db(&store, id));

    assert_eq!(undo(&store, id), 5);
    assert_eq!(flagged(&store, id), 2);
    assert_eq!(flagged(&store, id), flagged_from_db(&store, id));
}

#[test]
fn failed_preview_token_leaves_annotations_unchanged() {
    let (_root, store, id, _ids) = setup(false);

    let base = payload(id, "selection", None, Some(vec![0, 1]), "safe", None);
    let preview = bulk_preview(&store, base.clone()).expect("preview failed");
    let stale = base.with_preview(preview.preview_token);

    // A note-only edit invalidates the preview even though the flagged count is unchanged.
    update_single(
        &store,
        id,
        1,
        None,
        Some(Some("keep this note")),
        None,
        None,
    );
    let before = annotations(&store, id);

    let error = bulk_update(&store, stale).expect_err("stale token must fail");
    assert!(
        error.to_string().contains("Target changed; preview again."),
        "unexpected error: {error}"
    );
    assert_eq!(
        annotations(&store, id),
        before,
        "failed batch must not write"
    );
}

#[test]
fn saved_ioc_rule_uses_preview_apply_and_durable_undo_without_overwriting_other_fields() {
    let (root, store, id, _) = setup(false);
    update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index: 2,
            patch: AnnotationPatch {
                flag: Some("safe".into()),
                memo: Some(Some("human note".into())),
                tags: Some(vec!["manual".into()]),
                bookmarked: Some(true),
                ..Default::default()
            },
        },
    )
    .unwrap();
    let database_path = store.database_path(&id);
    let before = serde_json::to_value(load_flags(&database_path).unwrap()).unwrap();
    let rule = IocEntry {
        flag: "critical".into(),
        tag: "logon-fail".into(),
        query: "EventID:4625".into(),
        pending_apply: false,
        cell: None,
    };
    ops::iocs::save_iocs(
        &store,
        SaveIocsPayload {
            project_id: id,
            expected: vec![].into(),
            entries: vec![rule],
        },
    )
    .unwrap();
    let rule = trivium_engine::ioc::load_ioc_entries(&store.project_dir(&id))
        .unwrap()
        .remove(0);
    assert_eq!(
        serde_json::to_value(load_flags(&database_path).unwrap()).unwrap(),
        before,
        "saving rules must not annotate rows"
    );
    let mut args = payload(id, "filtered", Some(&rule.query), None, &rule.flag, None);
    args.patch.add_tags = vec![rule.tag];
    let preview = bulk_preview(&store, args.clone()).unwrap();
    assert_eq!(preview.count, 4);
    assert_eq!(
        serde_json::to_value(load_flags(&database_path).unwrap()).unwrap(),
        before,
        "preview must leave every annotation unchanged"
    );
    let args = args.with_preview(preview.preview_token);
    let mut changed_query = args.clone();
    changed_query.edit.spec.filters.search = Some("EventID:4624".into());
    assert!(bulk_update(&store, changed_query)
        .unwrap_err()
        .to_string()
        .contains("preview again"));
    assert_eq!(
        serde_json::to_value(load_flags(&database_path).unwrap()).unwrap(),
        before
    );
    assert_eq!(bulk_update(&store, args).unwrap().updated, 4);
    let result = query(&store, id, None);
    let row = result.rows.iter().find(|row| row.row_index == 2).unwrap();
    assert_eq!(row.flag, "critical");
    assert_eq!(row.memo.as_deref(), Some("human note"));
    assert_eq!(row.tags, ["manual", "logon-fail"]);
    assert!(row.bookmarked);
    assert_eq!(
        result
            .rows
            .iter()
            .filter(|row| row.flag == "critical")
            .count(),
        4
    );
    assert_eq!(store.try_find(&id).unwrap().unwrap().flagged_records, 4);
    assert_eq!(undo(&store, id), 4);
    assert_eq!(
        serde_json::to_value(load_flags(&database_path).unwrap()).unwrap(),
        before
    );
    root.close().unwrap();
}

#[test]
fn exporting_unsaved_ioc_rules_preserves_saved_rules_and_protects_source_evidence() {
    use trivium_engine::ops::iocs::{export_iocs, ExportIocsPayload};
    let (root, store, id, _) = setup(false);
    let rule = IocEntry {
        flag: "suspicious".into(),
        tag: "comma,tag".into(),
        query: "host:\"one,two\" | beacon".into(),
        pending_apply: false,
        cell: None,
    };
    let source = root.path().join("bulk.csv");
    let original = fs::read(&source).unwrap();
    for path in [
        source.clone(),
        store.project_dir(&id).join("data.parquet"),
        store.database_path(&id),
    ] {
        let before = fs::read(&path).ok();
        for allow_overwrite in [false, true] {
            let error = export_iocs(
                &store,
                ExportIocsPayload {
                    allow_overwrite,
                    project_id: id,
                    destination: path.to_string_lossy().into(),
                    entries: Some(vec![rule.clone()]),
                },
            )
            .unwrap_err();
            if path == source {
                assert!(
                    error.to_string().contains("original evidence file"),
                    "{error}"
                );
            } else {
                assert!(
                    error.to_string().contains("managed case storage"),
                    "{error}"
                );
            }
            assert_eq!(
                fs::read(&path).ok(),
                before,
                "refused output must preserve {path:?}"
            );
        }
    }
    assert_eq!(fs::read(source).unwrap(), original);
    let destination = root.path().join("trivium-iocs-test.csv");
    export_iocs(
        &store,
        ExportIocsPayload {
            allow_overwrite: false,
            project_id: id,
            destination: destination.to_string_lossy().into(),
            entries: Some(vec![rule]),
        },
    )
    .unwrap();
    let loaded = trivium_engine::ioc::read_ioc_csv(&destination).unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].tag, "comma,tag");
    assert_eq!(loaded[0].query, "host:\"one,two\" | beacon");
    assert!(
        trivium_engine::ioc::load_ioc_entries(&store.project_dir(&id))
            .unwrap()
            .is_empty(),
        "exporting the draft must not implicitly save it"
    );
    root.close().unwrap();
}
