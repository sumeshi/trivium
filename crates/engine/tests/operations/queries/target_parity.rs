//! T04: the page query, filtered export, and bulk preview resolve the same
//! original row ids in the same display order.
//!
//! The fixture keeps the search term in a column that is not exported. This is
//! the regression for "evaluating the condition after narrowing output
//! columns": restricting output columns must not change the selected rows.

use std::fs;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::condition::{Condition, Node, Op};
use trivium_engine::ops::bulk::{
    bulk_preview, bulk_undo, bulk_update, BulkAnnotatePayload, BulkUndoPayload,
};
use trivium_engine::ops::export::{export_project, ExportProjectPayload};
use trivium_engine::ops::rows::{
    locate_project_row, query_project_rows, LocateRowPayload, QueryRowsPayload, QuerySpec,
};
use trivium_engine::storage::load_flags;
use trivium_engine::store::ProjectsStore;

use crate::common;

fn setup() -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let (root, store) = common::workspace();
    let csv = root.path().join("targets.csv");
    let mut body = String::from("id,hidden,cond,rank,msg\n");
    for index in 0..20 {
        let hidden = if index % 2 == 0 { "needle" } else { "other" };
        let cond = if index % 3 == 0 { "keep" } else { "drop" };
        body.push_str(&format!(
            "r{index:02},{hidden},{cond},{index},m{index:02}\n"
        ));
    }
    fs::write(&csv, body).expect("failed to write fixture");

    let id = common::import(&store, &csv);

    // 0 and 6 survive search + condition + suspicious/critical + bookmark; 12 is
    // bookmarked but only "safe" and 18 has no flag/bookmark.
    for (row, flag, bookmarked) in [
        (0usize, "suspicious", true),
        (6, "critical", true),
        (12, "safe", true),
        (18, "", false),
    ] {
        common::annotate(
            &store,
            id,
            row,
            AnnotationPatch {
                flag: Some(flag.to_string()),
                bookmarked: Some(bookmarked),
                ..Default::default()
            },
        )
        .expect("failed to annotate row");
    }

    let ids = common::column_ids(&store, id);
    (root, store, id, ids)
}

fn spec(ids: &std::collections::HashMap<String, String>) -> QuerySpec {
    QuerySpec {
        filters: QueryFilters {
            search: Some("needle".to_string()),
            search_columns: Some(vec![common::id(ids, "hidden")]),
            condition: Some(Node::Condition(Condition {
                column: common::id(ids, "cond"),
                op: Op::Eq,
                values: vec!["keep".to_string()],
                negated: false,
            })),
            flag_filter: Some("suspicious|critical".to_string()),
            bookmarked_only: Some(true),
        },
        // The search column is deliberately absent from `columns` below.
        sort_key: Some(common::id(ids, "rank")),
        sort_direction: Some("desc".to_string()),
    }
}

fn query_ids(store: &ProjectsStore, id: Uuid, spec: QuerySpec) -> Vec<usize> {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec,
            offset: None,
            limit: Some(100),
        },
    )
    .expect("query failed")
    .rows
    .iter()
    .map(|row| row.row_index)
    .collect()
}

fn export_column(
    store: &ProjectsStore,
    root: &std::path::Path,
    project_id: Uuid,
    name: &str,
    scope: &str,
    spec: QuerySpec,
    columns: Vec<String>,
) -> Vec<String> {
    let destination = root.join(format!("export-{name}.csv"));
    export_project(
        store,
        ExportProjectPayload {
            allow_overwrite: true,
            project_id,
            destination: destination.to_string_lossy().to_string(),
            scope: Some(scope.to_string()),
            spec,
            columns: Some(columns),
            row_indices: None,
            include_annotations: None,
        },
    )
    .expect("export failed");

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_path(&destination)
        .expect("failed to open export");
    let headers = reader.headers().expect("missing header").clone();
    let column = headers
        .iter()
        .position(|header| header == name)
        .expect("missing requested export column");
    reader
        .records()
        .map(|record| {
            record
                .expect("failed to read exported record")
                .get(column)
                .expect("missing value")
                .to_string()
        })
        .collect()
}

fn bulk_payload(id: Uuid, spec: QuerySpec) -> BulkAnnotatePayload {
    BulkAnnotatePayload {
        project_id: id,
        target: "filtered".to_string(),
        row_indices: None,
        spec,
        patch: AnnotationPatch {
            flag: Some("safe".to_string()),
            ..Default::default()
        },
    }
}

#[test]
fn query_export_and_bulk_preview_share_target_rows_and_order() {
    let (root, store, id, ids) = setup();

    let queried = query_ids(&store, id, spec(&ids));
    assert_eq!(queried, vec![6, 0]);

    let exported_ids = export_column(
        &store,
        root.path(),
        id,
        "id",
        "filtered",
        spec(&ids),
        vec![common::id(&ids, "id"), common::id(&ids, "msg")],
    );
    assert_eq!(exported_ids, vec!["r06".to_string(), "r00".to_string()]);

    // The search term lives in `hidden`; narrowing the output to `msg` alone
    // must not change the selected rows or their order.
    let exported_msgs = export_column(
        &store,
        root.path(),
        id,
        "msg",
        "filtered",
        spec(&ids),
        vec![common::id(&ids, "msg")],
    );
    assert_eq!(exported_msgs, vec!["m06".to_string(), "m00".to_string()]);

    let preview = bulk_preview(&store, bulk_payload(id, spec(&ids))).expect("preview failed");
    assert_eq!(preview.count, queried.len());
    assert!(!preview.preview_token.is_empty());
}

#[test]
fn filtered_exceptions_apply_by_original_id_to_both_export_and_bulk() {
    let (root, store, id, ids) = setup();
    let mut query = spec(&ids);
    query.filters.bookmarked_only = None;
    query.filters.flag_filter = None;
    assert_eq!(query_ids(&store, id, query.clone()), [18, 12, 6, 0]);
    let mut bulk = bulk_payload(id, query.clone());
    bulk.target = "filteredExcept".into();
    for invalid in [None, Some(vec![]), Some(vec![1]), Some(vec![20])] {
        bulk.row_indices = invalid;
        assert!(bulk_preview(&store, bulk.clone()).is_err());
    }
    bulk.row_indices = Some(vec![12, 6]);
    let destination = root.path().join("selected.csv");
    export_project(
        &store,
        ExportProjectPayload {
            project_id: id,
            destination: destination.to_string_lossy().into_owned(),
            allow_overwrite: false,
            scope: Some(bulk.target.clone()),
            spec: query,
            columns: Some(vec![common::id(&ids, "id")]),
            row_indices: bulk.row_indices.clone(),
            include_annotations: Some(false),
        },
    )
    .unwrap();
    assert_eq!(
        fs::read_to_string(destination)
            .unwrap()
            .lines()
            .collect::<Vec<_>>(),
        ["id", "r18", "r00"]
    );

    let preview = bulk_preview(&store, bulk.clone()).unwrap();
    assert_eq!(preview.count, 2);
    let bulk = bulk.with_preview(preview.preview_token);
    assert_eq!(bulk_update(&store, bulk).unwrap().updated, 2);
    let mut safe = QuerySpec::default();
    safe.filters.flag_filter = Some("safe".into());
    assert_eq!(query_ids(&store, id, safe), [0, 12, 18]);
}

#[test]
fn dense_bulk_writes_respect_filters_and_explicit_exclusions() {
    let (_root, store, id, ids) = setup();
    let mut sorted = spec(&ids);
    sorted.filters = QueryFilters {
        search: Some("-id:r18".into()),
        ..Default::default()
    };
    let original = load_flags(&store.database_path(&id)).unwrap();
    let filtered = bulk_payload(id, sorted.clone());
    let preview = bulk_preview(&store, filtered.clone()).unwrap();
    assert_eq!(preview.count, 19);
    let applied = bulk_update(&store, filtered.with_preview(preview.preview_token)).unwrap();
    assert_eq!(applied.updated, 18); // Row 12 is already safe.
    let flags = load_flags(&store.database_path(&id)).unwrap();
    assert!(!flags.contains_key(&18));
    assert_eq!(flags[&19].flag, "safe");
    bulk_undo(&store, BulkUndoPayload { project_id: id }).unwrap();
    assert_eq!(load_flags(&store.database_path(&id)).unwrap(), original);

    for (query, invalid, end) in [(QuerySpec::default(), 20, 19), (sorted, 18, 18)] {
        let mut bulk = bulk_payload(id, query);
        bulk.target = "filteredExcept".into();
        bulk.patch.flag = Some("critical".into());
        bulk.row_indices = Some(vec![invalid]);
        assert!(bulk_preview(&store, bulk.clone()).is_err());
        bulk.row_indices = Some(vec![19, 1, 6, 0, 6]);
        let preview = bulk_preview(&store, bulk.clone()).unwrap();
        assert_eq!(preview.count, end - 3);
        let mut bulk = bulk.with_preview(preview.preview_token);
        bulk.edit.row_indices = Some(vec![0, 1, 5, 19]);
        assert!(bulk_update(&store, bulk.clone()).is_err());
        bulk.edit.row_indices = Some(vec![0, 1, 6, 19]);
        assert_eq!(bulk_update(&store, bulk).unwrap().updated, end - 3);
        let mut critical = QuerySpec::default();
        critical.filters.flag_filter = Some("critical".into());
        assert_eq!(
            query_ids(&store, id, critical),
            (2..end).collect::<Vec<_>>()
        );
        bulk_undo(&store, BulkUndoPayload { project_id: id }).unwrap();
        assert_eq!(load_flags(&store.database_path(&id)).unwrap(), original);
    }
}

#[test]
fn bulk_update_requires_the_preview_token_and_applies_only_that_target() {
    let (_root, store, id, ids) = setup();

    let preview = bulk_preview(&store, bulk_payload(id, spec(&ids))).expect("preview failed");
    assert_eq!(preview.count, 2);

    let stale = bulk_payload(id, spec(&ids)).with_preview("not-the-token".to_string());
    let mismatch = bulk_update(&store, stale).expect_err("stale token must fail");
    assert!(
        mismatch
            .to_string()
            .contains("Target changed; preview again."),
        "unexpected error: {mismatch}"
    );

    // A changed condition must invalidate the token even when the target row
    // count happens to stay the same.
    let mut changed_spec = spec(&ids);
    changed_spec.filters.search = Some("other".to_string());
    let changed = bulk_payload(id, changed_spec).with_preview(preview.preview_token.clone());
    let changed_error = bulk_update(&store, changed).expect_err("changed spec must fail");
    assert!(
        changed_error
            .to_string()
            .contains("Target changed; preview again."),
        "unexpected error: {changed_error}"
    );

    let current = bulk_payload(id, spec(&ids)).with_preview(preview.preview_token);
    let applied = bulk_update(&store, current).expect("matching token must apply");
    assert_eq!(applied.updated, 2);

    let flags = load_flags(&store.database_path(&id)).expect("load flags");
    assert_eq!(flags.get(&0).map(|entry| entry.flag.as_str()), Some("safe"));
    assert_eq!(flags.get(&6).map(|entry| entry.flag.as_str()), Some("safe"));
    assert_eq!(
        flags.get(&12).map(|entry| entry.flag.as_str()),
        Some("safe"),
        "an unselected annotated row must not change"
    );
    assert!(
        !flags.contains_key(&1),
        "an unselected unannotated row must stay untouched"
    );
}

#[test]
fn bulk_preview_token_detects_annotation_changes_in_the_target() {
    let (_root, store, id, ids) = setup();
    let open_spec = common::filtered(QueryFilters {
        search: Some("needle".to_string()),
        search_columns: Some(vec![common::id(&ids, "hidden")]),
        ..Default::default()
    });

    let preview =
        bulk_preview(&store, bulk_payload(id, open_spec.clone())).expect("preview failed");
    assert_eq!(preview.count, 10);

    // Clearing row 12's flag does not remove it from this target, but it does
    // change the annotated count in the target.
    common::annotate(
        &store,
        id,
        12,
        AnnotationPatch {
            flag: Some(String::new()),
            ..Default::default()
        },
    )
    .expect("failed to clear flag");

    let stale = bulk_payload(id, open_spec).with_preview(preview.preview_token);
    let error =
        bulk_update(&store, stale).expect_err("annotation change must invalidate the token");
    assert!(
        error.to_string().contains("Target changed; preview again."),
        "unexpected error: {error}"
    );
}

#[test]
fn scope_all_applies_the_requested_sort_order() {
    let (root, store, id, ids) = setup();
    let all_spec = QuerySpec {
        filters: QueryFilters {
            search: Some("does-not-match".to_string()),
            ..Default::default()
        },
        sort_key: Some(common::id(&ids, "rank")),
        sort_direction: Some("desc".to_string()),
    };

    let ids = export_column(
        &store,
        root.path(),
        id,
        "id",
        "all",
        all_spec,
        vec![common::id(&ids, "id")],
    );
    assert_eq!(ids.len(), 20, "scope=all exports every row");
    assert_eq!(ids.first().map(String::as_str), Some("r19"));
    assert_eq!(ids.last().map(String::as_str), Some("r00"));
}

#[test]
fn filtered_sort_ties_keep_source_order_across_targets_and_annotation_revisions() {
    let (root, store, id, ids) = setup();
    let mut filtered_spec = spec(&ids);
    // Both surviving rows contain "keep" in this column. Filtering before
    // sorting must retain original row order for ties in either direction.
    filtered_spec.sort_key = Some(common::id(&ids, "cond"));
    for direction in ["asc", "desc"] {
        filtered_spec.sort_direction = Some(direction.to_string());
        assert_eq!(query_ids(&store, id, filtered_spec.clone()), vec![0, 6]);
        for (row_index, position) in [(0, Some(0)), (6, Some(1)), (12, None)] {
            let located = locate_project_row(
                &store,
                LocateRowPayload {
                    project_id: id,
                    row_index,
                    spec: filtered_spec.clone(),
                },
            )
            .expect("locate failed");
            assert_eq!(located.position, position);
            assert_eq!(located.total_filtered_rows, 2);
        }
        assert_eq!(
            export_column(
                &store,
                root.path(),
                id,
                "id",
                "filtered",
                filtered_spec.clone(),
                vec![common::id(&ids, "id")],
            ),
            vec!["r00", "r06"]
        );
        let preview =
            bulk_preview(&store, bulk_payload(id, filtered_spec.clone())).expect("preview failed");
        assert_eq!(preview.count, 2);
    }

    // A shared cached result must not outlive a membership-changing bookmark
    // edit, even though the search, sort key, and tie values stay unchanged.
    common::annotate(
        &store,
        id,
        6,
        AnnotationPatch {
            bookmarked: Some(false),
            ..Default::default()
        },
    )
    .expect("bookmark update failed");
    assert_eq!(query_ids(&store, id, filtered_spec.clone()), vec![0]);
    assert_eq!(
        bulk_preview(&store, bulk_payload(id, filtered_spec))
            .expect("preview after edit failed")
            .count,
        1
    );
}
