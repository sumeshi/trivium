//! T19: repeated page requests reuse resolved row ids.
//!
//! The tests serialize on one lock because the result cache is process-local;
//! each test starts from an empty cache and resets the resolution counter.

use std::fs;
use std::sync::{Mutex, MutexGuard};
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops;
use trivium_engine::ops::bulk::{
    bulk_preview, bulk_undo, bulk_update, BulkAnnotatePayload, BulkUndoPayload,
};
use trivium_engine::ops::flags::UpdateAnnotationPayload;
use trivium_engine::ops::projects::ProjectRequest;
use trivium_engine::ops::rows::{
    clear_result_cache, query_project_rows, reset_resolve_count, resolve_count, result_cache_stats,
    QueryRowsPayload, QueryRowsResponse, QuerySpec,
};
use trivium_engine::store::ProjectsStore;

mod common;

const ROWS: usize = 60;
const PAGE: usize = 20;

static TEST_LOCK: Mutex<()> = Mutex::new(());

/// Serializes this test binary and starts every test with an empty cache.
fn cache_test_guard() -> MutexGuard<'static, ()> {
    let guard = TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    clear_result_cache();
    reset_resolve_count();
    guard
}

fn setup_project() -> (tempfile::TempDir, ProjectsStore, Uuid) {
    let (root, store) = common::workspace();
    let csv = root.path().join("cache.csv");
    let mut body = String::from("id,msg\n");
    for index in 0..ROWS {
        let msg = match index {
            3 => "special-a".to_string(),
            50 => "special-b".to_string(),
            _ => format!("value{index:02}"),
        };
        body.push_str(&format!("r{index:02},{msg}\n"));
    }
    fs::write(&csv, body).expect("failed to write fixture");

    let id = common::import(&store, &csv);

    (root, store, id)
}

fn query(
    store: &ProjectsStore,
    id: Uuid,
    spec: QuerySpec,
    offset: usize,
    limit: usize,
) -> QueryRowsResponse {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec,
            offset: Some(offset),
            limit: Some(limit),
        },
    )
    .expect("query failed")
}

fn row_ids(response: &QueryRowsResponse) -> Vec<usize> {
    response.rows.iter().map(|row| row.row_index).collect()
}

fn update(
    store: &ProjectsStore,
    id: Uuid,
    row_index: usize,
    flag: Option<&str>,
    memo: Option<&str>,
    bookmarked: Option<bool>,
) {
    ops::flags::update_annotation(
        store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index,
            patch: AnnotationPatch {
                flag: flag.map(str::to_string),
                memo: memo.map(|text| Some(text.to_string())),
                bookmarked,
                ..Default::default()
            },
        },
    )
    .expect("failed to update annotation");
}

#[test]
fn page_moves_reuse_one_search_and_sort() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();
    let ids = common::column_ids(&store, id);
    let spec = QuerySpec {
        sort_key: Some(common::id(&ids, "id")),
        sort_direction: Some("asc".to_string()),
        ..Default::default()
    };

    let mut seen = Vec::new();
    for offset in [0, PAGE, PAGE * 2] {
        let response = query(&store, id, spec.clone(), offset, PAGE);
        assert_eq!(response.total_filtered_rows, ROWS);
        let page = row_ids(&response);
        assert_eq!(page.len(), PAGE);
        seen.extend(page);
    }

    assert_eq!(resolve_count(), 1, "search/sort must run only once");
    assert_eq!(seen, (0..ROWS).collect::<Vec<_>>());
    let stats = result_cache_stats();
    assert_eq!(stats.entries, 1);
    assert_eq!(stats.hits, 2);
    assert_eq!(stats.misses, 1);
}

#[test]
fn changed_condition_returns_new_ids_without_mixing() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();

    let first = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                search: Some("special-a".to_string()),
                ..Default::default()
            },
            ..Default::default()
        },
        0,
        PAGE,
    );
    assert_eq!(row_ids(&first), vec![3]);

    let second = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                search: Some("special-b".to_string()),
                ..Default::default()
            },
            ..Default::default()
        },
        0,
        PAGE,
    );
    assert_eq!(row_ids(&second), vec![50]);
    assert_eq!(resolve_count(), 2);

    let again = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                search: Some("special-a".to_string()),
                ..Default::default()
            },
            ..Default::default()
        },
        0,
        PAGE,
    );
    assert_eq!(row_ids(&again), vec![3]);
    assert_eq!(resolve_count(), 2, "the first result is still cached");
}

#[test]
fn edits_preserve_only_results_whose_annotation_predicates_still_match() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();
    let search = |text: &str| QuerySpec {
        filters: QueryFilters {
            search: Some(text.into()),
            ..Default::default()
        },
        ..Default::default()
    };
    let read = |spec: &QuerySpec| query(&store, id, spec.clone(), 0, PAGE);
    let tag = |value: &str| {
        ops::flags::update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index: 3,
                patch: AnnotationPatch {
                    add_tags: vec![value.into()],
                    ..Default::default()
                },
            },
        )
        .unwrap();
    };
    let base = search("-@tag:review");
    let refined = search("-@tag:review special");
    let any = search("@tag:*");
    let mut exact = search("special");
    exact.filters.condition = Some(serde_json::from_str(r#"{"tag":"review"}"#).unwrap());

    read(&base);
    let original = read(&refined);
    assert_eq!(row_ids(&original), [3, 50]);
    assert!(read(&any).rows.is_empty());
    assert!(read(&exact).rows.is_empty());
    let cold = resolve_count();

    tag("other");
    update(&store, id, 3, Some("critical"), Some("note"), Some(true));
    let page = read(&refined);
    assert_eq!(page.result_token, original.result_token);
    assert_eq!(page.rows[0].memo.as_deref(), Some("note"));
    assert_eq!(page.annotated_filtered, 1);
    assert!(read(&exact).rows.is_empty());
    assert_eq!(resolve_count(), cold);
    assert_eq!(row_ids(&read(&any)), [3]);
    assert_eq!(resolve_count(), cold + 1);

    tag("Review");
    assert_eq!(row_ids(&read(&any)), [3]);
    assert!(read(&exact).rows.is_empty());
    assert_eq!(resolve_count(), cold + 1);
    let narrowed = read(&refined);
    assert_eq!(row_ids(&narrowed), [50]);
    assert_eq!(narrowed.annotated_filtered, 0);
    assert_eq!(read(&base).total_filtered_rows, ROWS - 1);

    tag("review");
    assert_eq!(row_ids(&read(&exact)), [3]);
}

#[test]
fn mixed_tag_alternatives_keep_matching_rows_but_recheck_unknown_source_terms() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();
    let read = |search: &str| {
        query(
            &store,
            id,
            QuerySpec {
                filters: QueryFilters {
                    search: Some(search.into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            0,
            PAGE,
        )
    };
    let set = |row_index, tags: &[&str]| {
        ops::flags::update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index,
                patch: AnnotationPatch {
                    tags: Some(tags.iter().map(|s| s.to_string()).collect()),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    };
    let simple = "special @tag:red|@tag:blue";
    let mixed = "special @tag:red|msg:value @tag:blue";
    set(3, &["red"]);
    set(0, &["red"]);
    let original = read(simple);
    assert_eq!(row_ids(&original), [3]);
    assert_eq!(row_ids(&read(mixed)), [3]);
    let cold = resolve_count();
    set(3, &["red", "blue"]);
    set(0, &[]);
    assert_eq!(read(mixed).result_token, original.result_token);
    assert_eq!(
        resolve_count(),
        cold,
        "the match can only enter, the non-match can only leave"
    );

    set(3, &["blue"]);
    assert_eq!(read(simple).result_token, original.result_token);
    assert_eq!(resolve_count(), cold);
    assert!(read(mixed).rows.is_empty());

    set(0, &["red", "blue"]);
    assert_eq!(row_ids(&read(mixed)), [0]);
    set(0, &["red"]);
    assert!(read(mixed).rows.is_empty());
}

#[test]
fn annotation_filters_miss_after_an_annotation_update() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();

    let priority = QuerySpec {
        filters: QueryFilters {
            flag_filter: Some("suspicious|critical".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };
    let before = query(&store, id, priority.clone(), 0, PAGE);
    assert_eq!(before.total_filtered_rows, 0);
    assert_eq!(resolve_count(), 1);

    update(&store, id, 1, Some("critical"), None, None);
    let after = query(&store, id, priority.clone(), 0, PAGE);
    assert_eq!(row_ids(&after), vec![1]);
    assert_eq!(resolve_count(), 2);

    update(&store, id, 1, Some("suspicious"), Some("kept"), None);
    let kept = query(&store, id, priority, 0, PAGE);
    assert_eq!(kept.rows[0].flag, "suspicious");
    assert_eq!(resolve_count(), 2);

    let bookmarked = QuerySpec {
        filters: QueryFilters {
            bookmarked_only: Some(true),
            ..Default::default()
        },
        ..Default::default()
    };
    let before = query(&store, id, bookmarked.clone(), 0, PAGE);
    assert_eq!(before.total_filtered_rows, 0);
    assert_eq!(resolve_count(), 3);

    update(&store, id, 2, None, None, Some(true));
    let after = query(&store, id, bookmarked, 0, PAGE);
    assert_eq!(row_ids(&after), vec![2]);
    assert_eq!(resolve_count(), 4);
}

#[test]
fn cold_and_cached_pages_reject_a_missing_annotation_generation() {
    use trivium_engine::storage::{load_setting_bytes, remove_setting, save_setting_bytes};

    let _guard = cache_test_guard();
    let (root, store, id) = setup_project();
    let dir = store.project_dir(&id);
    let spec = QuerySpec {
        sort_key: Some(common::id(&common::column_ids(&store, id), "id")),
        ..Default::default()
    };
    update(&store, id, 0, Some("critical"), None, None);
    let key = "annotation_version";
    let generation = load_setting_bytes(&dir, key).unwrap().unwrap();
    let search = QuerySpec {
        filters: QueryFilters {
            search: Some("special".into()),
            ..Default::default()
        },
        ..Default::default()
    };
    for offset in [0, PAGE] {
        remove_setting(&dir, key).unwrap();
        for query_spec in [QuerySpec::default(), search.clone(), spec.clone()] {
            let result = query_project_rows(
                &store,
                QueryRowsPayload {
                    project_id: id,
                    spec: query_spec,
                    offset: Some(offset),
                    limit: Some(PAGE),
                },
            );
            assert!(result.is_err_and(|e| e.to_string().contains("Missing annotation version")));
        }
        let tags = ops::tags::ListProjectTagsPayload {
            project_id: id,
            offset: 0,
        };
        assert!(ops::tags::list_project_tags(
            &store,
            tags,
            &trivium_engine::jobs::JobContext::none()
        )
        .is_err_and(|e| e.to_string().contains("Missing annotation version")));
        let request = ProjectRequest { project_id: id };
        assert!(ops::projects::load_project(&store, request)
            .is_err_and(|e| e.to_string().contains("Missing annotation version")));
        assert!(load_setting_bytes(&dir, key).unwrap().is_none());
        save_setting_bytes(&dir, key, &generation).unwrap();
        query(&store, id, spec.clone(), offset, PAGE);
        query(&store, id, search.clone(), offset, PAGE);
    }
    root.close().unwrap();
}

#[test]
fn memo_and_flag_updates_keep_a_data_only_result_cached() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();
    let ids = common::column_ids(&store, id);
    // T20a reads an unconditional page without resolving ids, so this T19
    // regression uses a sorted data-only spec to exercise the cache.
    let spec = QuerySpec {
        sort_key: Some(common::id(&ids, "id")),
        sort_direction: Some("asc".to_string()),
        ..Default::default()
    };

    let first = query(&store, id, spec.clone(), 0, PAGE);
    assert_eq!(first.annotated_total, 0);
    assert_eq!(resolve_count(), 1);

    update(&store, id, 0, None, Some("reviewed"), None);
    let second = query(&store, id, spec.clone(), 0, PAGE);
    assert_eq!(resolve_count(), 1, "a memo update must not re-resolve ids");
    assert_eq!(second.rows[0].memo.as_deref(), Some("reviewed"));

    update(&store, id, 5, Some("suspicious"), None, None);
    let third = query(&store, id, spec, 0, PAGE);
    assert_eq!(
        resolve_count(),
        1,
        "a flag update must not re-resolve a data-only result"
    );
    assert_eq!(third.annotated_total, 1);
    assert_eq!(third.annotated_filtered, 1);
    assert_eq!(third.rows[5].flag, "suspicious");
}

#[test]
fn each_project_keeps_eight_recent_searches_and_the_ninth_evicts_the_lru() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();
    let spec = |row| QuerySpec {
        filters: QueryFilters {
            search: Some(format!("r{row:02}")),
            ..Default::default()
        },
        ..Default::default()
    };
    for row in 0..8 {
        assert_eq!(row_ids(&query(&store, id, spec(row), 0, PAGE)), vec![row]);
    }
    let stats = result_cache_stats();
    assert_eq!(stats.entries, 8);
    assert_eq!(stats.max_entries, 128);
    assert_eq!(stats.evictions, 0);
    assert_eq!(stats.misses, 8);
    assert!(stats.total_bytes <= stats.max_bytes);
    assert_eq!(resolve_count(), 8);

    // Walk investigation history backwards without rerunning its searches.
    for row in (0..8).rev() {
        assert_eq!(row_ids(&query(&store, id, spec(row), 0, PAGE)), vec![row]);
    }
    assert_eq!(resolve_count(), 8);
    assert_eq!(result_cache_stats().hits, 8);

    assert_eq!(row_ids(&query(&store, id, spec(8), 0, PAGE)), vec![8]);
    assert_eq!(result_cache_stats().evictions, 1);
    assert_eq!(resolve_count(), 9);
    // The reverse history walk made row 0 newest and row 7 least recent.
    assert_eq!(row_ids(&query(&store, id, spec(0), 0, PAGE)), vec![0]);
    assert_eq!(resolve_count(), 9);
    assert_eq!(row_ids(&query(&store, id, spec(7), 0, PAGE)), vec![7]);
    assert_eq!(
        resolve_count(),
        10,
        "the evicted history entry must run again"
    );
    let stats = result_cache_stats();
    assert_eq!(stats.entries, 8);
    assert_eq!(stats.evictions, 2);
    assert!(stats.total_bytes <= stats.max_bytes);
}

#[test]
fn filtered_data_only_hit_refreshes_the_result_internal_flagged_count() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();

    let spec = QuerySpec {
        filters: QueryFilters {
            search: Some("special-a".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };
    let first = query(&store, id, spec.clone(), 0, PAGE);
    assert_eq!(first.total_filtered_rows, 1);
    assert_eq!(first.annotated_filtered, 0);
    assert_eq!(resolve_count(), 1);

    update(&store, id, 3, Some("critical"), None, None);
    let second = query(&store, id, spec, 0, PAGE);
    assert_eq!(
        resolve_count(),
        1,
        "a data-only result must not be re-resolved after a flag update"
    );
    assert_eq!(second.annotated_total, 1);
    assert_eq!(
        second.annotated_filtered, 1,
        "the result-internal count must be refreshed on a cache hit"
    );
}

#[test]
fn cold_and_cached_pages_only_decode_visible_annotations_after_edits() {
    let _guard = cache_test_guard();
    let (root, store, id) = setup_project();
    let columns = common::column_ids(&store, id);
    let page = |search: &str| {
        let spec = QuerySpec {
            filters: QueryFilters {
                search: Some(search.into()),
                ..Default::default()
            },
            sort_key: Some(common::id(&columns, "id")),
            sort_direction: Some("desc".into()),
        };
        query(&store, id, spec, 0, 1)
    };
    update(&store, id, 3, Some("critical"), None, None);
    update(&store, id, 4, Some("safe"), None, None);
    let initial = page("special");
    assert_eq!(initial.total_filtered_rows, 2);
    assert_eq!(row_ids(&initial), [50]);
    assert!(page("missing").rows.is_empty());

    // Any attempt to deserialize the second matching row would fail.
    rusqlite::Connection::open(store.database_path(&id))
        .unwrap()
        .execute("UPDATE annotations SET entry='invalid' WHERE row_id=3", [])
        .unwrap();
    update(&store, id, 50, None, Some("reviewed"), None);
    let edited = page("special");
    assert_eq!(edited.rows[0].memo.as_deref(), Some("reviewed"));
    assert!(edited.annotation_revision > initial.annotation_revision);
    assert_eq!((edited.annotated_total, edited.annotated_filtered), (2, 1));
    let empty = page("missing");
    assert_eq!(empty.annotation_revision, edited.annotation_revision);
    assert_eq!((empty.annotated_total, empty.annotated_filtered), (2, 0));

    update(&store, id, 4, Some(""), None, None);
    update(&store, id, 50, Some("safe"), None, None);
    for _ in 0..2 {
        let moved = page("special");
        assert_eq!((moved.annotated_total, moved.annotated_filtered), (2, 2));
        assert_eq!(moved.rows[0].flag, "safe");
    }
    assert_eq!(resolve_count(), 2);
    assert_eq!(result_cache_stats().hits, 4);
    clear_result_cache();
    let located = ops::rows::locate_project_row(
        &store,
        ops::rows::LocateRowPayload {
            project_id: id,
            row_index: 50,
            spec: QuerySpec {
                filters: QueryFilters {
                    search: Some("special".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .unwrap();
    assert_eq!(located.position, Some(1));
    let cold = page("special");
    assert_eq!(row_ids(&cold), [50]);
    assert_eq!((cold.annotated_total, cold.annotated_filtered), (2, 2));
    assert!(page("missing").rows.is_empty());
    root.close().unwrap();
}

#[test]
fn undo_invalidates_a_flag_filtered_result() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();

    let priority = QuerySpec {
        filters: QueryFilters {
            flag_filter: Some("suspicious|critical".to_string()),
            ..Default::default()
        },
        ..Default::default()
    };
    let before = query(&store, id, priority.clone(), 0, PAGE);
    assert_eq!(before.total_filtered_rows, 0);
    assert_eq!(resolve_count(), 1);

    let payload = BulkAnnotatePayload {
        project_id: id,
        target: "all".to_string(),
        row_indices: None,
        preview_token: None,
        spec: QuerySpec::default(),
        patch: AnnotationPatch {
            flag: Some("critical".to_string()),
            ..Default::default()
        },
    };
    let preview = bulk_preview(&store, payload.clone()).expect("preview failed");
    let mut payload = payload;
    payload.preview_token = Some(preview.preview_token);
    bulk_update(&store, payload).expect("bulk update failed");

    let flagged = query(&store, id, priority.clone(), 0, PAGE);
    assert_eq!(flagged.total_filtered_rows, ROWS);
    assert_eq!(resolve_count(), 2);

    bulk_undo(&store, BulkUndoPayload { project_id: id }).expect("undo failed");

    let restored = query(&store, id, priority, 0, PAGE);
    assert_eq!(
        restored.total_filtered_rows, 0,
        "undo must invalidate the flag-filtered cached result"
    );
    assert_eq!(resolve_count(), 3, "undo must force a new resolution");
}

#[test]
fn deleting_a_project_drops_its_cached_results() {
    let _guard = cache_test_guard();
    let (_root, store, id) = setup_project();
    let ids = common::column_ids(&store, id);

    query(
        &store,
        id,
        QuerySpec {
            sort_key: Some(common::id(&ids, "id")),
            sort_direction: Some("asc".to_string()),
            ..Default::default()
        },
        0,
        PAGE,
    );
    assert_eq!(result_cache_stats().entries, 1);

    ops::projects::delete_project(&store, ProjectRequest { project_id: id })
        .expect("failed to delete project");
    assert_eq!(result_cache_stats().entries, 0);
    assert_eq!(result_cache_stats().total_bytes, 0);
}
