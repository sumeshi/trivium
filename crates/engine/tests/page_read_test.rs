//! T20a: the query page path reads only the requested page and columns.
//!
//! The counters are process-global, so this binary serializes its tests on one
//! mutex and resets the counters immediately before the measured query.

use std::fs;
use std::sync::{Mutex, MutexGuard};
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::jobs::JobContext;
use trivium_engine::ops::rows::{
    clear_result_cache, query_project_rows, query_project_rows_bounded,
    query_project_rows_with_projection, reset_resolve_count, resolve_count, QueryRowsPayload,
    QueryRowsResponse, QuerySpec,
};
use trivium_engine::project_io::{
    last_column_read_projection, last_page_projection, project_full_reads, project_page_reads,
    reset_project_read_counters,
};
use trivium_engine::store::ProjectsStore;

mod common;

const ROWS: usize = 100;
const PAGE: usize = 10;

static TEST_LOCK: Mutex<()> = Mutex::new(());

fn page_test_guard() -> MutexGuard<'static, ()> {
    TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn setup_project() -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let (root, store) = common::workspace();
    let csv = root.path().join("page.csv");
    let mut body = String::from("id,group,note\n");
    for index in 0..ROWS {
        let note = match index {
            7 | 42 | 77 => "needle".to_string(),
            _ => format!("note{index:03}"),
        };
        body.push_str(&format!("row{index:03},g{},{}\n", index % 3, note));
    }
    fs::write(&csv, body).expect("failed to write fixture");

    let id = common::import(&store, &csv);
    let ids = common::column_ids(&store, id);
    (root, store, id, ids)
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

#[test]
fn filtered_pages_clamp_large_offsets_and_limits_on_misses_and_hits() {
    let _guard = page_test_guard();
    let (_root, store, id, columns) = setup_project();
    let spec = QuerySpec {
        filters: QueryFilters {
            search: Some(common::search(&columns, "note", "needle")),
            ..Default::default()
        },
        sort_key: Some(common::id(&columns, "id")),
        sort_direction: Some("desc".into()),
    };
    for (offset, limit, expected) in [
        (0, 0, &[][..]),
        (1, usize::MAX, &[42, 7]),
        (3, 1, &[]),
        (4, 1, &[]),
        (usize::MAX, usize::MAX, &[]),
    ] {
        clear_result_cache();
        reset_resolve_count();
        for _ in 0..2 {
            let result = query(&store, id, spec.clone(), offset, limit);
            assert_eq!(row_ids(&result), expected, "offset={offset}, limit={limit}");
            assert_eq!(result.offset, offset);
            assert_eq!(result.total_filtered_rows, 3);
        }
        assert_eq!(
            resolve_count(),
            1,
            "second page request should reuse the result"
        );
    }
}

#[test]
fn zero_limit_returns_an_empty_page_in_table_and_bounded_modes() {
    let _guard = page_test_guard();
    let (_root, store, id, _) = setup_project();
    for bounded in [false, true] {
        let query = |offset, limit| {
            let payload = QueryRowsPayload {
                project_id: id,
                spec: QuerySpec::default(),
                offset: Some(offset),
                limit,
            };
            if bounded {
                query_project_rows_bounded(&store, payload, None, &JobContext::none())
            } else {
                query_project_rows(&store, payload)
            }
            .unwrap()
        };
        let default = query(0, None);
        assert_eq!(default.rows.len(), ROWS);
        for offset in [0, 1, ROWS, ROWS + 5] {
            let empty = query(offset, Some(0));
            assert!(empty.rows.is_empty(), "bounded={bounded}, offset={offset}");
            assert_eq!(empty.offset, offset);
            assert_eq!(empty.total_rows, ROWS);
            assert_eq!(empty.total_filtered_rows, ROWS);
        }
    }
}

#[test]
fn unconditional_page_moves_read_pages_not_the_whole_frame() {
    let _guard = page_test_guard();
    let (_root, store, id, ids) = setup_project();
    let id_column = common::id(&ids, "id");

    reset_project_read_counters();
    let mut seen = Vec::new();
    for offset in [0, PAGE, PAGE * 2] {
        let response = query(&store, id, QuerySpec::default(), offset, PAGE);
        assert_eq!(response.total_rows, ROWS);
        assert_eq!(response.total_filtered_rows, ROWS);
        assert_eq!(response.rows.len(), PAGE);
        assert_eq!(row_ids(&response)[0], offset);
        let expected = format!("row{offset:03}");
        assert_eq!(
            common::cell_text(&response.rows[0], &id_column),
            Some(expected.as_str())
        );
        assert_eq!(
            response.rows[0]
                .cells
                .get(&id_column)
                .and_then(|cell| cell.text.as_deref()),
            Some(format!("row{offset:03}").as_str())
        );
        seen.extend(row_ids(&response));
    }

    assert_eq!(
        project_full_reads(),
        0,
        "a normal page must not read all rows"
    );
    assert!(
        project_page_reads() >= 3,
        "each page move must use a page read"
    );
    assert_eq!(seen, (0..PAGE * 3).collect::<Vec<_>>());

    let projection = last_page_projection();
    assert!(projection.iter().any(|column| column == &id_column));
    // CSV cells are source strings and have no null/missing distinction, so
    // the page does not read the full `__original` copy.
    assert!(
        !projection.iter().any(|column| column == "__original"),
        "a CSV page must not carry the full original record: {projection:?}"
    );
    assert!(!projection.iter().any(|column| column == "__rowid"));
}

#[test]
fn json_page_reads_type_tags_without_the_full_record() {
    let _guard = page_test_guard();
    let root = tempfile::tempdir().unwrap();
    let jsonl = root.path().join("page.jsonl");
    fs::write(
        &jsonl,
        "{\"id\":1,\"nullv\":null}\n{\"id\":2,\"later\":\"present\"}\n",
    )
    .expect("failed to write fixture");
    let store = ProjectsStore::new(root.path().to_owned()).expect("failed to create store");
    let id = common::import(&store, &jsonl);
    let ids = common::column_ids(&store, id);

    reset_project_read_counters();
    let response = query(&store, id, QuerySpec::default(), 0, PAGE);
    assert_eq!(response.rows.len(), 2);
    let projection = last_page_projection();
    assert!(
        projection
            .iter()
            .any(|column| column == trivium_engine::project_io::INTERNAL_JSON_TYPES)
            && !projection.iter().any(|column| column == "__original"),
        "a JSON page should only need type tags: {projection:?}"
    );
    assert_eq!(
        response.rows[0]
            .cells
            .get(&common::id(&ids, "/nullv"))
            .map(|cell| cell.kind.as_str()),
        Some("null")
    );
    assert_eq!(
        response.rows[0]
            .cells
            .get(&common::id(&ids, "/later"))
            .map(|cell| cell.kind.as_str()),
        Some("missing")
    );
}

#[test]
fn hidden_columns_are_not_in_the_page_projection_or_rows() {
    let _guard = page_test_guard();
    let (_root, store, id, ids) = setup_project();
    let id_column = common::id(&ids, "id");
    let hidden_column = common::id(&ids, "note");

    reset_project_read_counters();
    let response = query_project_rows_with_projection(
        &store,
        QueryRowsPayload {
            project_id: id,
            spec: QuerySpec::default(),
            offset: Some(0),
            limit: Some(PAGE),
        },
        Some(std::slice::from_ref(&id_column)),
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(response.rows.len(), PAGE);
    assert_eq!(project_full_reads(), 0);
    assert!(project_page_reads() >= 1);

    let projection = last_page_projection();
    assert!(
        !projection.iter().any(|column| column == &hidden_column),
        "hidden column must not be read for a page: {projection:?}"
    );
    assert!(projection.iter().any(|column| column == &id_column));
    for row in &response.rows {
        assert!(!row.cells.contains_key(&hidden_column));
        assert!(row.cells.contains_key(&id_column));
    }
}

#[test]
fn scoped_search_resolves_with_only_the_search_columns() {
    let _guard = page_test_guard();
    let (_root, store, id, ids) = setup_project();
    let id_column = common::id(&ids, "id");
    let note_column = common::id(&ids, "note");

    reset_project_read_counters();
    let response = query(
        &store,
        id,
        QuerySpec {
            filters: QueryFilters {
                search: Some("needle".to_string()),
                search_columns: Some(vec![note_column.clone()]),
                ..Default::default()
            },
            ..Default::default()
        },
        0,
        PAGE,
    );

    assert_eq!(response.total_filtered_rows, 3);
    assert_eq!(row_ids(&response), vec![7, 42, 77]);
    assert_eq!(
        common::cell_text(&response.rows[0], &id_column),
        Some("row007")
    );
    assert_eq!(
        project_full_reads(),
        0,
        "search must not read the full frame"
    );
    assert!(project_page_reads() >= 1);

    let resolve_projection = last_column_read_projection();
    assert!(
        resolve_projection
            .iter()
            .any(|column| column == &note_column),
        "search scope must be projected: {resolve_projection:?}"
    );
    assert!(
        !resolve_projection.iter().any(|column| column == &id_column),
        "a display-only column must not be read for resolution: {resolve_projection:?}"
    );
}

#[test]
fn sorted_pages_keep_the_requested_order_without_a_full_frame() {
    let _guard = page_test_guard();
    let (_root, store, id, ids) = setup_project();
    let id_column = common::id(&ids, "id");
    let spec = QuerySpec {
        sort_key: Some(id_column.clone()),
        sort_direction: Some("desc".to_string()),
        ..Default::default()
    };

    reset_project_read_counters();
    let first = query(&store, id, spec.clone(), 0, PAGE);
    let second = query(&store, id, spec, 30, PAGE);

    assert_eq!(
        row_ids(&first),
        (90..100).rev().collect::<Vec<_>>(),
        "descending id order"
    );
    assert_eq!(
        row_ids(&second),
        (60..70).rev().collect::<Vec<_>>(),
        "the later page keeps the same order"
    );
    assert_eq!(
        common::cell_text(&first.rows[0], &id_column),
        Some("row099")
    );
    assert_eq!(project_full_reads(), 0);
    assert!(project_page_reads() >= 2);
}

#[test]
fn analysis_pages_reuse_only_the_row_ids_across_annotation_edits() {
    use serde_json::{from_value, json};
    use trivium_engine::{
        annotation::AnnotationPatch,
        ops::{
            dupes::duplicate_rows_page,
            flags::{update_annotation, UpdateAnnotationPayload},
            surround::surrounding_rows_page,
        },
        project_io::project_read_stats,
    };

    let _guard = page_test_guard();
    let (root, store) = common::workspace();
    let csv = root.path().join("events.csv");
    fs::write(
        &csv,
        "time,key\n2025-04-15T00:00:02Z,A\n2025-04-15T00:00:01Z,A\n2025-04-15T00:00:03Z,B\n",
    )
    .unwrap();
    let project_id = common::import(&store, &csv);
    let columns = common::column_ids(&store, project_id);
    let job = JobContext::none();
    let dupes = |offset: usize, mode: &str| {
        let request = json!({
            "projectId": project_id, "mode": mode, "columns": [columns["key"]],
            "offset": offset, "limit": 1, "pageColumns": []
        });
        duplicate_rows_page(&store, from_value(request).unwrap(), &job).unwrap()
    };
    let nearby = |offset: usize, count: u64| {
        let request = json!({
            "projectId": project_id, "mode": "neighbors", "count": count,
            "column": columns["time"], "rowIndex": 0, "offset": offset, "limit": 1, "pageColumns": []
        });
        surrounding_rows_page(&store, from_value(request).unwrap(), &job).unwrap()
    };
    assert_eq!(dupes(0, "duplicates").rows[0].row_index, 0);
    assert_eq!(nearby(0, 1).rows[0].row_index, 1);
    for row_index in [0, 1] {
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id,
                row_index,
                patch: AnnotationPatch {
                    memo: Some(Some(format!("note {row_index}"))),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    reset_project_read_counters();
    assert_eq!(
        dupes(1, "duplicates").rows[0].memo.as_deref(),
        Some("note 1")
    );
    assert_eq!(nearby(1, 1).rows[0].memo.as_deref(), Some("note 0"));
    assert_eq!(project_read_stats().decoded_rows, 0);
    assert_eq!(dupes(0, "unique").rows[0].row_index, 2);
    assert_eq!(nearby(0, 0).rows[0].row_index, 0);
}
