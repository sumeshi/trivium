//! T20c: list pages carry cell previews, and `get_cell` fetches the full value.
//!
//! The read counters are process-global, so every test in this binary takes the
//! same mutex before touching a project.

use std::collections::HashMap;
use std::fs;
use std::sync::{Mutex, MutexGuard};

use uuid::Uuid;

use trivium_engine::ops;
use trivium_engine::ops::cell::{get_cell, get_row_cells, GetCellPayload, GetRowCellsPayload};
use trivium_engine::ops::flags::{set_hidden_columns, HiddenColumnsPayload};
use trivium_engine::ops::projects::CreateProjectPayload;
use trivium_engine::ops::rows::{query_project_rows, QueryRowsPayload, QuerySpec};
use trivium_engine::project_io::{
    is_internal_column, last_page_projection, project_full_reads, project_page_reads,
    project_read_stats, reset_project_read_counters, INTERNAL_ORIGINAL,
};
use trivium_engine::store::ProjectsStore;

mod common;

const LONG_CHARS: usize = 300_000;
const PREVIEW_CHARS: usize = 256;

static TEST_LOCK: Mutex<()> = Mutex::new(());

fn test_guard() -> MutexGuard<'static, ()> {
    TEST_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn temp_root(label: &str) -> std::path::PathBuf {
    let root =
        std::env::temp_dir().join(format!("trivium-cell-preview-{label}-{}", Uuid::new_v4()));
    fs::create_dir_all(&root).expect("failed to create temp dir");
    root
}

fn create(store: &ProjectsStore, path: &std::path::Path) -> Uuid {
    ops::projects::create_project(
        store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().to_string(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .expect("failed to create project")
    .meta
    .id
}

fn page_rows(store: &ProjectsStore, id: Uuid) -> Vec<trivium_engine::models::ProjectRow> {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id: id,
            spec: QuerySpec::default(),
            offset: None,
            limit: None,
        },
    )
    .expect("query failed")
    .rows
}

fn cell_payload(id: Uuid, row_index: usize, column_id: &str) -> GetCellPayload {
    GetCellPayload {
        project_id: id,
        row_index,
        column_id: column_id.to_string(),
    }
}

#[test]
fn long_cell_page_is_a_preview_and_get_cell_returns_the_full_value() {
    let _guard = test_guard();
    let root = temp_root("long");
    let long_text = "a".repeat(LONG_CHARS);
    let csv = root.join("long.csv");
    fs::write(&csv, format!("id,payload\nshort,small\nlong,{long_text}\n"))
        .expect("write csv fixture");
    let store = ProjectsStore::new(root.clone()).expect("store");
    let id = create(&store, &csv);
    let ids: HashMap<String, String> = common::column_ids(&store, id);
    let payload_id = common::id(&ids, "payload");
    let id_id = common::id(&ids, "id");

    let rows = page_rows(&store, id);
    assert_eq!(rows.len(), 2);
    let long_row = rows
        .iter()
        .find(|row| row.row_index == 1)
        .expect("long row");
    let preview = long_row.cells.get(&payload_id).expect("payload cell");
    assert_eq!(
        preview.text.as_deref().map(|text| text.chars().count()),
        Some(PREVIEW_CHARS)
    );
    assert!(preview.truncated, "the list cell must be marked truncated");
    assert_eq!(preview.length, Some(LONG_CHARS));
    assert_eq!(preview.kind, "string");

    // Hidden columns are presentation-only: get_cell still serves them.
    set_hidden_columns(
        &store,
        HiddenColumnsPayload {
            project_id: id,
            hidden_columns: vec![payload_id.clone()],
        },
    )
    .expect("hide payload");

    reset_project_read_counters();
    let full = get_cell(&store, cell_payload(id, 1, &payload_id)).expect("get cell");
    assert_eq!(full.text.as_deref(), Some(long_text.as_str()));
    assert!(!full.truncated);
    assert_eq!(full.length, Some(LONG_CHARS));
    assert_eq!(full.kind, "string");

    assert_eq!(
        project_full_reads(),
        0,
        "get_cell must not read the whole frame"
    );
    assert!(
        project_page_reads() >= 1,
        "get_cell must use the row-page reader"
    );
    let projection = last_page_projection();
    assert_eq!(projection.as_slice(), std::slice::from_ref(&payload_id));
    assert!(
        !projection.contains(&id_id),
        "get_cell must project only the requested column"
    );
    assert!(
        !projection.contains(&"__rowid".to_string()),
        "get_cell does not need the row-id anchor"
    );

    reset_project_read_counters();
    let first = get_cell(&store, cell_payload(id, 0, &payload_id)).expect("first cell");
    assert_eq!(first.text.as_deref(), Some("small"));
    assert_eq!(project_read_stats().decoded_rows, 1);
    assert_eq!(last_page_projection(), [payload_id]);

    let _ = fs::remove_dir_all(root);
}

#[test]
fn truncated_datetime_keeps_fraction_digits_without_changing_full_source_text() {
    let _guard = test_guard();
    let root = temp_root("datetime-precision");
    let csv = root.join("precision.csv");
    let source = format!("{}2026-11-14T03:04:05.0000000Z", " ".repeat(300));
    fs::write(&csv, format!("timestamp\n{source}\n")).unwrap();
    let store = ProjectsStore::new(root.clone()).unwrap();
    let id = create(&store, &csv);
    let column = common::id(&common::column_ids(&store, id), "timestamp");
    let rows = page_rows(&store, id);
    let preview = &rows[0].cells[&column];
    assert!(preview.truncated);
    assert_eq!(
        preview.text.as_deref(),
        Some(" ".repeat(PREVIEW_CHARS).as_str())
    );
    assert_eq!(
        preview.datetime_nanos.as_deref(),
        Some("1794625445000000000")
    );
    assert_eq!(preview.datetime_fraction_digits, Some(7));
    let full = get_cell(&store, cell_payload(id, 0, &column)).unwrap();
    assert_eq!(full.text.as_deref(), Some(source.as_str()));
    assert_eq!(full.datetime_nanos, preview.datetime_nanos);
    assert_eq!(
        full.datetime_fraction_digits, None,
        "full text carries its own precision"
    );
    let _ = fs::remove_dir_all(root);
}

#[test]
fn get_cell_keeps_null_missing_and_empty_kinds() {
    let _guard = test_guard();
    let root = temp_root("kinds");
    let jsonl = root.join("kinds.jsonl");
    fs::write(
        &jsonl,
        concat!(
            "{\"nullv\": null, \"empty\": \"\", \"other\": 1}\n",
            "{\"nullv\": null, \"empty\": \"\", \"missing\": \"present\"}\n",
        ),
    )
    .expect("write jsonl fixture");
    let store = ProjectsStore::new(root.clone()).expect("store");
    let id = create(&store, &jsonl);
    let ids: HashMap<String, String> = common::column_ids(&store, id);
    let rows = page_rows(&store, id);
    let row = &rows[0];

    for source in ["/nullv", "/empty", "/missing"] {
        let column_id = common::id(&ids, source);
        let page_cell = row.cells.get(&column_id).expect("page cell");
        reset_project_read_counters();
        let full = get_cell(&store, cell_payload(id, row.row_index, &column_id)).expect("get cell");
        assert_eq!(full.text, page_cell.text, "{source} text differs");
        assert_eq!(full.kind, page_cell.kind, "{source} kind differs");
        assert_eq!(full.length, page_cell.length, "{source} length differs");
        assert!(!full.truncated);
        assert_eq!(last_page_projection(), [column_id, "__original".into()]);
        assert_eq!(project_read_stats().decoded_rows, 1);
    }

    assert_eq!(
        row.cells.get(&common::id(&ids, "/nullv")).unwrap().kind,
        "null"
    );
    assert_eq!(
        row.cells.get(&common::id(&ids, "/empty")).unwrap().kind,
        "string"
    );
    assert_eq!(
        row.cells.get(&common::id(&ids, "/missing")).unwrap().kind,
        "missing"
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn full_row_copy_returns_exact_hidden_and_visible_values_in_one_read() {
    let _guard = test_guard();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("row-copy.jsonl");
    let multiline = format!("first\r\n{}\nlast\t", "値".repeat(400));
    let first = serde_json::json!({"note": multiline, "empty": "", "nullv": null});
    fs::write(&source, format!("{first}\n{{\"missing\":true}}\n")).unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let id = create(&store, &source);
    let ids = common::column_ids(&store, id);
    let note = common::id(&ids, "/note");
    set_hidden_columns(
        &store,
        HiddenColumnsPayload {
            project_id: id,
            hidden_columns: vec![note.clone()],
        },
    )
    .unwrap();

    reset_project_read_counters();
    let cells = get_row_cells(
        &store,
        GetRowCellsPayload {
            project_id: id,
            row_index: 0,
            column_ids: None,
        },
    )
    .unwrap();
    assert_eq!(cells.len(), ids.len());
    assert!(cells.keys().all(|id| !is_internal_column(id)));
    assert_eq!(cells[&note].text.as_deref(), Some(multiline.as_str()));
    assert_eq!(cells[&common::id(&ids, "/empty")].text.as_deref(), Some(""));
    assert_eq!(cells[&common::id(&ids, "/nullv")].kind, "null");
    assert_eq!(cells[&common::id(&ids, "/missing")].kind, "missing");
    assert_eq!(project_page_reads(), 1);
    assert_eq!(project_full_reads(), 0);
    assert_eq!(project_read_stats().decoded_rows, 1);
    let projection = last_page_projection();
    assert_eq!(projection.len(), cells.len() + 1);
    assert!(projection
        .iter()
        .all(|id| id == INTERNAL_ORIGINAL || cells.contains_key(id)));
    assert!(get_row_cells(
        &store,
        GetRowCellsPayload {
            project_id: id,
            row_index: 2,
            column_ids: None,
        }
    )
    .is_err());
    assert_eq!(project_page_reads(), 1);

    let selected = get_row_cells(
        &store,
        GetRowCellsPayload {
            project_id: id,
            row_index: 0,
            column_ids: Some(vec![note.clone()]),
        },
    )
    .unwrap();
    assert_eq!(
        selected,
        HashMap::from([(note.clone(), cells[&note].clone())])
    );
    assert_eq!(last_page_projection(), [note, INTERNAL_ORIGINAL.to_owned()]);

    for (column, cell) in cells {
        assert!(!cell.truncated);
        assert_eq!(
            cell,
            get_cell(&store, cell_payload(id, 0, &column)).unwrap()
        );
    }
}

#[test]
fn get_cell_rejects_internal_unknown_and_out_of_range_rows() {
    let _guard = test_guard();
    let root = temp_root("errors");
    let csv = root.join("errors.csv");
    fs::write(&csv, "id,payload\n0,hello\n1,world\n").expect("write csv fixture");
    let store = ProjectsStore::new(root.clone()).expect("store");
    let id = create(&store, &csv);
    let ids: HashMap<String, String> = common::column_ids(&store, id);
    let payload_id = common::id(&ids, "payload");

    reset_project_read_counters();
    for internal in ["__rowid", "__original", "__trivium_source_record"] {
        assert!(
            get_cell(&store, cell_payload(id, 0, internal)).is_err(),
            "{internal} must be rejected"
        );
    }
    assert!(
        get_cell(&store, cell_payload(id, 0, "c999999")).is_err(),
        "unknown column must be rejected"
    );

    let total_rows = store
        .try_find(&id)
        .unwrap()
        .expect("project meta")
        .total_records;
    assert!(
        get_cell(&store, cell_payload(id, total_rows, &payload_id)).is_err(),
        "out-of-range row must be rejected"
    );
    assert_eq!(project_page_reads(), 0);
    assert_eq!(project_read_stats().io_bytes, 0);
    assert!(get_cell(&store, cell_payload(id, 0, &payload_id)).is_ok());

    let _ = fs::remove_dir_all(root);
}
