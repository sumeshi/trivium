//! Shared helpers for engine integration tests.
//!
//! Tests keep referring to source names and resolve them through the project
//! metadata, so the expectations stay about data rather than id formatting.

#![allow(dead_code)]

use std::collections::HashMap;
use std::path::Path;

use uuid::Uuid;

use trivium_engine::models::ProjectRow;
use trivium_engine::ops::projects::{self, CreateProjectPayload, ProjectRequest};
use trivium_engine::store::ProjectsStore;

// Each test binary has its own lock for process-wide counters or scheduler state.
pub fn serial() -> parking_lot::MutexGuard<'static, ()> {
    static LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    LOCK.lock()
}

pub fn workspace() -> (tempfile::TempDir, ProjectsStore) {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    (root, store)
}

pub fn import_payload(path: &Path) -> CreateProjectPayload {
    CreateProjectPayload {
        path: path.to_string_lossy().into_owned(),
        import_options: None,
        description: None,
        delimiter: None,
        restore_annotations: None,
        preview_token: None,
    }
}

pub fn import(store: &ProjectsStore, path: &Path) -> Uuid {
    projects::create_project(store, import_payload(path))
        .unwrap()
        .meta
        .id
}

/// Maps original source name (CSV header / JSON Pointer) to internal column id.
pub fn column_ids(store: &ProjectsStore, project_id: Uuid) -> HashMap<String, String> {
    let loaded = projects::load_project(store, ProjectRequest { project_id })
        .expect("failed to load project columns");
    loaded
        .project
        .meta
        .columns
        .into_iter()
        .map(|column| (column.source, column.id))
        .collect()
}

/// Source name to id; panics when the fixture does not contain the column.
pub fn id(ids: &HashMap<String, String>, source: &str) -> String {
    ids.get(source)
        .unwrap_or_else(|| panic!("source column not found: {source}"))
        .clone()
}

/// Builds a column-scoped search expression with an internal id.
pub fn search(ids: &HashMap<String, String>, column: &str, expression: &str) -> String {
    format!("{}:{}", id(ids, column), expression)
}

/// Exact text of one cell, or `None` for null/missing.
pub fn cell_text<'a>(row: &'a ProjectRow, column: &str) -> Option<&'a str> {
    row.cells.get(column).and_then(|cell| cell.text.as_deref())
}

/// Read the first table page through the row-query API.
pub fn rows(store: &ProjectsStore, project_id: Uuid) -> Vec<ProjectRow> {
    trivium_engine::ops::rows::query_project_rows(
        store,
        trivium_engine::ops::rows::QueryRowsPayload {
            project_id,
            spec: trivium_engine::ops::rows::QuerySpec::default(),
            offset: Some(0),
            limit: None,
        },
    )
    .expect("failed to query project rows")
    .rows
}

pub fn rewrite_case_data(store: &ProjectsStore, id: Uuid, frame: &polars::prelude::DataFrame) {
    let meta = store.try_find(&id).unwrap().unwrap();
    let path = store.project_dir(&id).join("data.parquet");
    let mut writer = trivium_engine::project_io::BatchDataWriter::create(
        &path,
        &meta.columns,
        id,
        frame
            .column(trivium_engine::project_io::INTERNAL_JSON_TYPES)
            .is_ok(),
    )
    .unwrap();
    writer.write_batch(frame).unwrap();
    writer.finish().unwrap();
}
