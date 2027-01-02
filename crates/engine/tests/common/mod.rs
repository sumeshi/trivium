//! Shared helpers for engine integration tests.
//!
//! Tests keep referring to source names and resolve them through the project
//! metadata, so the expectations stay about data rather than id formatting.

#![allow(dead_code)]

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use polars::prelude::{DataFrame, NamedFrom, Series};
use uuid::Uuid;

use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::error::AppError;
use trivium_engine::models::{ColumnMeta, IocEntry, ProjectMeta, ProjectRow, UpdateFlagResponse};
use trivium_engine::ops::export::ExportProjectPayload;
use trivium_engine::ops::flags::{update_annotation, UpdateAnnotationPayload};
use trivium_engine::ops::iocs::{save_iocs, SaveIocsPayload};
use trivium_engine::ops::projects::{self, CreateProjectPayload, ProjectRequest};
use trivium_engine::ops::rows::{
    query_project_rows, QueryFilters, QueryRowsPayload, QueryRowsResponse, QuerySpec,
};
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

#[track_caller]
pub fn save_series(store: &ProjectsStore, mut series: Series) -> Uuid {
    use trivium_engine::project_io::{write_project_dataframe, INTERNAL_SOURCE_RECORD};

    let label = series.name().to_string();
    series.rename("c000001".into());
    let rows = series.len();
    let id = Uuid::new_v4();
    let directory = store.project_dir(&id);
    fs::create_dir_all(&directory).unwrap();
    let mut frame = DataFrame::new_infer_height(vec![
        series.into(),
        Series::new(
            INTERNAL_SOURCE_RECORD.into(),
            (1..=rows as i64).collect::<Vec<_>>(),
        )
        .into(),
    ])
    .unwrap();
    write_project_dataframe(&directory.join("data.parquet"), id, &mut frame).unwrap();
    store
        .insert(ProjectMeta {
            id,
            name: label.clone(),
            description: None,
            created_at: chrono::Utc::now(),
            total_records: rows,
            flagged_records: 0,
            source_sha256: None,
            source_file_name: None,
            source_format: Some("csv".into()),
            source_size: None,
            source_path: None,
            source_identity: None,
            import_issues_sha256: None,
            import_report: None,
            json_parents: None,
            created_with_version: trivium_engine::version::CURRENT.into(),
            has_json_types: false,
            datetime_formats: None,
            columns: vec![ColumnMeta {
                id: "c000001".into(),
                source: format!("/{label}"),
                label,
                source_position: None,
                source_occurrence: None,
                origin: None,
                alias: None,
                order: 0,
            }],
        })
        .unwrap();
    id
}

/// Check before listing projects, which sweeps abandoned staging directories and leases.
#[track_caller]
pub fn assert_staging_empty(store: &ProjectsStore) {
    let staging = store.staging_root();
    let leases = staging.with_file_name(".staging-leases");
    for path in [staging, leases] {
        assert!(
            fs::read_dir(&path).unwrap().next().is_none(),
            "import left files in {path:?}"
        );
    }
}

#[track_caller]
pub fn assert_no_partial_case(store: &ProjectsStore) {
    assert_staging_empty(store);
    assert!(
        store.try_all().unwrap().is_empty(),
        "failed import registered a project"
    );
}

pub fn import_payload(path: &Path) -> CreateProjectPayload {
    CreateProjectPayload::new(path.to_string_lossy())
}

pub fn import(store: &ProjectsStore, path: &Path) -> Uuid {
    projects::create_project(store, import_payload(path))
        .unwrap()
        .meta
        .id
}

pub struct ReopenedProject {
    pub root: tempfile::TempDir,
    pub store: ProjectsStore,
    pub id: Uuid,
    pub columns: HashMap<String, String>,
}

impl ReopenedProject {
    pub fn new(extension: &str, contents: &str) -> Self {
        let (root, store) = workspace();
        let source = root.path().join(format!("input.{extension}"));
        fs::write(&source, contents).unwrap();
        let id = import(&store, &source);
        drop(store);
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let columns = column_ids(&store, id);
        Self {
            root,
            store,
            id,
            columns,
        }
    }

    #[track_caller]
    pub fn page_ids(&self, spec: QuerySpec, offset: usize, limit: usize) -> Vec<usize> {
        row_ids(&page(&self.store, self.id, spec, offset, limit))
    }
}

pub type ProjectFixture = (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    HashMap<String, String>,
);

// Six events per user, four per EventID, one second apart for time analysis.
pub fn event_project(filename: &str) -> ProjectFixture {
    let (root, store) = workspace();
    let path = root.path().join(filename);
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
    let id = import(&store, &path);
    let ids = column_ids(&store, id);
    (root, store, id, ids)
}

#[track_caller]
pub fn save_failed_logon_rule(
    store: &ProjectsStore,
    project_id: Uuid,
    ids: &HashMap<String, String>,
) {
    save_iocs(
        store,
        SaveIocsPayload {
            project_id,
            expected: vec![].into(),
            entries: vec![IocEntry {
                flag: "critical".into(),
                tag: "logon-fail".into(),
                query: search(ids, "EventID", "4625"),
                pending_apply: false,
                cell: None,
            }],
        },
    )
    .expect("failed to save IOC rule");
}

pub fn export_payload(project_id: Uuid, path: &Path) -> ExportProjectPayload {
    ExportProjectPayload {
        project_id,
        destination: path.to_string_lossy().into_owned(),
        allow_overwrite: false,
        scope: None,
        spec: QuerySpec::default(),
        columns: None,
        row_indices: None,
        include_annotations: None,
    }
}

#[track_caller]
pub fn read_csv(path: &Path) -> (Vec<String>, Vec<Vec<String>>) {
    let mut reader = csv::Reader::from_path(path).expect("failed to open exported CSV");
    let headers = reader
        .headers()
        .expect("failed to read header")
        .iter()
        .map(str::to_string)
        .collect();
    let rows = reader
        .deserialize()
        .collect::<Result<_, _>>()
        .expect("failed to read record");
    (headers, rows)
}

pub fn column_index(headers: &[String], name: &str) -> usize {
    headers
        .iter()
        .position(|header| header == name)
        .unwrap_or_else(|| panic!("column not found: {name}; headers={headers:?}"))
}

pub fn annotation_patch(
    flag: Option<&str>,
    memo: Option<Option<&str>>,
    tags: Option<Vec<&str>>,
    bookmarked: Option<bool>,
) -> AnnotationPatch {
    AnnotationPatch {
        flag: flag.map(str::to_string),
        memo: memo.map(|value| value.map(str::to_string)),
        tags: tags.map(|values| values.into_iter().map(str::to_string).collect()),
        bookmarked,
        ..Default::default()
    }
}

pub fn annotate(
    store: &ProjectsStore,
    project_id: Uuid,
    row_index: usize,
    patch: AnnotationPatch,
) -> Result<UpdateFlagResponse, AppError> {
    update_annotation(
        store,
        UpdateAnnotationPayload {
            project_id,
            row_index,
            patch,
        },
    )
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

pub fn filtered(filters: QueryFilters) -> QuerySpec {
    QuerySpec {
        filters,
        ..Default::default()
    }
}

#[track_caller]
fn read_page(
    store: &ProjectsStore,
    project_id: Uuid,
    spec: QuerySpec,
    offset: Option<usize>,
    limit: Option<usize>,
) -> QueryRowsResponse {
    query_project_rows(
        store,
        QueryRowsPayload {
            project_id,
            spec,
            offset,
            limit,
        },
    )
    .expect("failed to query project rows")
}

#[track_caller]
pub fn query(store: &ProjectsStore, project_id: Uuid, spec: QuerySpec) -> QueryRowsResponse {
    read_page(store, project_id, spec, None, None)
}

#[track_caller]
pub fn page(
    store: &ProjectsStore,
    project_id: Uuid,
    spec: QuerySpec,
    offset: usize,
    limit: usize,
) -> QueryRowsResponse {
    read_page(store, project_id, spec, Some(offset), Some(limit))
}

#[track_caller]
pub fn rows(store: &ProjectsStore, project_id: Uuid) -> Vec<ProjectRow> {
    read_page(store, project_id, QuerySpec::default(), Some(0), None).rows
}

pub fn row_ids(response: &QueryRowsResponse) -> Vec<usize> {
    response.rows.iter().map(|row| row.row_index).collect()
}

pub fn rewrite_case_data(store: &ProjectsStore, id: Uuid, mut frame: polars::prelude::DataFrame) {
    let path = store.project_dir(&id).join("data.parquet");
    trivium_engine::project_io::write_project_dataframe(&path, id, &mut frame).unwrap();
}
