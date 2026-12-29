//! Auxiliary scans obey the same native cancellation and bounded-reader contract.
use crate::common;
use std::{
    fs,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use trivium_engine::{
    jobs::{queue_job, request_cancel, JobContext, JobKind, JobProgress, ProgressFn},
    ops::{
        self,
        diff::DiffProjectsPayload,
        dupes::{DupeMode, DupesPayload},
        rows::{
            clear_result_cache, query_project_rows_with_job, AnalysisPage, AnalysisRequest,
            QueryFilters, QueryRowsPayload,
        },
        surround::{SurroundMode, SurroundingRowsPayload},
    },
    project_io::{
        project_full_reads, project_read_stats, reset_project_read_counters, PROJECT_BATCH_ROWS,
    },
    store::ProjectsStore,
};
use uuid::Uuid;

const FIXTURE_ROWS: usize = PROJECT_BATCH_ROWS * 3 + 17;

struct Fixture {
    root: tempfile::TempDir,
    store: ProjectsStore,
    id: Uuid,
    key: String,
    time: String,
}
impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.csv");
        let mut csv = String::from("key,time,extra\n");
        for index in 0..FIXTURE_ROWS {
            csv.push_str(&format!(
                "key-{},2025-01-01T00:00:00.{:09}Z,hidden-{}\n",
                index % 5,
                index,
                index
            ));
        }
        fs::write(&source, csv).unwrap();
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let id = common::import(&store, &source);
        let ids = common::column_ids(&store, id);
        Self {
            root,
            store,
            id,
            key: common::id(&ids, "key"),
            time: common::id(&ids, "time"),
        }
    }
}

fn cancel_after_first_batch() -> JobContext {
    let guard = queue_job(JobKind::Analysis, None).unwrap();
    let emit: ProgressFn = Arc::new(|progress| {
        assert!(progress.done > 0);
        request_cancel(progress.id);
    });
    JobContext::with_job(guard, Some(emit))
}

fn assert_cancelled_after_one_batch(error: impl std::fmt::Display) {
    assert_eq!(error.to_string(), "Cancelled.");
    let io = project_read_stats();
    assert_eq!(io.decoded_rows, PROJECT_BATCH_ROWS as u64);
    assert_eq!(io.max_batch_rows, PROJECT_BATCH_ROWS as u64);
    assert_eq!(project_full_reads(), 0);
}

#[test]
fn duplicate_scan_cancels_at_batch_boundary_before_full_row_payloads() {
    let _guard = common::serial();
    let data = Fixture::new();
    reset_project_read_counters();
    let context = cancel_after_first_batch();
    let error = ops::dupes::duplicate_rows_with_job(
        &data.store,
        DupesPayload {
            project_id: data.id,
            columns: vec![data.key.clone()],
            mode: DupeMode::Duplicates,
        },
        &context,
    )
    .unwrap_err();
    assert_cancelled_after_one_batch(error);
}

#[test]
fn diff_checks_both_schemas_before_scanning_and_cancels_before_replacing_output() {
    let _guard = common::serial();
    let data = Fixture::new();
    let output = data.root.path().join("existing.csv");
    fs::write(&output, "previous report").unwrap();
    let short = data.root.path().join("short.csv");
    fs::write(&short, "key\nabc\n").unwrap();
    let other = common::import(&data.store, &short);
    let request = |project_id_b| DiffProjectsPayload {
        allow_overwrite: true,
        project_id_a: data.id,
        project_id_b,
        key_columns: vec![data.time.clone()],
        destination: Some(output.to_string_lossy().into()),
    };
    reset_project_read_counters();
    let error = ops::diff::diff_projects(&data.store, request(other)).unwrap_err();
    assert!(error.to_string().contains("project B"));
    assert_eq!(project_read_stats().decoded_rows, 0);

    reset_project_read_counters();
    let context = cancel_after_first_batch();
    let error =
        ops::diff::diff_projects_with_job(&data.store, request(data.id), &context).unwrap_err();
    assert_cancelled_after_one_batch(error);
    assert_eq!(fs::read_to_string(output).unwrap(), "previous report");
    assert!(fs::read_dir(data.root.path()).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".trivium-export-")));
}

#[test]
fn surrounding_scan_cancels_before_sort_or_wide_row_reads() {
    let _guard = common::serial();
    let data = Fixture::new();
    reset_project_read_counters();
    let context = cancel_after_first_batch();
    let error = ops::surround::surrounding_rows_with_job(
        &data.store,
        SurroundingRowsPayload {
            project_id: data.id,
            row_index: 12_000,
            column: data.time.clone(),
            mode: SurroundMode::Neighbors,
            count: 5,
        },
        &context,
    )
    .unwrap_err();
    assert_cancelled_after_one_batch(error);
}

#[test]
fn neighbors_across_a_batch_boundary_read_each_timestamp_once() {
    let _guard = common::serial();
    let data = Fixture::new();
    reset_project_read_counters();
    let page = ops::surround::surrounding_rows_page(
        &data.store,
        AnalysisRequest {
            selection: SurroundingRowsPayload {
                project_id: data.id,
                row_index: PROJECT_BATCH_ROWS,
                column: data.time,
                mode: SurroundMode::Neighbors,
                count: 1,
            },
            page: AnalysisPage {
                page_columns: Some(Vec::new()),
                ..Default::default()
            },
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(
        page.rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>(),
        [
            PROJECT_BATCH_ROWS - 1,
            PROJECT_BATCH_ROWS,
            PROJECT_BATCH_ROWS + 1
        ]
    );
    assert_eq!(project_read_stats().decoded_rows, FIXTURE_ROWS as u64);
}

#[test]
fn column_empty_scan_reports_progress_before_cancellation() {
    let _guard = common::serial();
    let data = Fixture::new();
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&cancelled);
    let guard = queue_job(JobKind::Query, Some(data.id)).unwrap();
    let emit: ProgressFn = Arc::new(move |progress: JobProgress| {
        if progress.message.as_deref() == Some("Evaluating query rows") {
            flag.store(true, Ordering::SeqCst);
            request_cancel(progress.id);
        }
    });
    let job = JobContext::with_job(guard, Some(emit));
    let error = query_project_rows_with_job(
        &data.store,
        QueryRowsPayload {
            project_id: data.id,
            spec: common::filtered(QueryFilters {
                flag_filter: Some("critical".into()),
                ..Default::default()
            }),
            offset: None,
            limit: None,
        },
        &job,
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "Cancelled.");
    assert!(
        cancelled.load(Ordering::SeqCst),
        "column-empty scan must report progress"
    );
}

#[test]
fn bounded_duplicate_scan_preserves_ids_and_hidden_cells_across_batches() {
    let _guard = common::serial();
    let data = Fixture::new();
    reset_project_read_counters();
    let response = ops::dupes::duplicate_rows(
        &data.store,
        DupesPayload {
            project_id: data.id,
            columns: vec![data.key.clone(), data.key.clone()],
            mode: DupeMode::Duplicates,
        },
    )
    .unwrap();
    assert_eq!(response.rows.len(), FIXTURE_ROWS);
    let extra = common::id(&common::column_ids(&data.store, data.id), "extra");
    for (index, row) in response.rows.iter().enumerate() {
        assert_eq!(row.row_index, index);
        assert_eq!(
            common::cell_text(row, &extra),
            Some(format!("hidden-{index}").as_str())
        );
    }
    assert_eq!(project_full_reads(), 0);
    assert!(project_read_stats().max_batch_rows <= PROJECT_BATCH_ROWS as u64);
}

#[test]
fn non_paged_analysis_helpers_apply_a_total_result_budget() {
    let _guard = common::serial();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("wide.csv");
    let extra_columns = 98;
    let rows = 2001;
    let mut header = vec!["key".to_owned()];
    header.extend((0..extra_columns).map(|index| format!("c{index}")));
    let mut csv = header.join(",");
    csv.push('\n');
    for _ in 0..rows {
        csv.push_str("same");
        for _ in 0..extra_columns {
            csv.push_str(",x");
        }
        csv.push('\n');
    }
    fs::write(&source, csv).unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let id = common::import(&store, &source);
    let key = common::id(&common::column_ids(&store, id), "key");
    let payload = || DupesPayload {
        project_id: id,
        columns: vec![key.clone()],
        mode: DupeMode::Duplicates,
    };
    let error = ops::dupes::duplicate_rows(&store, payload()).unwrap_err();
    assert!(error.to_string().contains("Result exceeds"), "{error}");

    // A bounded page for one projected column may populate the shared ID cache
    // above the full-result budget; the cached read_all path must reject it too.
    clear_result_cache();
    let page = ops::dupes::duplicate_rows_page(
        &store,
        AnalysisRequest {
            selection: payload(),
            page: AnalysisPage {
                offset: Some(0),
                limit: Some(1),
                page_columns: Some(vec![key.clone()]),
            },
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.total, rows);
    let cached = ops::dupes::duplicate_rows(&store, payload()).unwrap_err();
    assert!(cached.to_string().contains("Result exceeds"), "{cached}");
    clear_result_cache();
}

#[test]
fn non_paged_analysis_helpers_return_results_above_one_page_cap() {
    let _guard = common::serial();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("wide.csv");
    let extra_columns = 98;
    let rows = 1001;
    let column_count = extra_columns + 2;
    assert!(rows > 100_000 / (1 + column_count));

    let mut header = vec!["time".to_owned(), "key".to_owned()];
    header.extend((0..extra_columns).map(|index| format!("c{index}")));
    let mut csv = header.join(",");
    csv.push('\n');
    for row in 0..rows {
        csv.push_str(&format!("2025-01-01T00:00:00.{row:09}Z,same"));
        for _ in 0..extra_columns {
            csv.push_str(",x");
        }
        csv.push('\n');
    }
    fs::write(&source, csv).unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let id = common::import(&store, &source);
    let columns = common::column_ids(&store, id);
    let key = common::id(&columns, "key");
    let time = common::id(&columns, "time");

    let duplicates = ops::dupes::duplicate_rows(
        &store,
        DupesPayload {
            project_id: id,
            columns: vec![key],
            mode: DupeMode::Duplicates,
        },
    )
    .unwrap();
    assert_eq!(duplicates.offset, 0);
    assert_eq!(duplicates.total, rows);
    assert_eq!(duplicates.rows.len(), rows);
    assert_eq!(duplicates.rows.first().unwrap().row_index, 0);
    assert_eq!(duplicates.rows.last().unwrap().row_index, rows - 1);

    let neighbors = ops::surround::surrounding_rows(
        &store,
        SurroundingRowsPayload {
            project_id: id,
            row_index: 0,
            column: time,
            mode: SurroundMode::Neighbors,
            count: u64::MAX,
        },
    )
    .unwrap();
    assert_eq!(neighbors.offset, 0);
    assert_eq!(neighbors.total, rows);
    assert_eq!(neighbors.rows.len(), rows);
    assert_eq!(neighbors.rows.first().unwrap().row_index, 0);
    assert_eq!(neighbors.rows.last().unwrap().row_index, rows - 1);
}
