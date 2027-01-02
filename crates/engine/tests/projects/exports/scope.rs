//! T23: export scopes, annotation columns, and atomic destination handling.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::export::set_export_after_write_hook;

use uuid::Uuid;

use trivium_engine::jobs::{queue_job, request_cancel, JobContext, JobKind};
use trivium_engine::ops::export::{
    export_project, export_project_with_job, ExportProjectPayload, ExportResult,
};
use trivium_engine::ops::projects::{self, CreateProjectPayload};
use trivium_engine::ops::rows::{QueryFilters, QuerySpec};
use trivium_engine::store::ProjectsStore;

use crate::common::{self, column_index, read_csv};

static EXPORT_HOOK_LOCK: Mutex<()> = Mutex::new(());

struct AfterWriteHook;
impl AfterWriteHook {
    fn set(hook: impl FnMut(&Path) + Send + 'static) -> Self {
        set_export_after_write_hook(Some(Box::new(hook)));
        Self
    }
}
impl Drop for AfterWriteHook {
    fn drop(&mut self) {
        set_export_after_write_hook(None);
    }
}

fn export_workspaces(root: &Path) -> Vec<PathBuf> {
    fs::read_dir(root)
        .expect("failed to list root")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(".trivium-export-"))
        })
        .collect()
}

fn create(store: &ProjectsStore, root: &Path) -> Uuid {
    let path = root.join("events.csv");
    let text = "id,msg\n\
                0,alpha\n\
                1,beta\n\
                2,alpha\n\
                3,gamma\n\
                4,alpha\n";
    fs::write(&path, text).expect("failed to write fixture");
    common::import(store, &path)
}

fn search_spec(id_column: String) -> QuerySpec {
    QuerySpec {
        filters: QueryFilters {
            search: Some("alpha".to_string()),
            ..Default::default()
        },
        sort_key: Some(id_column),
        sort_direction: Some("desc".to_string()),
    }
}

fn export_rows(store: &ProjectsStore, payload: ExportProjectPayload) -> ExportResult {
    export_project(store, payload).expect("export failed")
}

#[test]
fn selected_scope_uses_query_order_and_drops_duplicates() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    let ids = common::column_ids(&store, id);
    let id_column = common::id(&ids, "id");

    let query = common::query(&store, id, search_spec(id_column.clone()));
    assert_eq!(common::row_ids(&query), vec![4, 2, 0]);

    let destination = root.join("selected.csv");
    let result = export_rows(
        &store,
        ExportProjectPayload {
            scope: Some("selected".to_string()),
            spec: search_spec(id_column.clone()),
            columns: Some(vec![id_column]),
            row_indices: Some(vec![2, 0, 2]),
            ..common::export_payload(id, &destination)
        },
    );
    let (headers, exported) = read_csv(&destination);
    let index = column_index(&headers, "id");
    let exported_ids: Vec<&str> = exported.iter().map(|row| row[index].as_str()).collect();
    assert_eq!(exported_ids, vec!["2", "0"]);
    assert_eq!(result.rows, 2);
}

#[test]
fn local_swaps_stream_in_display_order_but_scattered_rows_still_use_sorted_runs() {
    use std::fmt::Write;
    use trivium_engine::project_io::PROJECT_BATCH_ROWS;

    let _lock = EXPORT_HOOK_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = root.join("events.csv");
    let n = PROJECT_BATCH_ROWS;
    let mut csv = String::from("id,local,scattered\n");
    for id in 0..2 * n {
        // The first batch still starts at 0 and ends at n - 1 after this swap.
        let local = if id == 1 || id == 2 { 3 - id } else { id };
        let scattered = 2 * (id % n) + id / n;
        writeln!(csv, "{id},{local},{scattered}").unwrap();
    }
    fs::write(&path, csv).unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    common::annotate(
        &store,
        id,
        1,
        common::annotation_patch(None, Some(Some("swapped")), None, None),
    )
    .unwrap();
    for (key, external) in [("local", false), ("scattered", true)] {
        let destination = root.join(format!("{key}.csv"));
        let target = destination.clone();
        let _hook = AfterWriteHook::set(move |path| {
            if path == target {
                let workspaces = export_workspaces(path.parent().unwrap());
                assert_eq!(workspaces[0].join("records").exists(), external);
            }
        });
        export_rows(
            &store,
            ExportProjectPayload {
                spec: QuerySpec {
                    sort_key: Some(common::id(&ids, key)),
                    ..Default::default()
                },
                ..common::export_payload(id, &destination)
            },
        );
        let (headers, rows) = read_csv(&destination);
        let rank = column_index(&headers, key);
        let memo = column_index(&headers, "trivium-memo");
        let source = column_index(&headers, "id");
        assert_eq!(rows.len(), 2 * n);
        for (position, row) in rows.iter().enumerate() {
            assert_eq!(row[rank], position.to_string());
            assert_eq!(row[memo], if row[source] == "1" { "swapped" } else { "" });
        }
    }
}

#[test]
fn sorted_export_keeps_large_notes_aligned_across_annotation_batches() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    // The first two rows in descending order exhaust the annotation batch budget.
    for row_index in [4, 2] {
        common::annotate(
            &store,
            id,
            row_index,
            AnnotationPatch {
                memo: Some(Some(row_index.to_string().repeat(4 * 1024 * 1024))),
                ..Default::default()
            },
        )
        .unwrap();
    }
    let destination = root.join("notes.csv");
    let ids = common::column_ids(&store, id);
    export_rows(
        &store,
        ExportProjectPayload {
            spec: search_spec(common::id(&ids, "id")),
            ..common::export_payload(id, &destination)
        },
    );
    let (headers, rows) = read_csv(&destination);
    let id = column_index(&headers, "id");
    let memo = column_index(&headers, "trivium-memo");
    assert_eq!(rows.len(), 3);
    for (row, expected) in rows.iter().zip(["4", "2", "0"]) {
        assert_eq!(row[id], expected);
        let len = if expected == "0" { 0 } else { 4 * 1024 * 1024 };
        assert_eq!(row[memo].len(), len);
        assert!(row[memo].bytes().all(|b| b == expected.as_bytes()[0]));
    }
}

#[test]
fn explicit_row_ids_cannot_widen_an_export() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().into()).unwrap();
    let id = create(&store, root.path());
    let destination = root.path().join("selection.csv");
    fs::write(&destination, b"previous export").unwrap();
    let wire = serde_json::json!({
        "projectId": id, "destination": destination, "allowOverwrite": true,
        "search": "alpha", "rowIndices": [2]
    });
    let run = |params| export_project(&store, serde_json::from_value(params).unwrap());
    for scope in [None, Some("filtered"), Some("all")] {
        for rows in [vec![2], vec![]] {
            let mut params = wire.clone();
            if let Some(scope) = scope {
                params["scope"] = scope.into();
            }
            params["rowIndices"] = rows.into();
            let error = run(params).unwrap_err().to_string();
            assert!(
                error.contains("scope") && error.contains("selected"),
                "{error}"
            );
            assert_eq!(fs::read(&destination).unwrap(), b"previous export");
        }
    }
    for (scope, expected) in [("selected", 1), ("filteredExcept", 2)] {
        let mut params = wire.clone();
        params["scope"] = scope.into();
        assert_eq!(run(params).unwrap().rows, expected);
    }
}

#[test]
fn unfiltered_export_applies_exclusions_and_rejects_stale_ids() {
    let (directory, store) = common::workspace();
    let id = create(&store, directory.path());
    let destination = directory.path().join("excluded.csv");
    // An excluded annotation must never be decoded, even during a full source scan.
    rusqlite::Connection::open(store.database_path(&id))
        .unwrap()
        .execute(
            "INSERT INTO annotations (row_id, entry, flagged) VALUES (1, 'invalid', 0)",
            [],
        )
        .unwrap();
    let export = |excluded: &[usize]| {
        let params = serde_json::json!({
            "projectId": id, "destination": destination, "allowOverwrite": true,
            "scope": "filteredExcept", "rowIndices": excluded
        });
        export_project(&store, serde_json::from_value(params).unwrap())
    };
    for (exclude, expected) in [
        (vec![4, 1, 1], vec!["0", "2", "3"]),
        (vec![3, 1, 4, 0], vec!["2"]),
        (vec![0, 1, 2, 3, 4], vec![]),
    ] {
        assert_eq!(export(&exclude).unwrap().rows, expected.len());
        let (headers, data) = read_csv(&destination);
        let index = column_index(&headers, "id");
        assert_eq!(
            data.iter()
                .map(|row| row[index].as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
    let previous = fs::read(&destination).unwrap();
    assert!(matches!(
        export(&[5]),
        Err(trivium_engine::error::AppError::StaleResult(_))
    ));
    assert_eq!(fs::read(destination).unwrap(), previous);
}

#[test]
fn duplicate_output_column_ids_fail_even_when_no_rows_match() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().into()).unwrap();
    let id = create(&store, root.path());
    let column = common::id(&common::column_ids(&store, id), "msg");
    let destination = root.path().join("previous.csv");
    fs::write(&destination, b"previous export").unwrap();
    for search in ["alpha", "no-match"] {
        let params = serde_json::json!({
            "projectId": id, "destination": destination, "allowOverwrite": true,
            "search": search, "columns": [column, column]
        });
        let error = export_project(&store, serde_json::from_value(params).unwrap())
            .unwrap_err()
            .to_string();
        assert!(error.contains("Duplicate export column"), "{error}");
        assert_eq!(fs::read(&destination).unwrap(), b"previous export");
    }
}

#[test]
fn selected_scope_rejects_rows_outside_the_applied_result() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    let ids = common::column_ids(&store, id);
    let id_column = common::id(&ids, "id");
    let destination = root.join("outside.csv");

    let error = export_project(
        &store,
        ExportProjectPayload {
            scope: Some("selected".to_string()),
            spec: search_spec(id_column),
            // Row 1 is "beta" and is not in the "alpha" result.
            row_indices: Some(vec![0, 1]),
            ..common::export_payload(id, &destination)
        },
    )
    .expect_err("a selection outside the applied result must fail");
    assert!(
        error
            .to_string()
            .contains("no longer in the current result"),
        "unexpected error: {error}"
    );
    assert!(!destination.exists(), "no partial export may be written");
}

#[test]
fn empty_selection_is_an_error_and_never_falls_back() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);

    for row_indices in [Some(Vec::new()), None] {
        let destination = root.join("no-selection.csv");
        let error = export_project(
            &store,
            ExportProjectPayload {
                scope: Some("selected".to_string()),
                row_indices,
                ..common::export_payload(id, &destination)
            },
        )
        .expect_err("empty selection must not export all rows");
        assert!(
            error
                .to_string()
                .contains("Selected export requires row indices")
                || error.to_string().contains("Select at least one row"),
            "unexpected error: {error}"
        );
        assert!(!destination.exists(), "no file may be written");
    }
}

#[test]
fn filtered_scope_matches_query_row_ids_order_and_count() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    let ids = common::column_ids(&store, id);
    let id_column = common::id(&ids, "id");

    let query = common::query(&store, id, search_spec(id_column.clone()));
    let expected: Vec<String> = query
        .rows
        .iter()
        .map(|row| row.row_index.to_string())
        .collect();

    let destination = root.join("filtered.csv");
    let result = export_rows(
        &store,
        ExportProjectPayload {
            scope: Some("filtered".to_string()),
            spec: search_spec(id_column.clone()),
            columns: Some(vec![id_column]),
            ..common::export_payload(id, &destination)
        },
    );
    let (headers, exported) = read_csv(&destination);
    let index = column_index(&headers, "id");
    let exported_ids: Vec<String> = exported.iter().map(|row| row[index].clone()).collect();
    assert_eq!(exported_ids, expected);
    assert_eq!(result.rows, query.total_filtered_rows);
    assert_eq!(exported.len(), query.total_filtered_rows);
}

#[test]
fn annotation_columns_are_independent_and_optional() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    common::annotate(
        &store,
        id,
        0,
        AnnotationPatch {
            flag: Some("safe".to_string()),
            memo: Some(Some("note".to_string())),
            tags: Some(vec!["alpha".to_string(), "beta".to_string()]),
            bookmarked: Some(true),
            ..Default::default()
        },
    )
    .expect("annotation failed");

    let without = root.join("without-annotations.csv");
    export_rows(
        &store,
        ExportProjectPayload {
            scope: Some("all".to_string()),
            include_annotations: Some(false),
            ..common::export_payload(id, &without)
        },
    );
    let (headers, _) = read_csv(&without);
    assert!(
        headers.iter().all(|header| !header.starts_with("trivium-")),
        "include_annotations=false must not add trivium columns: {headers:?}"
    );

    let with = root.join("with-annotations.csv");
    export_rows(
        &store,
        ExportProjectPayload {
            scope: Some("all".to_string()),
            include_annotations: Some(true),
            ..common::export_payload(id, &with)
        },
    );
    let (headers, exported) = read_csv(&with);
    let memo = column_index(&headers, "trivium-memo");
    let tags = column_index(&headers, "trivium-tags-json");
    let bookmarked = column_index(&headers, "trivium-bookmarked");
    assert_eq!(
        exported[0][memo], "note",
        "tags must not be copied into the memo"
    );
    assert_eq!(exported[0][tags], r#"["alpha","beta"]"#);
    assert_eq!(exported[0][bookmarked], "1");
    assert_eq!(exported[1][tags], "[]");
    assert_eq!(exported[1][bookmarked], "0");
}

#[test]
fn data_column_with_trivium_name_renames_the_annotation_column() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = root.join("collision.csv");
    let text = "id,msg,trivium-tags-json\n\
                0,alpha,source-a\n\
                1,beta,source-b\n";
    fs::write(&path, text).expect("failed to write fixture");
    let id = common::import(&store, &path);
    common::annotate(
        &store,
        id,
        0,
        AnnotationPatch {
            tags: Some(vec!["user-tag".to_string()]),
            ..Default::default()
        },
    )
    .expect("annotation failed");

    let destination = root.join("collision-export.csv");
    let result = export_rows(
        &store,
        ExportProjectPayload {
            scope: Some("all".to_string()),
            include_annotations: Some(true),
            ..common::export_payload(id, &destination)
        },
    );
    let (headers, exported) = read_csv(&destination);
    let source = column_index(&headers, "trivium-tags-json");
    let added = column_index(&headers, "trivium-tags-json_2");
    assert_eq!(exported[0][source], "source-a", "source data must survive");
    assert_eq!(
        exported[0][added], r#"["user-tag"]"#,
        "annotation uses the alias"
    );
    assert!(
        result
            .warnings
            .iter()
            .any(|warning| warning.contains("trivium-tags-json_2")),
        "the alias mapping must be reported: {:?}",
        result.warnings
    );
}

#[test]
fn destination_equal_to_source_evidence_is_always_rejected() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = root.join("events.csv");
    let id = create(&store, root);
    let before = fs::read_to_string(&path).expect("failed to read source");

    for allow_overwrite in [false, true] {
        let error = export_project(
            &store,
            ExportProjectPayload {
                allow_overwrite,
                scope: Some("all".to_string()),
                ..common::export_payload(id, &path)
            },
        )
        .expect_err("replacing the source is never allowed");
        assert!(
            error.to_string().contains("original evidence file"),
            "unexpected error: {error}"
        );
        assert_eq!(
            fs::read_to_string(&path).expect("failed to read source"),
            before,
            "the evidence file must not be modified"
        );
    }
}

#[test]
fn export_and_diff_check_overwrite_consent_before_processing_rows() {
    use trivium_engine::{
        error::AppError,
        ops::diff::{diff_projects_with_job, DiffProjectsPayload},
    };

    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    let key = common::id(&common::column_ids(&store, id), "id");
    let destination = root.join("existing.csv");
    for diff in [false, true] {
        for allow_overwrite in [false, true] {
            fs::write(&destination, b"previous output").unwrap();
            let target = destination.clone();
            let job = JobContext::with_job(
                queue_job(JobKind::Export, Some(id)).unwrap(),
                Some(Arc::new(move |progress| {
                    if matches!(
                        progress.message.as_deref(),
                        Some("Evaluating query rows" | "Comparing project keys")
                    ) {
                        fs::write(&target, b"edited while processing").unwrap();
                    }
                })),
            );
            let error = if diff {
                diff_projects_with_job(
                    &store,
                    DiffProjectsPayload {
                        project_id_a: id,
                        project_id_b: id,
                        key_columns: vec![key.clone()],
                        destination: Some(destination.to_string_lossy().into_owned()),
                        allow_overwrite,
                    },
                    &job,
                )
                .unwrap_err()
            } else {
                export_project_with_job(
                    &store,
                    ExportProjectPayload {
                        spec: search_spec(key.clone()),
                        allow_overwrite,
                        ..common::export_payload(id, &destination)
                    },
                    &job,
                )
                .unwrap_err()
            };
            if allow_overwrite {
                assert!(error.to_string().contains("output changed"), "{error}");
                assert_eq!(fs::read(&destination).unwrap(), b"edited while processing");
            } else {
                assert!(matches!(error, AppError::OverwriteRequired(_)), "{error}");
                assert_eq!(fs::read(&destination).unwrap(), b"previous output");
            }
            assert!(export_workspaces(root).is_empty());
        }
    }
}

#[test]
fn failed_finalize_keeps_the_existing_destination_and_removes_the_export_workspace() {
    let _lock = EXPORT_HOOK_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);

    let destination = root.join("output.csv");
    let hook_destination = destination.clone();
    let observed = Arc::new(AtomicBool::new(false));
    let hook_observed = Arc::clone(&observed);
    let _hook = AfterWriteHook::set(move |path| {
        if path != hook_destination {
            return;
        }
        let workspaces = export_workspaces(path.parent().expect("destination parent"));
        assert_eq!(
            workspaces.len(),
            1,
            "the export workspace must exist before publication"
        );
        assert!(workspaces[0].is_dir());
        hook_observed.store(true, Ordering::SeqCst);
        fs::write(path, b"concurrent output").expect("failed to create concurrent destination");
    });

    let error = export_project(
        &store,
        ExportProjectPayload {
            scope: Some("all".to_string()),
            ..common::export_payload(id, &destination)
        },
    )
    .expect_err("a destination created during writing requires confirmation");
    drop(_hook);
    assert!(
        observed.load(Ordering::SeqCst),
        "the export must reach publication with its workspace created"
    );
    assert!(
        error
            .to_string()
            .starts_with("Overwrite confirmation required:"),
        "unexpected finalize error: {error}"
    );
    assert_eq!(
        fs::read(&destination).expect("concurrent destination missing"),
        b"concurrent output",
        "the existing destination must not be broken"
    );
    assert!(
        export_workspaces(root).is_empty(),
        "export workspace left behind: {:?}",
        export_workspaces(root)
    );
}

#[test]
fn late_cancellation_or_source_change_preserves_the_destination() {
    let _lock = EXPORT_HOOK_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    let destination = root.join("existing.csv");
    fs::write(&destination, b"existing").unwrap();

    for cancel in [true, false] {
        let guard = queue_job(JobKind::Export, Some(id)).unwrap();
        let job_id = guard.id();
        let job = JobContext::with_job(guard, None);
        let hook_destination = destination.clone();
        let source = store.project_dir(&id).join("data.parquet");
        let _hook = AfterWriteHook::set(move |path| {
            if path != hook_destination {
                return;
            }
            if cancel {
                assert!(request_cancel(job_id));
            } else {
                fs::write(&source, b"changed during export").unwrap();
            }
        });
        let error = export_project_with_job(
            &store,
            ExportProjectPayload {
                allow_overwrite: true,
                scope: Some("all".into()),
                ..common::export_payload(id, &destination)
            },
            &job,
        )
        .unwrap_err();
        if cancel {
            assert_eq!(error.to_string(), "Cancelled.");
        } else {
            assert!(
                matches!(error, trivium_engine::error::AppError::Conflict(_)),
                "{error}"
            );
        }
        assert_eq!(fs::read(&destination).unwrap(), b"existing");
        assert!(export_workspaces(root).is_empty());
    }
}

#[test]
fn diff_rechecks_both_inputs_before_replacing_the_destination() {
    use trivium_engine::ops::diff::{diff_projects, DiffProjectsPayload};

    let _lock = EXPORT_HOOK_LOCK
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let (directory, store) = common::workspace();
    let root = directory.path();
    let first = create(&store, root);
    let second = common::import(&store, &root.join("events.csv"));
    let key = common::id(&common::column_ids(&store, first), "id");
    let destination = root.join("existing.csv");
    fs::write(&destination, b"existing").unwrap();
    for id in [first, second] {
        let target = destination.clone();
        let source = store.project_dir(&id).join("data.parquet");
        let replacement = root.join("replacement.parquet");
        fs::copy(&source, &replacement).unwrap();
        let _hook = AfterWriteHook::set(move |path| {
            if path == target {
                fs::rename(&replacement, &source).unwrap();
            }
        });
        let result = diff_projects(
            &store,
            DiffProjectsPayload {
                project_id_a: first,
                project_id_b: second,
                key_columns: vec![key.clone()],
                destination: Some(destination.to_string_lossy().into_owned()),
                allow_overwrite: true,
            },
        );
        assert!(
            matches!(result, Err(trivium_engine::error::AppError::Conflict(_))),
            "{result:?}"
        );
        assert_eq!(fs::read(&destination).unwrap(), b"existing");
        assert!(export_workspaces(root).is_empty());
    }
}

#[test]
fn export_then_restore_roundtrips_tags_bookmark_and_memo() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let id = create(&store, root);
    common::annotate(
        &store,
        id,
        1,
        AnnotationPatch {
            flag: Some("critical".to_string()),
            memo: Some(Some("triage".to_string())),
            tags: Some(vec!["host".to_string(), "triage".to_string()]),
            bookmarked: Some(true),
            ..Default::default()
        },
    )
    .expect("annotation failed");

    let destination = root.join("roundtrip.csv");
    export_rows(
        &store,
        ExportProjectPayload {
            scope: Some("all".to_string()),
            include_annotations: Some(true),
            ..common::export_payload(id, &destination)
        },
    );

    let reimported = projects::create_project(
        &store,
        CreateProjectPayload {
            restore_annotations: Some(true),
            ..common::import_payload(&destination)
        },
    )
    .expect("reimport failed");
    let row = common::query(&store, reimported.meta.id, QuerySpec::default())
        .rows
        .into_iter()
        .find(|row| row.row_index == 1)
        .expect("row missing");
    assert_eq!(row.flag, "critical");
    assert_eq!(row.memo.as_deref(), Some("triage"));
    assert_eq!(row.tags, vec!["host".to_string(), "triage".to_string()]);
    assert!(row.bookmarked);
}
