//! Persisted query scopes and bounded source-order search, including annotations.
use crate::common;
use std::{collections::HashMap, fs, sync::Arc};
use trivium_engine::ops::rows::QueryFilters;

use trivium_engine::{
    annotation::AnnotationPatch,
    condition::{Condition, Node, Op, TagCondition},
    import::csv::DEFAULT_BATCH_ROWS,
    jobs::{queue_job, request_cancel, JobContext, JobKind},
    ops::{
        self,
        bulk::BulkAnnotatePayload,
        export::ExportProjectPayload,
        rows::{
            clear_result_cache, locate_project_row, resolve_count, resolve_project_target,
            resolve_target, LocateRowPayload, QuerySpec,
        },
    },
    project_io::{
        last_column_read_projection, project_read_stats, read_project_dataframe,
        reset_project_read_counters, PROJECT_BATCH_ROWS,
    },
    storage::{load_flags, save_flags},
    store::ProjectsStore,
};
use uuid::Uuid;

struct Fixture {
    root: tempfile::TempDir,
    store: ProjectsStore,
    id: Uuid,
    columns: HashMap<String, String>,
}
impl Fixture {
    fn new(extension: &str, contents: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join(format!("input.{extension}"));
        fs::write(&source, contents).unwrap();
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let id = common::import(&store, &source);
        // Exercise a reopened saved project, rather than an all-column frame.
        drop(store);
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let columns = common::column_ids(&store, id);
        Self {
            root,
            store,
            id,
            columns,
        }
    }
    fn query(&self, spec: QuerySpec, offset: usize, limit: usize) -> Vec<usize> {
        common::page(&self.store, self.id, spec, offset, limit)
            .rows
            .into_iter()
            .map(|row| row.row_index)
            .collect()
    }
}

fn unscoped() -> Node {
    Node::Condition(Condition {
        column: String::new(),
        op: Op::Contains,
        values: vec!["powershell".into()],
        negated: false,
    })
}

#[test]
fn only_ambiguous_json_strings_need_a_type_read_for_exact_matches() {
    let _guard = common::serial();
    let fixture = Fixture::new(
        "jsonl",
        r#"{"v":"alice"}
{"v":"1"}
{"v":1}
{"v":null}
{}"#,
    );
    let column = &fixture.columns["/v"];
    for (op, values, exclude, expected) in [
        ("eq", vec!["alice"], false, vec![0]),
        ("eq", vec!["alice"], true, vec![1, 2, 3, 4]),
        ("eq", vec!["1"], false, vec![1]),
        ("in", vec!["alice", "alice"], false, vec![0]),
        ("in", vec!["alice", "1", "1"], false, vec![0, 1]),
        ("in", vec!["alice", "1"], true, vec![2, 3, 4]),
    ] {
        let spec = serde_json::from_value(serde_json::json!({
            "condition": {
                "kind": if exclude { "or" } else { "and" },
                "children": [
                    {"column":column, "op":"kind", "values":["string"], "negated":exclude},
                    {"column":column, "op":op, "values":values, "negated":exclude}
                ]
            }
        }))
        .unwrap();
        assert_eq!(fixture.query(spec, 0, 10), expected);
        assert_eq!(
            last_column_read_projection().len(),
            if values.contains(&"1") { 2 } else { 1 }
        );
    }
}

#[test]
fn compound_string_guards_follow_their_column_and_boolean_scope() {
    let _guard = common::serial();
    let fixture = Fixture::new(
        "jsonl",
        r#"{"user":"alice","zone":"east"}
{"user":"alice","zone":1}
{"user":"alice","zone":"1"}
{"user":"bob","zone":"east"}
{}"#,
    );
    let user = &fixture.columns["/user"];
    let zone = &fixture.columns["/zone"];
    for (exclude, value, expected) in [
        (false, "east", vec![0]),
        (true, "east", vec![1, 2, 3, 4]),
        (false, "1", vec![2]),
        (true, "1", vec![0, 1, 3, 4]),
    ] {
        let spec = serde_json::from_value(serde_json::json!({
            "condition": {
                "kind": if exclude { "or" } else { "and" },
                "children": [
                    {"column":zone, "op":"kind", "values":["string"], "negated":exclude},
                    {"column":user, "op":"eq", "values":["alice"], "negated":exclude},
                    {"column":zone, "op":"in", "values":[value,"absent",value], "negated":exclude},
                    {"column":user, "op":"kind", "values":["string"], "negated":exclude}
                ]
            }
        }))
        .unwrap();
        assert_eq!(fixture.query(spec, 0, 10), expected);
        assert_eq!(
            last_column_read_projection().len(),
            if value == "1" { 3 } else { 2 }
        );
    }
}

#[test]
fn persisted_unscoped_conditions_share_projection_for_query_export_bulk_and_locate() {
    let _guard = common::serial();
    for (extension, contents, id_name, command_name, host_name) in [
        ("csv", "id,host,command,extra\nr0,ws01,powershell,noise\nr1,powershell,cmd,noise\nr2,ws02,notepad,PowerShell -enc\nr3,ws03,net,noise\n", "id", "command", "host"),
        ("jsonl", "{\"id\":\"r0\",\"host\":\"ws01\",\"command\":\"powershell\",\"extra\":\"noise\"}\n{\"id\":\"r1\",\"host\":\"powershell\",\"command\":\"cmd\",\"extra\":\"noise\"}\n{\"id\":\"r2\",\"host\":\"ws02\",\"command\":\"notepad\",\"extra\":\"PowerShell -enc\"}\n{\"id\":\"r3\",\"host\":\"ws03\",\"command\":\"net\",\"extra\":\"noise\"}\n", "/id", "/command", "/host"),
    ] {
        let fixture = Fixture::new(extension, contents);
        let id_column = common::id(&fixture.columns, id_name);
        for (scope, expected) in [
            (None, vec![0, 1, 2]),
            (Some(vec![]), vec![0, 1, 2]),
            (Some(vec![common::id(&fixture.columns, command_name)]), vec![0]),
            (Some(vec![common::id(&fixture.columns, host_name)]), vec![1]),
        ] {
            for sorted in [false, true] {
                let mut expected = expected.clone();
                if sorted { expected.reverse(); }
                let spec = QuerySpec {
                    filters: QueryFilters {
                        condition: Some(unscoped()),
                        search_columns: scope.clone(),
                        ..Default::default()
                    },
                    sort_key: sorted.then(|| id_column.clone()),
                    sort_direction: Some("desc".into()),
                };
                clear_result_cache();
                assert_eq!(fixture.query(spec.clone(), 0, 20), expected, "{extension} {spec:?}");
                let projection = last_column_read_projection();
                if let Some(scope) = scope.as_ref().filter(|scope| !scope.is_empty()) {
                    assert!(scope.iter().all(|column| projection.contains(column)));
                    assert!(projection.iter().all(|column| scope.contains(column)
                        || (sorted && column == &id_column)), "{projection:?}");
                }
                // Each consumer must prepare its own cold persisted target.
                clear_result_cache();
                let destination = fixture.root.path().join("filtered.csv");
                ops::export::export_project(&fixture.store, ExportProjectPayload {
                    project_id: fixture.id, destination: destination.to_string_lossy().into_owned(),
                    scope: Some("filtered".into()), spec: spec.clone(), columns: Some(vec![id_column.clone()]),
                    row_indices: None, include_annotations: Some(false), allow_overwrite: true,
                }).unwrap();
                let mut reader = csv::Reader::from_path(&destination).unwrap();
                let values: Vec<String> = reader.records().map(|record| record.unwrap()[0].to_owned()).collect();
                assert_eq!(values, expected.iter().map(|row| format!("r{row}")).collect::<Vec<_>>());
                clear_result_cache();
                let preview = ops::bulk::bulk_preview(&fixture.store, BulkAnnotatePayload {
                    project_id: fixture.id, target: "filtered".into(), spec: spec.clone(), row_indices: None,
                    patch: AnnotationPatch { flag: Some("critical".into()), ..Default::default() },
                }).unwrap();
                assert_eq!(preview.count, expected.len());
                clear_result_cache();
                let stats = ops::stats::column_stats(&fixture.store, ops::stats::ColumnStatsPayload {
                    project_id: fixture.id, column: id_column.clone(), rare_max: 1, spec: spec.clone(),
                }).unwrap();
                assert_eq!(stats.unique, expected.len() as u64);
                assert_eq!(stats.top.iter().map(|entry| entry.value.clone()).collect::<std::collections::BTreeSet<_>>(),
                    expected.iter().map(|row| format!("r{row}")).collect());
                clear_result_cache();
                for row_index in 0..4 {
                    let located = locate_project_row(&fixture.store, LocateRowPayload {
                        project_id: fixture.id, row_index, spec: spec.clone(),
                    }).unwrap();
                    assert_eq!(located.position, expected.iter().position(|row| *row == row_index));
                }
            }
        }
    }
}

#[test]
fn streaming_search_matches_full_frame_across_batch_boundaries_and_annotation_revisions() {
    let _guard = common::serial();
    const ROWS: usize = DEFAULT_BATCH_ROWS + PROJECT_BATCH_ROWS + 13;
    let mut contents = String::from("id,cohort,unused\n");
    for row in 0..ROWS {
        contents.push_str(&format!(
            "r{row},{},unused-{row}-{}\n",
            if row % 3 == 0 { "keep" } else { "drop" },
            "x".repeat(80)
        ));
    }
    let fixture = Fixture::new("csv", &contents);
    for row in [
        0,
        PROJECT_BATCH_ROWS - 1,
        PROJECT_BATCH_ROWS,
        PROJECT_BATCH_ROWS + 1,
        PROJECT_BATCH_ROWS * 2,
        DEFAULT_BATCH_ROWS - 1,
        DEFAULT_BATCH_ROWS,
        DEFAULT_BATCH_ROWS + 1,
        ROWS - 1,
    ] {
        common::annotate(
            &fixture.store,
            fixture.id,
            row,
            AnnotationPatch {
                flag: Some(if row % 2 == 0 { "critical" } else { "safe" }.into()),
                tags: Some(vec!["review".into()]),
                bookmarked: Some(row % 2 == 0),
                ..Default::default()
            },
        )
        .unwrap();
    }
    // Many unrelated flags must not force a full scan for sparse bookmarks.
    let path = fixture.store.database_path(&fixture.id);
    let mut flags = load_flags(&path).unwrap();
    let mut safe = flags[&(PROJECT_BATCH_ROWS - 1)].clone();
    safe.tags.clear();
    flags.extend((1..ROWS / 16).map(|row| (row, safe.clone())));
    save_flags(&path, &flags).unwrap();
    let frame =
        read_project_dataframe(&fixture.store.project_dir(&fixture.id).join("data.parquet"))
            .unwrap();
    let all_columns = fixture.columns.values().cloned().collect::<Vec<_>>();
    let cohort = common::id(&fixture.columns, "cohort");
    let sorted = |search: Option<&str>, flag: &str| QuerySpec {
        filters: QueryFilters {
            search: search.map(str::to_owned),
            search_columns: Some(vec![cohort.clone()]),
            flag_filter: Some(flag.into()),
            bookmarked_only: Some(true),
            ..Default::default()
        },
        sort_key: Some(common::id(&fixture.columns, "id")),
        sort_direction: Some("desc".into()),
    };
    for spec in [
        QuerySpec {
            filters: QueryFilters {
                search: Some("@tag:review".into()),
                ..Default::default()
            },
            ..sorted(None, "all")
        },
        QuerySpec {
            filters: QueryFilters {
                search: Some("keep @tag:review".into()),
                search_columns: Some(vec![cohort.clone()]),
                ..Default::default()
            },
            ..sorted(None, "all")
        },
        sorted(None, "all"),
        sorted(Some("keep @tag:review"), "critical"),
        sorted(Some("keep"), "suspicious"),
        common::filtered(QueryFilters {
            search: Some("keep".into()),
            search_columns: Some(vec![cohort.clone()]),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            search: Some("keep @tag:review".into()),
            search_columns: Some(vec![cohort.clone()]),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            search: Some("keep|@tag:review".into()),
            search_columns: Some(vec![cohort.clone()]),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            search: Some("@tag:review".into()),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            search: Some("-@tag:review".into()),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            condition: Some(Node::Tag(TagCondition {
                tag: "review".into(),
                negated: true,
            })),
            flag_filter: Some("safe|none".into()),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            search: Some("@tag:REVIEW|other".into()),
            condition: Some(Node::Tag(TagCondition {
                tag: "REVIEW".into(),
                negated: true,
            })),
            flag_filter: Some("critical".into()),
            bookmarked_only: Some(true),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            flag_filter: Some("critical|none".into()),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            search: Some("keep".into()),
            search_columns: Some(vec![cohort.clone()]),
            flag_filter: Some("critical|none".into()),
            ..Default::default()
        }),
        common::filtered(QueryFilters {
            flag_filter: Some("critical".into()),
            bookmarked_only: Some(true),
            ..Default::default()
        }),
    ] {
        let reference =
            resolve_target(&frame, &spec, &all_columns, &flags, &JobContext::none()).unwrap();
        clear_result_cache();
        if spec.sort_key.is_some() && spec.filters.bookmarked_only.is_none() {
            let mut base = spec.clone();
            base.filters.search = None;
            resolve_project_target(&fixture.store, fixture.id, &base, &JobContext::none()).unwrap();
        }
        reset_project_read_counters();
        let target =
            resolve_project_target(&fixture.store, fixture.id, &spec, &JobContext::none()).unwrap();
        assert_eq!(&*target.ids, &reference.filtered, "{spec:?}");
        assert_eq!(
            target.annotated_filtered, reference.annotated_filtered,
            "{spec:?}"
        );
        assert_eq!(
            target.annotated_total, reference.annotated_total,
            "{spec:?}"
        );
        let reads = project_read_stats();
        assert!(reads.max_batch_rows <= PROJECT_BATCH_ROWS as u64);
        if spec.sort_key.is_some() || spec.filters.search.as_deref() == Some("keep @tag:review") {
            assert!(
                reads.decoded_rows < ROWS as u64 / 2,
                "sparse annotation filter scanned the source: {reads:?}"
            );
            if reference.filtered.is_empty() {
                assert_eq!(reads.decoded_rows, 0);
            }
        } else if spec.filters.search_columns.is_some() {
            assert_eq!(reads.decoded_rows, ROWS as u64);
            assert!(
                reads.decoded_row_groups >= 2,
                "fixture must cross Parquet row groups"
            );
            assert_eq!(last_column_read_projection(), vec![cohort.clone()]);
        } else {
            assert_eq!(reads.decoded_rows, 0, "metadata query read source rows");
        }
        let resolutions = resolve_count();
        for offset in [
            0,
            reference.filtered.len() / 2,
            reference.filtered.len().saturating_sub(7),
        ] {
            assert_eq!(
                fixture.query(spec.clone(), offset, 7),
                reference
                    .filtered
                    .iter()
                    .skip(offset)
                    .take(7)
                    .copied()
                    .collect::<Vec<_>>()
            );
        }
        let cached =
            resolve_project_target(&fixture.store, fixture.id, &spec, &JobContext::none()).unwrap();
        assert_eq!(target.ids, cached.ids);
        assert_eq!(
            resolve_count(),
            resolutions,
            "Repeated query rescanned {spec:?}"
        );
    }
    let spec = common::filtered(QueryFilters {
        search: Some("keep".into()),
        search_columns: Some(vec![cohort]),
        ..Default::default()
    });
    let before =
        resolve_project_target(&fixture.store, fixture.id, &spec, &JobContext::none()).unwrap();
    common::annotate(
        &fixture.store,
        fixture.id,
        PROJECT_BATCH_ROWS + 4,
        AnnotationPatch {
            flag: Some("critical".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let after =
        resolve_project_target(&fixture.store, fixture.id, &spec, &JobContext::none()).unwrap();
    assert!(Arc::ptr_eq(&before.ids, &after.ids));
    assert_eq!(after.annotated_filtered, before.annotated_filtered + 1);
}

#[test]
fn refining_a_dense_result_skips_the_excluded_group_and_preserves_interior_gaps() {
    let _guard = common::serial();
    let mut contents = String::from("action,scope\n");
    for row in 0..(DEFAULT_BATCH_ROWS + PROJECT_BATCH_ROWS) {
        let keep = row < DEFAULT_BATCH_ROWS && row != PROJECT_BATCH_ROWS;
        contents.push_str(if keep { "login,keep\n" } else { "login,omit\n" });
    }
    let fixture = Fixture::new("csv", &contents);
    let query = |text: &str| {
        let mut spec = QuerySpec::default();
        spec.filters.search = Some(text.into());
        resolve_project_target(&fixture.store, fixture.id, &spec, &JobContext::none())
            .unwrap()
            .ids
    };
    let initial = query("keep");
    assert_eq!(initial.len(), DEFAULT_BATCH_ROWS - 1);
    reset_project_read_counters();
    assert_eq!(query("keep login"), initial);
    assert_eq!(project_read_stats().decoded_rows, DEFAULT_BATCH_ROWS as u64);
}

#[test]
fn sorted_search_streams_keys_and_refines_in_display_order_across_batches() {
    let _guard = common::serial();
    const ROWS: usize = DEFAULT_BATCH_ROWS + PROJECT_BATCH_ROWS + 7;
    let mut contents = String::from("rank,command,status,unused\n");
    for row in 0..ROWS {
        let (rank, command, status) = match row {
            1 => ("9007199254740993.1", "match", "keep"),
            PROJECT_BATCH_ROWS => ("9007199254740993.2", "match", "drop"),
            DEFAULT_BATCH_ROWS => ("zebra", "match", "keep"),
            _ if row == ROWS - 1 => ("9007199254740993.10", "match", "keep"),
            _ => ("0", "skip", "drop"),
        };
        contents.push_str(&format!("{rank},{command},{status},noise-{row}\n"));
    }
    let fixture = Fixture::new("csv", &contents);
    let command = common::id(&fixture.columns, "command");
    let rank = common::id(&fixture.columns, "rank");
    let status = common::id(&fixture.columns, "status");
    let mut spec = QuerySpec {
        filters: QueryFilters {
            search: Some("match".into()),
            search_columns: Some(vec![command.clone()]),
            ..Default::default()
        },
        sort_key: Some(rank.clone()),
        sort_direction: Some("desc".into()),
    };
    let resolve = |spec: &QuerySpec, job: &JobContext| {
        resolve_project_target(&fixture.store, fixture.id, spec, job)
    };
    // Cancel after the final batch and before publishing the permutation.
    let guard = queue_job(JobKind::Query, Some(fixture.id)).unwrap();
    let context = JobContext::with_job(
        guard,
        Some(Arc::new(|progress| {
            if progress.done == ROWS as u64 {
                request_cancel(progress.id);
            }
        })),
    );
    let error = resolve(&spec, &context)
        .err()
        .expect("sorted scan was not cancelled");
    assert_eq!(error.to_string(), "Cancelled.");
    drop(context);

    reset_project_read_counters();
    let result = resolve(&spec, &JobContext::none()).unwrap();
    assert_eq!(
        result.ids.as_slice(),
        [DEFAULT_BATCH_ROWS, PROJECT_BATCH_ROWS, 1, ROWS - 1]
    );
    assert_eq!(last_column_read_projection(), [command.clone(), rank]);
    let stats = project_read_stats();
    assert_eq!(stats.decoded_rows, ROWS as u64);
    assert!(stats.max_batch_rows <= PROJECT_BATCH_ROWS as u64);

    clear_result_cache();
    let mut all = spec.clone();
    all.filters.search = None;
    resolve(&all, &JobContext::none()).unwrap();
    reset_project_read_counters();
    assert_eq!(resolve(&spec, &JobContext::none()).unwrap().ids, result.ids);
    assert_eq!(last_column_read_projection(), [command]);

    spec.filters.condition = Some(Node::Condition(Condition {
        column: status.clone(),
        op: Op::Eq,
        values: vec!["keep".into()],
        negated: false,
    }));
    reset_project_read_counters();
    let refined = resolve(&spec, &JobContext::none()).unwrap();
    assert_eq!(last_column_read_projection(), [status]);
    assert_eq!(refined.ids.as_slice(), [DEFAULT_BATCH_ROWS, 1, ROWS - 1]);
    clear_result_cache();
    assert_eq!(
        resolve(&spec, &JobContext::none()).unwrap().ids,
        refined.ids
    );
}

#[test]
fn cancellation_after_decoding_never_publishes_a_partial_streamed_result() {
    let _guard = common::serial();
    const ROWS: usize = PROJECT_BATCH_ROWS * 4;
    let mut contents = String::from("id,message\n");
    for row in 0..ROWS {
        contents.push_str(&format!("r{row},keep {}\n", "x".repeat(512)));
    }
    let fixture = Fixture::new("csv", &contents);
    let spec = common::filtered(QueryFilters {
        search: Some("keep".into()),
        ..Default::default()
    });
    clear_result_cache();
    reset_project_read_counters();
    let guard = queue_job(JobKind::Query, Some(fixture.id)).unwrap();
    let job_id = guard.id();
    let context = JobContext::with_job(guard, None);
    let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let monitor_finished = finished.clone();
    let cancel = std::thread::spawn(move || {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !monitor_finished.load(std::sync::atomic::Ordering::Acquire)
            && std::time::Instant::now() < deadline
        {
            if project_read_stats().decoded_rows > 0 {
                return request_cancel(job_id);
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        false
    });
    let outcome = resolve_project_target(&fixture.store, fixture.id, &spec, &context);
    finished.store(true, std::sync::atomic::Ordering::Release);
    assert!(
        cancel.join().unwrap(),
        "query finished before cancellation after first decoded batch"
    );
    let error = match outcome {
        Ok(_) => panic!("cancelled scan returned a result"),
        Err(error) => error,
    };
    assert_eq!(error.to_string(), "Cancelled.");
    assert!(
        project_read_stats().decoded_rows > 0,
        "cancelled before reading the batch"
    );
    assert!(
        project_read_stats().decoded_rows < ROWS as u64,
        "cancellation did not stop the scan early"
    );
    drop(context);
    reset_project_read_counters();
    let target =
        resolve_project_target(&fixture.store, fixture.id, &spec, &JobContext::none()).unwrap();
    assert_eq!(&*target.ids, &(0..ROWS).collect::<Vec<_>>());
    assert_eq!(
        project_read_stats().decoded_rows,
        ROWS as u64,
        "cancelled result entered the cache"
    );
}

#[test]
fn page_responses_report_the_annotation_snapshot_revision_on_all_query_paths() {
    let _guard = common::serial();
    let fixture = Fixture::new("csv", "id,message\nr0,keep\nr1,drop\nr2,keep\n");
    let query = |spec: QuerySpec| common::page(&fixture.store, fixture.id, spec, 0, 20);
    let update = |row_index: usize, flag: &str, memo: &str| {
        common::annotate(
            &fixture.store,
            fixture.id,
            row_index,
            AnnotationPatch {
                flag: Some(flag.into()),
                memo: Some(Some(memo.into())),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let initial = query(QuerySpec::default());
    assert_eq!(
        initial.annotation_revision,
        trivium_engine::storage::project_revision(&fixture.store.project_dir(&fixture.id)).unwrap()
    );
    let first = update(0, "critical", "first");
    let unfiltered = query(QuerySpec::default());
    assert_eq!(unfiltered.annotation_revision, first.revision);
    assert_eq!(unfiltered.rows[0].flag, "critical");
    assert_eq!(
        (unfiltered.annotated_total, unfiltered.annotated_filtered),
        (1, 1)
    );

    let spec = common::filtered(QueryFilters {
        search: Some("keep".into()),
        ..Default::default()
    });
    clear_result_cache();
    let cold = query(spec.clone());
    let cached = query(spec.clone());
    assert_eq!(cold.annotation_revision, first.revision);
    assert_eq!(cached.annotation_revision, first.revision);
    assert_eq!(
        cold.rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>(),
        vec![0, 2]
    );

    // A second writer changes the annotation after the data-only IDs cached.
    // The returned revision must describe the updated rows and their counts.
    let second = update(0, "safe", "second");
    for response in [query(spec.clone()), query(spec.clone())] {
        assert_eq!(response.annotation_revision, second.revision);
        assert_eq!(response.rows[0].flag, "safe");
        assert_eq!(response.rows[0].memo.as_deref(), Some("second"));
        assert_eq!(
            (response.annotated_total, response.annotated_filtered),
            (1, 1)
        );
    }
    let third = update(1, "critical", "outside results");
    for response in [query(spec.clone()), query(spec)] {
        assert_eq!(response.annotation_revision, third.revision);
        assert_eq!(
            (response.annotated_total, response.annotated_filtered),
            (2, 1)
        );
    }
}
