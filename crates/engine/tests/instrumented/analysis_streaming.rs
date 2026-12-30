//! Scope parity and actual projected decoding through the public engine APIs.
use crate::common;
use std::collections::HashMap;
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::{
    jobs::JobContext,
    ops::{
        self,
        export::ExportProjectPayload,
        histogram::HistogramPayload,
        rows::{QueryFilters, QuerySpec, ResultRequest},
        stats::ColumnStatsPayload,
    },
    project_io::{
        project_full_reads, project_page_reads, project_read_stats, reset_project_read_counters,
        reset_project_read_stats, PROJECT_BATCH_ROWS,
    },
    storage::{load_flags, save_flags},
    store::ProjectsStore,
};

#[test]
fn invalid_output_columns_fail_before_resolving_filtered_rows() {
    use serde_json::{from_value, json};
    use trivium_engine::{
        error::AppError,
        ops::rows::{reset_resolve_count, resolve_count},
    };

    let _guard = common::serial();
    let (root, store) = common::workspace();
    let path = root.path().join("events.csv");
    std::fs::write(&path, "event\nlogin\n").unwrap();
    let id = common::import(&store, &path);
    let job = JobContext::none();
    let column = json!({"projectId":id, "search":"login", "column":"missing"});
    let group = json!({"projectId":id, "search":"login", "groupColumns":["missing"]});
    let compare = json!({"projectId":id, "search":"login", "scope":"selected",
        "rowIndices":[0], "ignoredColumns":["missing"]});
    let extract = json!({"projectId":id, "search":"login", "columns":["missing"],
        "format":{"id":"word","name":"Word","pattern":"[a-z]+"}});
    let dest = root.path().join("export.csv");
    let export =
        json!({"projectId":id, "search":"login", "columns":["missing"], "destination":dest});

    reset_resolve_count();
    let errors = [
        ops::stats::column_stats(&store, from_value(column.clone()).unwrap()).err(),
        ops::histogram::histogram(&store, from_value(column.clone()).unwrap()).err(),
        ops::time::time_analysis(&store, from_value(column).unwrap()).err(),
        ops::group::group_tree(&store, from_value(group).unwrap()).err(),
        ops::cell::get_comparison_rows(&store, from_value(compare).unwrap(), &job).err(),
        ops::extract::extract_values(&store, from_value(extract).unwrap(), &job).err(),
        ops::export::export_project(&store, from_value(export).unwrap()).err(),
    ];
    for error in errors {
        assert!(matches!(error, Some(AppError::NotFound(_))), "{error:?}");
    }
    assert_eq!(resolve_count(), 0);
    assert!(!dest.exists());
}

#[test]
fn analyses_and_sorted_export_share_cached_scope_and_decode_only_requested_columns() {
    let _guard = common::serial();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    let mut csv = csv::Writer::from_path(&path).unwrap();
    csv.write_record(["id", "cohort", "rank", "ts", "unused"])
        .unwrap();
    const ROWS: usize = 20001;
    // Interleave forward and reverse runs so selecting even rows restores a monotone order.
    let rank_for = |row: usize| {
        if row.is_multiple_of(2) {
            row
        } else {
            ROWS + 1 - row
        }
    };
    for row in 0..ROWS {
        let rank = rank_for(row);
        csv.write_record([
            format!("row-{row}"),
            if row % 3 == 0 {
                "keep".into()
            } else {
                "drop".into()
            },
            format!("{rank:05}"),
            format!(
                "2024-01-{:02}T00:{:02}:{:02}.{:09}",
                if row % 20 == 0 { 21 } else { 1 },
                (row / 60) % 60,
                row % 60,
                row
            ),
            format!("irrelevant-{}-{}", row, "wide".repeat(200)),
        ])
        .unwrap();
    }
    csv.flush().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    for row in [3, 9999, 19998] {
        common::annotate(
            &store,
            id,
            row,
            AnnotationPatch {
                flag: Some("critical".into()),
                memo: Some(Some(format!("memo {row}\n\"quoted\""))),
                ..Default::default()
            },
        )
        .unwrap();
    }
    // Include enough unrelated bookmarks to exercise dense annotation exports.
    let db = store.database_path(&id);
    let mut flags = load_flags(&db).unwrap();
    let bookmark = trivium_engine::models::FlagEntry {
        bookmarked: true,
        flag: String::new(),
        memo: None,
        tags: Vec::new(),
    };
    flags.extend((1..ROWS).step_by(6).map(|id| (id, bookmark.clone())));
    save_flags(&db, &flags).unwrap();
    let spec = QuerySpec {
        filters: QueryFilters {
            search: Some("keep".into()),
            search_columns: Some(vec![common::id(&ids, "cohort")]),
            ..Default::default()
        },
        sort_key: Some(common::id(&ids, "rank")),
        sort_direction: Some("desc".into()),
    };
    let query = common::page(&store, id, spec.clone(), 0, 10);
    assert_eq!(query.total_filtered_rows, 6667);
    let focused = |spec, expected_result_token| {
        ops::histogram::histogram_with_job(
            &store,
            ResultRequest {
                action: HistogramPayload {
                    project_id: id,
                    column: common::id(&ids, "ts"),
                    as_datetime: true,
                    buckets: 2,
                    spec,
                    range: None,
                    focus: true,
                    tag_breakdown: false,
                },
                expected_result_token,
                table_formats: None,
            },
            &JobContext::none(),
        )
    };
    let unsorted = QuerySpec {
        filters: spec.filters.clone(),
        ..Default::default()
    };
    let token = query.result_token.unwrap();
    let sorted = focused(spec.clone(), Some(token.clone())).unwrap();
    let natural = focused(unsorted.clone(), None).unwrap();
    assert_eq!(
        sorted, natural,
        "the table sort must not change the focus sample"
    );
    assert!(matches!(
        focused(unsorted, Some(token)),
        Err(trivium_engine::error::AppError::StaleResult(_))
    ));

    reset_project_read_stats();
    reset_project_read_counters();
    let stats = ops::stats::column_stats_with_job(
        &store,
        ColumnStatsPayload {
            project_id: id,
            column: common::id(&ids, "cohort"),
            rare_max: 1,
            spec: spec.clone(),
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(stats.unique, 1);
    assert_eq!(stats.top[0].count, 6667);
    let selected_end = ((ROWS - 1) / 3 * 3 + 1) as u64;
    let stats_reads = project_read_stats();
    assert!(
        (stats.top[0].count..selected_end).contains(&stats_reads.decoded_rows),
        "the cached selection skips unrelated rows between batches: {stats_reads:?}"
    );
    assert!(stats_reads.max_batch_rows <= PROJECT_BATCH_ROWS as u64);
    assert_eq!(project_full_reads(), 0, "no all-column DataFrame reads");
    reset_project_read_stats();
    let destination = root.path().join("sorted.csv");
    let result = ops::export::export_project_with_job(
        &store,
        ExportProjectPayload {
            spec: spec.clone(),
            columns: Some(vec![common::id(&ids, "id"), common::id(&ids, "rank")]),
            ..common::export_payload(id, &destination)
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(result.rows, 6667);
    let reads = project_read_stats();
    assert_eq!(
        reads.decoded_rows, stats_reads.decoded_rows,
        "sorted export must use the same source batches as statistics"
    );
    assert!(reads.max_batch_rows <= PROJECT_BATCH_ROWS as u64);
    let mut output = csv::Reader::from_path(&destination).unwrap();
    let mut ranks = Vec::new();
    let mut memos = HashMap::new();
    for row in output.records() {
        let row = row.unwrap();
        ranks.push(row[7].parse::<usize>().unwrap());
        if !row[3].is_empty() {
            memos.insert(row[6].to_string(), row[3].to_string());
        }
    }
    assert!(ranks.windows(2).all(|pair| pair[0] > pair[1]));
    for row in [3, 9999, 19998] {
        assert_eq!(
            memos[&format!("row-{row}")],
            format!("memo {row}\n\"quoted\"")
        );
    }
    // Narrow output excludes the deliberately wide unrelated source field.
    assert!(
        reads.column_bytes < 2_000_000,
        "only id/rank chunks should decode: {reads:?}"
    );
    // The same sort can yield source order, reverse order or neither after selection.
    let dense: Vec<_> = (0..ROWS).step_by(6).rev().collect();
    let mut mixed: Vec<_> = (0..ROWS).collect();
    mixed.sort_unstable_by_key(|&id| std::cmp::Reverse(rank_for(id)));
    let all = QuerySpec {
        filters: Default::default(),
        ..spec.clone()
    };
    common::page(&store, id, all.clone(), 0, 1);
    for (name, spec, expected, decode_limit) in [
        ("mixed-all", &all, mixed.as_slice(), None),
        ("ascending", &spec, &[3, 9999][..], None),
        ("descending", &spec, &[19998, 9999], None),
        // Two nearby hits share at most one seven-row span, plus the distant hit.
        ("descending-data", &spec, &[19998, 19992, 9999], Some(8)),
        (
            "descending-dense",
            &spec,
            &dense,
            Some(stats_reads.decoded_rows),
        ),
        ("mixed", &spec, &[3, 19998, 9999], None),
        (
            "mixed-sparse",
            &spec,
            &[
                3, 19998, 9, 19992, 15, 19986, 21, 19980, 27, 19974, 33, 19968, 9999,
            ],
            None,
        ),
    ] {
        let selected = root.path().join(format!("{name}.csv"));
        let mut rows = expected.to_vec();
        rows.reverse();
        rows.push(expected[0]);
        reset_project_read_stats();
        let result = ops::export::export_project(
            &store,
            ExportProjectPayload {
                scope: Some("selected".into()),
                spec: spec.clone(),
                columns: Some(if decode_limit.is_some() {
                    vec![common::id(&ids, "id")]
                } else {
                    Vec::new()
                }),
                row_indices: Some(rows),
                ..common::export_payload(id, &selected)
            },
        )
        .unwrap();
        assert_eq!(result.rows, expected.len());
        if let Some(limit) = decode_limit {
            assert!(project_read_stats().decoded_rows <= limit);
        } else {
            assert_eq!(project_read_stats().decoded_rows, 0, "{name}");
        }
        let mut csv = csv::Reader::from_path(&selected).unwrap();
        let mut records = csv.records();
        for id in expected {
            let row = records.next().unwrap().unwrap();
            let key = format!("row-{id}");
            assert_eq!(&row[3], memos.get(&key).map_or("", String::as_str));
            assert_eq!(&row[5], if id % 6 == 1 { "1" } else { "0" });
            if decode_limit.is_some() {
                assert_eq!(&row[6], key);
            }
        }
        assert!(records.next().is_none());
    }
}

#[test]
fn sparse_actions_limit_cold_reads_without_caching_a_partial_result() {
    use serde_json::{from_value, json};
    use trivium_engine::error::AppError;

    let _guard = common::serial();
    let (root, store) = common::workspace();
    let path = root.path().join("events.csv");
    let last = PROJECT_BATCH_ROWS * 2;
    std::fs::write(
        &path,
        format!("value\nskip\n{}keep-a\n", "keep-z\n".repeat(last - 1)),
    )
    .unwrap();
    let id = common::import(&store, &path);
    let column = common::id(&common::column_ids(&store, id), "value");
    let mut request = json!({
        "projectId": id, "search": "keep", "sortKey": column, "sortDirection": "asc",
        "target": "selection", "rowIndices": [1, last, 1], "memo": "review"
    });
    let preview = |args| ops::bulk::bulk_preview(&store, from_value(args).unwrap());
    reset_project_read_stats();
    let cold = preview(request.clone()).unwrap();
    assert_eq!(cold.count, 2);
    assert_eq!(project_read_stats().decoded_rows, 2);

    request["rowIndices"] = json!([0, last]);
    assert!(matches!(
        preview(request.clone()),
        Err(AppError::StaleResult(_))
    ));
    request["rowIndices"] = json!([1, last]);
    let page = common::page(&store, id, from_value(request.clone()).unwrap(), 0, 2);
    assert_eq!(page.total_filtered_rows, last);
    assert_eq!(page.rows[0].row_index, last);
    reset_project_read_stats();
    assert_eq!(preview(request).unwrap().preview_token, cold.preview_token);
    assert_eq!(project_read_stats().decoded_rows, 0);
}

#[test]
fn stats_skip_a_cold_sort_and_reuse_a_cached_sorted_selection() {
    let _guard = common::serial();
    let (root, store) = common::workspace();
    let path = root.path().join("events.csv");
    let csv = format!(
        "value\n{}{}keep-a\n",
        "keep-z\n".repeat(2 * PROJECT_BATCH_ROWS),
        "drop\n".repeat(PROJECT_BATCH_ROWS + 1),
    );
    std::fs::write(&path, csv).unwrap();
    let id = common::import(&store, &path);
    let column = common::id(&common::column_ids(&store, id), "value");
    let stats = |spec| {
        reset_project_read_stats();
        ops::stats::column_stats(
            &store,
            ColumnStatsPayload {
                project_id: id,
                column: column.clone(),
                rare_max: 1,
                spec,
            },
        )
        .unwrap()
    };
    let mut spec = QuerySpec {
        sort_key: Some(column.clone()),
        sort_direction: Some("asc".into()),
        ..Default::default()
    };
    assert_eq!(stats(spec.clone()).unique, 3);
    assert_eq!(
        project_read_stats().decoded_rows,
        (3 * PROJECT_BATCH_ROWS + 2) as u64,
        "statistics need only one pass when sorting is the sole option"
    );

    spec.filters.search = Some("keep".into());
    let page = common::page(&store, id, spec.clone(), 0, 1);
    assert_eq!(page.rows[0].row_index, 3 * PROJECT_BATCH_ROWS + 1);
    let stats = stats(spec);
    assert_eq!(stats.unique, 2);
    assert_eq!(stats.top[0].count, 2 * PROJECT_BATCH_ROWS as u64);
    assert_eq!(stats.rare[0].value, "keep-a");
    assert_eq!(
        project_read_stats().decoded_rows,
        2 * PROJECT_BATCH_ROWS as u64 + 1
    );
}

#[test]
fn dense_time_and_histogram_scans_respect_exclusions_and_source_ids_across_batches() {
    use trivium_engine::project_io::last_column_read_projection;
    let _guard = common::serial();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    let mut csv = csv::Writer::from_path(&path).unwrap();
    csv.write_record(["scope", "ts", "sparse"]).unwrap();
    let first = ["2026-01-01T00:00:00+00:00", "2026-01-01T00:00:00Z"];
    let last = ["2026-01-01T01:00:00+00:00", "2026-01-01T01:00:00Z"];
    for row in 0..2 * PROJECT_BATCH_ROWS + 1 {
        if row == 0 {
            csv.write_record(["drop", "N/A", first[0]]).unwrap();
        } else {
            let batch = usize::from(row > PROJECT_BATCH_ROWS);
            let (scope, label) = if row % 2 == 0 {
                ("keep-a", first[1 - batch])
            } else {
                ("keep-b", last[1 - batch])
            };
            csv.write_record([scope, label, ""]).unwrap();
        }
    }
    csv.flush().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    common::annotate(
        &store,
        id,
        2 * PROJECT_BATCH_ROWS,
        AnnotationPatch {
            flag: Some("critical".into()),
            tags: Some(vec!["final".into()]),
            ..Default::default()
        },
    )
    .unwrap();
    let mut scope = serde_json::json!({
        "projectId":id,"column":common::id(&ids,"ts"),"buckets":2,"tagBreakdown":true,
        "search":"keep","searchColumns":[common::id(&ids,"scope")],
        "sortKey":common::id(&ids,"scope"),"sortDirection":"asc"
    });
    let check_reads = || {
        // The filter may read its own projection before the analysis starts.
        assert!(!last_column_read_projection().contains(&common::id(&ids, "ts")));
        assert_eq!(project_page_reads(), 0);
        let reads = project_read_stats();
        assert!(
            reads.max_batch_rows <= PROJECT_BATCH_ROWS as u64,
            "{reads:?}"
        );
    };

    reset_project_read_counters();
    let result =
        ops::histogram::histogram(&store, serde_json::from_value(scope.clone()).unwrap()).unwrap();
    check_reads();
    assert_eq!(result.buckets[0].flags.critical, 1);
    assert_eq!(result.tags.unwrap().series[0].counts, [1, 0]);
    assert!(result
        .buckets
        .iter()
        .all(|bucket| bucket.count == PROJECT_BATCH_ROWS as u64));

    reset_project_read_counters();
    let time =
        ops::time::time_analysis(&store, serde_json::from_value(scope.clone()).unwrap()).unwrap();
    check_reads();
    assert_eq!(time.sessions.len(), 2);
    assert_eq!(time.sessions[0].start, first[0]);
    assert_eq!(time.sessions[0].end, first[1]);
    assert_eq!(time.gaps[0].start, first[1]);
    assert_eq!(time.gaps[0].end, last[0]);
    assert_eq!(time.bursts[1].start, last[0]);
    assert_eq!(time.bursts[1].end, last[1]);

    // A filtered-out source row is the only evidence of this column's type.
    scope["column"] = common::id(&ids, "sparse").into();
    reset_project_read_stats();
    let result = ops::histogram::histogram(&store, serde_json::from_value(scope).unwrap()).unwrap();
    assert_eq!(result.kind, "datetime");
    assert_eq!(result.missing, 2 * PROJECT_BATCH_ROWS as u64);
    assert_eq!(
        project_read_stats().decoded_rows,
        result.missing,
        "reuse the datetime profile for a filtered column"
    );
}

#[test]
fn datetime_analysis_reads_json_type_tags_only_for_inference() {
    use ops::projects::datetime_format::{save_datetime_format, DateTimeFormatRequest};

    let _guard = common::serial();
    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    std::fs::write(
        &path,
        r#"{"ts":"2026-01-01T00:00:00Z"}
{"ts":null}
{"other":1}"#,
    )
    .unwrap();
    let id = common::import(&store, &path);
    let column = common::id(&common::column_ids(&store, id), "/ts");
    let read = |as_datetime: bool| {
        let request = serde_json::from_value(serde_json::json!({
            "projectId": id, "column": column, "asDatetime": as_datetime
        }))
        .unwrap();
        reset_project_read_stats();
        let time = ops::time::time_analysis(&store, request).unwrap();
        assert_eq!(
            (time.sessions[0].count, time.missing, time.invalid),
            (1, 2, 0)
        );
        project_read_stats().column_bytes
    };
    let explicit = read(true);
    assert!(explicit > 0);
    assert_eq!(
        read(false),
        explicit,
        "a matching profile skips JSON type tags"
    );
    trivium_engine::storage::remove_setting(&store.project_dir(&id), "column_profile").unwrap();
    assert!(read(false) > explicit, "inference needs the JSON tags");
    save_datetime_format(
        &store,
        DateTimeFormatRequest {
            project_id: id,
            column_id: column.clone(),
            pattern: Some("yyyy-MM-ddTHH:mm:ssZ".into()),
        },
        None,
    )
    .unwrap();
    assert_eq!(read(false), explicit);
}

#[test]
fn time_analysis_reuses_the_source_kind_and_replays_only_endpoint_batches() {
    let _guard = common::serial();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    let mut csv = csv::Writer::from_path(&path).unwrap();
    csv.write_record(["id", "ts"]).unwrap();
    let rows = 3 * PROJECT_BATCH_ROWS;
    let first = "2026-01-01T00:00:00+00:00";
    let last = "2026-01-01T00:00:02Z";
    for row in 0..rows {
        let time = match row {
            0 => "",
            1 => "2026-01-01T00:00:00Z",
            2 => last,
            n if n == rows - 2 => first,
            n if n == rows - 1 => "2026-01-01T00:00:02+00:00",
            _ => "2026-01-01T00:00:01Z",
        };
        csv.write_record([&row.to_string(), time]).unwrap();
    }
    csv.flush().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    let payload = serde_json::from_value(serde_json::json!({
        "projectId": id, "column": common::id(&ids, "ts"), "burstMin": rows
    }))
    .unwrap();
    reset_project_read_counters();
    let time = ops::time::time_analysis(&store, payload).unwrap();
    assert_eq!(time.missing, 1);
    assert_eq!(time.sessions.len(), 1);
    assert_eq!(time.sessions[0].start, first);
    assert_eq!(time.sessions[0].end, last);
    let reads = project_read_stats();
    assert!(reads.decoded_rows < (2 * rows) as u64, "{reads:?}");
}

#[test]
fn dense_and_sparse_histograms_reuse_compact_hits_and_stream_wide_values() {
    let _guard = common::serial();
    for sparse in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("sparse.csv");
        let mut csv = csv::Writer::from_path(&path).unwrap();
        csv.write_record(["scope", "short", "wide"]).unwrap();
        let rows = if sparse {
            3 * PROJECT_BATCH_ROWS
        } else {
            PROJECT_BATCH_ROWS
        };
        let padding = " ".repeat(if sparse { 1024 } else { 1536 });
        for row in 0..rows {
            if !sparse || row % 2 == 0 {
                let value = (row % 10).to_string();
                csv.write_record(["keep", &value, &format!("{padding}{value}")])
                    .unwrap();
            } else {
                csv.write_record(["drop", "0", "0"]).unwrap();
            }
        }
        csv.flush().unwrap();
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let id = common::import(&store, &path);
        let ids = common::column_ids(&store, id);
        let matches = if sparse { rows / 2 } else { rows };
        let histogram = |column, as_datetime| {
            let mut query = serde_json::json!({
                "projectId": id, "column": common::id(&ids, column), "buckets": 5,
                "asDatetime": as_datetime,
            });
            if sparse {
                query["search"] = "keep".into();
                query["searchColumns"] = serde_json::json!([common::id(&ids, "scope")]);
                query["sortKey"] = common::id(&ids, "short").into();
                query["sortDirection"] = "desc".into();
            }
            let payload = serde_json::from_value(query).unwrap();
            reset_project_read_counters();
            let result = ops::histogram::histogram(&store, payload).unwrap();
            if as_datetime {
                assert_eq!(result.invalid, matches as u64);
            }
            let counts = result.buckets.iter().map(|b| b.count).collect::<Vec<_>>();
            (counts, project_read_stats())
        };
        let (counts, compact) = histogram("short", false);
        assert_eq!(counts.iter().sum::<u64>(), matches as u64);
        // Only the sparse case needs a pass for the filter.
        assert!(
            compact.decoded_rows <= (1 + u64::from(sparse)) * rows as u64,
            "{compact:?}"
        );
        let (wide_counts, wide) = histogram("wide", false);
        assert_eq!(counts, wide_counts);
        assert_eq!(project_page_reads(), 0);
        assert!(
            wide.decoded_rows > rows as u64 && wide.decoded_rows <= 2 * rows as u64,
            "the first scan must still count towards the two passes when the cache overflows: {wide:?}"
        );
        assert!(wide.max_batch_rows <= PROJECT_BATCH_ROWS as u64);
        // Explicit datetime parsing can replay invalid timestamps without retaining the text.
        let (_, timeline) = histogram("wide", true);
        assert!(timeline.decoded_rows <= rows as u64, "{timeline:?}");
    }
}
