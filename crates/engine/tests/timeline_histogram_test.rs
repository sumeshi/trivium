use trivium_engine::annotation::AnnotationPatch;
use std::collections::HashMap;
use std::fs;
use std::sync::Mutex;
use trivium_engine::ops::rows::QueryFilters;

use polars::prelude::*;
use uuid::Uuid;

use trivium_engine::analysis::histogram::{histogram_series_annotated, Histogram};
use trivium_engine::models::FlagEntry;
use trivium_engine::ops::{
    flags::{update_annotation, UpdateAnnotationPayload},
    histogram::{histogram, HistogramPayload, HistogramRange},
    projects::{create_project, CreateProjectPayload},
    time::{time_analysis, TimeAnalysisPayload},
};
use trivium_engine::project_io::{
    project_data_reads, project_read_stats, reset_project_read_counters, reset_project_read_stats,
};
use trivium_engine::storage::remove_setting;
use trivium_engine::store::ProjectsStore;

mod common;

// Project I/O instrumentation is shared by tests in this process.
static PROJECT_IO: Mutex<()> = Mutex::new(());

fn flag(value: &str) -> FlagEntry {
    FlagEntry {
        flag: value.into(),
        memo: None,
        tags: vec![],
        bookmarked: false,
    }
}

fn assert_counts(result: &Histogram, total: u64) {
    for bucket in &result.buckets {
        assert_eq!(
            bucket.flags.safe
                + bucket.flags.suspicious
                + bucket.flags.critical
                + bucket.flags.unflagged,
            bucket.count
        );
    }
    assert_eq!(
        result
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>()
            + result.missing
            + result.outside,
        total
    );
}

#[test]
fn canonical_flags_count_unknown_values_as_unflagged() {
    let flags = [
        "safe",
        "suspicious",
        "critical",
        "◯",
        "SAFE",
        "?",
        "",
        "unknown",
    ]
    .into_iter()
    .enumerate()
    .map(|(index, value)| (index, flag(value)))
    .collect();
    let series = Series::new("ts".into(), &["2024-01-01T00:00:00.000000001"; 8]);
    let result = histogram_series_annotated(
        "ts",
        &series,
        &(0..8).collect::<Vec<_>>(),
        1,
        None,
        &flags,
        false,
    )
    .unwrap();
    let counts = &result.buckets[0].flags;
    assert_eq!(
        (
            counts.safe,
            counts.suspicious,
            counts.critical,
            counts.unflagged
        ),
        (1, 1, 1, 5)
    );
    assert_counts(&result, 8);
}

#[test]
fn rfc3339_offsets_share_exact_nanosecond_buckets_without_changing_source_text() {
    let text = [
        "2024-01-01T00:00:00.000000001Z",
        "2024-01-01T09:00:00.000000002+09:00",
        "2023-12-31T19:00:00.000000003-05:00",
    ];
    let series = Series::new("ts".into(), &text);
    let result =
        histogram_series_annotated("ts", &series, &[0, 1, 2], 3, None, &HashMap::new(), false)
            .unwrap();
    assert_eq!(result.kind, "datetime");
    assert_eq!(
        result.full_range.as_ref().unwrap().min,
        "2024-01-01T00:00:00.000000001"
    );
    assert_eq!(
        result.full_range.as_ref().unwrap().max,
        "2024-01-01T00:00:00.000000003"
    );
    assert_counts(&result, 3);
    assert_eq!(series.str().unwrap().get(1), Some(text[1]));
}

#[test]
fn nanosecond_buckets_have_exact_nonoverlapping_bounds_and_manual_flag_counts() {
    let series = Series::new(
        "ts".into(),
        &[
            Some("2024-01-01T00:00:00.000000001"),
            Some("2024-01-01T00:00:00.000000002"),
            Some("2024-01-01T00:00:00.000000003"),
            Some("2024-01-01T00:00:00.000000004"),
            None,
        ],
    );
    let flags = [
        (0, flag("safe")),
        (1, flag("suspicious")),
        (2, flag("critical")),
    ]
    .into_iter()
    .collect();
    let result =
        histogram_series_annotated("ts", &series, &[0, 1, 2, 3, 4], 2, None, &flags, true).unwrap();
    assert_counts(&result, 5);
    assert!(!result.auto_focused);
    assert_eq!(result.missing, 1);
    assert_eq!(result.buckets[0].end, "2024-01-01T00:00:00.000000003");
    assert_eq!(result.buckets[1].start, result.buckets[0].end);
    assert!(!result.buckets[0].end_inclusive);
    assert!(result.buckets[1].end_inclusive);
    assert_eq!((result.buckets[0].count, result.buckets[1].count), (2, 2));
    assert_eq!(
        (
            result.buckets[0].flags.safe,
            result.buckets[0].flags.suspicious
        ),
        (1, 1)
    );
    assert_eq!(
        (
            result.buckets[1].flags.critical,
            result.buckets[1].flags.unflagged
        ),
        (1, 1)
    );
}

#[test]
fn dense_initial_period_excludes_ancient_outlier_and_show_all_restores_every_event() {
    let mut values = vec!["2000-01-01T00:00:00.000000001".to_string()];
    values.extend((0..100).map(|index| format!("2024-01-01T00:00:00.{index:09}")));
    let series = Series::new("ts".into(), values);
    let rows = (0..101).collect::<Vec<_>>();
    let flags = HashMap::new();
    let focused = histogram_series_annotated("ts", &series, &rows, 60, None, &flags, true).unwrap();
    assert!(focused.auto_focused);
    assert_eq!(focused.outside, 1);
    assert_counts(&focused, 101);
    let full = focused.full_range.as_ref().unwrap();
    assert_eq!(full.min, "2000-01-01T00:00:00.000000001");
    assert_eq!(full.max, "2024-01-01T00:00:00.000000099");
    let show_all =
        histogram_series_annotated("ts", &series, &rows, 60, None, &flags, false).unwrap();
    assert!(!show_all.auto_focused);
    assert_eq!(show_all.outside, 0);
    assert_counts(&show_all, 101);
    let explicit = histogram_series_annotated(
        "ts",
        &series,
        &rows,
        60,
        Some((&full.min, &full.max)),
        &flags,
        true,
    )
    .unwrap();
    assert!(!explicit.auto_focused);
    assert_eq!(explicit.outside, 0);
    assert_eq!(explicit.buckets, show_all.buckets);
}

#[test]
fn large_sorted_input_uses_repeatable_bounded_sample_without_losing_counts() {
    let values = (0..20_000)
        .map(|index| {
            if index < 200 {
                format!("2000-01-01T00:00:00.{index:09}")
            } else {
                format!("2024-01-01T00:00:00.{index:09}")
            }
        })
        .collect::<Vec<_>>();
    let series = Series::new("ts".into(), values);
    let rows = (0..20_000).collect::<Vec<_>>();
    let flags = HashMap::new();
    let first = histogram_series_annotated("ts", &series, &rows, 60, None, &flags, true).unwrap();
    let second = histogram_series_annotated("ts", &series, &rows, 60, None, &flags, true).unwrap();
    assert_eq!(first, second);
    assert!(first.auto_focused);
    assert!(first.outside >= 200 && first.outside < 1000);
    assert_counts(&first, 20_000);
}

#[test]
fn uniform_period_is_not_arbitrarily_zoomed_and_numeric_flags_are_accurate() {
    let values = (0..100)
        .map(|index| format!("2024-01-01T00:00:{:02}.{:09}", index / 2, index % 2))
        .collect::<Vec<_>>();
    let rows = (0..100).collect::<Vec<_>>();
    let result = histogram_series_annotated(
        "ts",
        &Series::new("ts".into(), values),
        &rows,
        10,
        None,
        &HashMap::new(),
        true,
    )
    .unwrap();
    assert!(!result.auto_focused);
    assert_eq!(result.outside, 0);
    assert_counts(&result, 100);
    let flags = [(1, flag("safe")), (2, flag("critical"))]
        .into_iter()
        .collect();
    for series in [
        Series::new("v".into(), &[0i64, 1, 2, 3]),
        Series::new("v".into(), &[0.1f64, 0.2, 0.3, 0.4]),
    ] {
        let result =
            histogram_series_annotated("v", &series, &[0, 1, 2, 3], 2, None, &flags, false)
                .unwrap();
        assert_counts(&result, 4);
        assert_eq!(
            result
                .buckets
                .iter()
                .map(|bucket| bucket.flags.unflagged)
                .sum::<u64>(),
            2
        );
        assert_eq!(
            result
                .buckets
                .iter()
                .map(|bucket| bucket.flags.safe)
                .sum::<u64>(),
            1
        );
        assert_eq!(
            result
                .buckets
                .iter()
                .map(|bucket| bucket.flags.critical)
                .sum::<u64>(),
            1
        );
    }
}

#[test]
fn operation_respects_search_multiselect_and_bookmark_scope_in_one_source_read() {
    let _io = PROJECT_IO.lock().unwrap();
    let root = std::env::temp_dir().join(format!("trivium-timeline-{}", Uuid::new_v4()));
    fs::create_dir_all(&root).unwrap();
    let source = root.join("timeline.csv");
    fs::write(&source, "ts,cohort\n2024-01-01T00:00:00.000000001,keep\n2024-01-01T00:00:00.000000002,keep\n2024-01-01T00:00:00.000000003,keep\n2024-01-01T00:00:00.000000004,drop\n").unwrap();
    let store = ProjectsStore::new(root.clone()).unwrap();
    let id = create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    let ids = common::column_ids(&store, id);
    for (row_index, value) in [
        (0, "safe"),
        (1, "suspicious"),
        (2, "critical"),
        (3, "critical"),
    ] {
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index,
                patch: AnnotationPatch {
                    flag: Some(value.into()),
                    bookmarked: Some(row_index != 0),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    reset_project_read_counters();
    reset_project_read_stats();
    let result = histogram(
        &store,
        HistogramPayload {
            as_datetime: false,
            tag_breakdown: false,
            project_id: id,
            column: common::id(&ids, "ts"),
            buckets: 2,
            filters: QueryFilters {
                search: Some("keep".into()),
                flag_filter: Some("safe|critical".into()),
                bookmarked_only: Some(true),
                ..Default::default()
            },
            range: None,
            focus: true,
        },
    )
    .unwrap();
    assert_eq!(
        project_data_reads(),
        0,
        "timeline must not materialize unrelated source columns"
    );
    assert_eq!(
        project_read_stats().decoded_rows,
        7,
        "one query scan plus the timestamp window through the last selected row"
    );
    assert_counts(&result, 1);
    assert!(serde_json::to_value(&result).unwrap().get("tags").is_none());
    assert_eq!(
        result
            .buckets
            .iter()
            .map(|bucket| bucket.flags.critical)
            .sum::<u64>(),
        1
    );
    assert_eq!(
        result
            .buckets
            .iter()
            .map(|bucket| bucket.flags.safe)
            .sum::<u64>(),
        0
    );
    drop(store);
    let _ = fs::remove_dir_all(root);
}

#[test]
fn sparse_analysis_skips_unselected_groups_and_keeps_original_annotations() {
    use std::io::{BufWriter, Write};
    let _io = PROJECT_IO.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("sparse.csv");
    let mut csv = BufWriter::new(fs::File::create(&source).unwrap());
    writeln!(csv, "ts").unwrap();
    for row in 0..120_000 {
        let text = match row {
            0 => "2026-01-01T00:00:00Z",
            90_000 => "2026-01-01T01:00:00Z",
            _ => "N/A",
        };
        writeln!(csv, "{text}").unwrap();
    }
    csv.flush().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let project = create_project(
        &store,
        CreateProjectPayload {
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: None,
        },
    )
    .unwrap();
    let project_id = project.meta.id;
    for (row_index, name, tag, bookmarked) in [
        (0, "safe", "first", true),
        (1, "suspicious", "not selected", false),
        (90_000, "critical", "later", true),
    ] {
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id,
                row_index,
                patch: AnnotationPatch {
                    flag: Some(name.into()),
                    tags: Some(vec![tag.into()]),
                    bookmarked: Some(bookmarked),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    let scope = serde_json::json!({"projectId": project_id, "column": project.meta.columns[0].id,
        "bookmarkedOnly": true, "buckets": 2, "tagBreakdown": true});
    reset_project_read_stats();
    let result = histogram(&store, serde_json::from_value(scope.clone()).unwrap()).unwrap();
    assert_counts(&result, 2);
    assert_eq!(result.buckets[0].flags.safe, 1);
    assert_eq!(result.buckets[1].flags.critical, 1);
    let tags = result.tags.unwrap();
    assert_eq!(
        tags.series
            .iter()
            .map(|series| (series.tag.as_str(), series.counts.as_slice()))
            .collect::<Vec<_>>(),
        [("first", &[1, 0][..]), ("later", &[0, 1][..])]
    );
    let reads = project_read_stats();
    assert_eq!(reads.decoded_row_groups, 2);
    assert!(reads.decoded_rows < 120_000, "{reads:?}");
    reset_project_read_stats();
    let analysis = time_analysis(
        &store,
        serde_json::from_value::<TimeAnalysisPayload>(scope).unwrap(),
    )
    .unwrap();
    assert_eq!(
        analysis
            .sessions
            .iter()
            .map(|session| session.count)
            .collect::<Vec<_>>(),
        [1, 1]
    );
    assert_eq!(project_read_stats(), reads);
}

#[test]
fn empty_json_analysis_reuses_the_whole_column_kind_with_or_without_cached_metadata() {
    let _io = PROJECT_IO.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("sparse.jsonl");
    fs::write(
        &source,
        "{\"time\":\"2026-01-01T00:00:00Z\"}\n{\"time\":null}\n",
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let project = create_project(
        &store,
        CreateProjectPayload {
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: None,
        },
    )
    .unwrap();
    let params = serde_json::json!({"projectId": project.meta.id, "column": project.meta.columns[0].id,
        "bookmarkedOnly": true});
    for (cached, decoded_rows) in [(true, 0), (false, 2)] {
        if !cached {
            remove_setting(&store.project_dir(&project.meta.id), "column_profile").unwrap();
        }
        reset_project_read_stats();
        let result = histogram(&store, serde_json::from_value(params.clone()).unwrap()).unwrap();
        assert_eq!(result.kind, "datetime");
        assert_counts(&result, 0);
        assert_eq!(project_read_stats().decoded_rows, decoded_rows);
        reset_project_read_stats();
        let analysis =
            time_analysis(&store, serde_json::from_value(params.clone()).unwrap()).unwrap();
        assert!(analysis.sessions.is_empty());
        assert_eq!(project_read_stats().decoded_rows, decoded_rows);
    }
}

#[test]
fn tag_counts_follow_the_same_filtered_nanosecond_intervals_as_total_events() {
    let _io = PROJECT_IO.lock().unwrap();
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("timeline-tags.csv");
    fs::write(
        &source,
        "ts,cohort\n\
         2024-01-01T00:00:00.000000001,keep\n\
         2024-01-01T09:00:00.000000002+09:00,keep\n\
         2024-01-01T00:00:00.000000003,keep\n\
         2024-01-01T00:00:00.000000004,drop\n\
         2024-01-01T00:00:00.000000005,keep\n\
         invalid,keep\n\
         ,keep\n",
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let project_id = create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    for (row_index, tags) in [
        (0, &["review", "review", "urgent"][..]),
        (1, &["review"]),
        (3, &["filtered out"]),
        (4, &["outside"]),
        (5, &["invalid"]),
        (6, &["missing"]),
    ] {
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id,
                row_index,
                patch: AnnotationPatch {
                    tags: Some(tags.iter().map(|tag| (*tag).to_owned()).collect()),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    let ids = common::column_ids(&store, project_id);
    let result = histogram(
        &store,
        HistogramPayload {
            as_datetime: true,
            tag_breakdown: true,
            project_id,
            column: common::id(&ids, "ts"),
            buckets: 2,
            filters: QueryFilters {
                search: Some("keep".into()),
                search_columns: Some(vec![common::id(&ids, "cohort")]),
                ..Default::default()
            },
            range: Some(HistogramRange {
                min: "2024-01-01T00:00:00.000000001".into(),
                max: "2024-01-01T00:00:00.000000004".into(),
            }),
            focus: true,
        },
    )
    .unwrap();
    assert_eq!((result.invalid, result.missing, result.outside), (1, 1, 1));
    assert_eq!(
        result
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    let wire = serde_json::to_value(&result).unwrap();
    assert_eq!(
        wire["tags"],
        serde_json::json!({
            "series": [
                { "tag": "review", "counts": [2, 0] },
                { "tag": "urgent", "counts": [1, 0] }
            ],
            "untagged": [0, 1],
            "omittedTags": 0
        })
    );
}
