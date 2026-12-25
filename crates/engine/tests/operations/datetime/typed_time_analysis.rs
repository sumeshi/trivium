//! Native temporal columns retain explicit units instead of becoming epoch-like text.
use std::{collections::HashMap, fs};

use chrono::Utc;
use polars::prelude::{DataFrame, DataType, IntoSeries, NamedFrom, Series, TimeUnit, TimeZone};
use serde_json::json;
use trivium_engine::{
    analysis::{
        analyze_series,
        histogram::{histogram_series, histogram_series_annotated},
    },
    models::{ColumnMeta, ProjectMeta},
    ops,
    project_io::{read_project_dataframe, write_project_dataframe},
    store::ProjectsStore,
};
use uuid::Uuid;

fn timestamp_series(unit: TimeUnit) -> Series {
    let base_seconds = 1_794_625_445_i64; // 2026-11-14T03:04:05Z.
    let scale = match unit {
        TimeUnit::Nanoseconds => 1_000_000_000,
        TimeUnit::Microseconds => 1_000_000,
        TimeUnit::Milliseconds => 1_000,
    };
    Series::new(
        "Timestamp".into(),
        [
            Some((base_seconds + 120) * scale),
            None,
            Some(base_seconds * scale),
            Some((base_seconds + 60) * scale),
        ],
    )
    .cast(&DataType::Datetime(unit, None))
    .unwrap()
}

fn date_series() -> Series {
    Series::new(
        "Timestamp".into(),
        [Some(20_773_i32), None, Some(20_771), Some(20_772)],
    )
    .cast(&DataType::Date)
    .unwrap()
}

fn check_counts(series: &Series) {
    let rows = [0, 1, 2, 3];
    let analysis = analyze_series("Timestamp", series, &rows, 1, 1, 120, 2).unwrap();
    let histogram =
        histogram_series_annotated("Timestamp", series, &rows, 3, None, &HashMap::new(), false)
            .unwrap();
    assert_eq!((analysis.missing, analysis.invalid), (1, 0));
    assert_eq!((histogram.missing, histogram.invalid), (1, 0));
    assert_eq!(analysis.sessions.len(), 3);
    assert!(analysis.sessions.iter().all(|span| span.count == 1));
    assert_eq!(analysis.gaps.len(), 2);
    assert_eq!(
        histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        3
    );
    if !matches!(series.dtype(), DataType::Date) {
        assert_eq!(
            analysis
                .gaps
                .iter()
                .map(|span| span.count)
                .collect::<Vec<_>>(),
            [60, 60]
        );
        assert_eq!(analysis.sessions[0].start, "2026-11-14T03:04:05Z");
        assert_eq!(analysis.sessions[2].start, "2026-11-14T03:06:05Z");
        assert_eq!(analysis.bursts.len(), 1);
        assert_eq!(analysis.bursts[0].count, 3);
    } else {
        assert_eq!(
            analysis
                .gaps
                .iter()
                .map(|span| span.count)
                .collect::<Vec<_>>(),
            [86_400, 86_400]
        );
    }
}

#[test]
fn native_datetime_units_and_date_share_histogram_and_time_analysis_points() {
    for unit in [
        TimeUnit::Nanoseconds,
        TimeUnit::Microseconds,
        TimeUnit::Milliseconds,
    ] {
        check_counts(&timestamp_series(unit));
    }
    check_counts(&date_series());
}

#[test]
fn native_nanosecond_ordering_does_not_round_through_seconds_or_floats() {
    let raw = [Some(1_i64), Some(-1), Some(0), None];
    let series = Series::new("Timestamp".into(), raw)
        .cast(&DataType::Datetime(TimeUnit::Nanoseconds, None))
        .unwrap();
    let result = analyze_series("Timestamp", &series, &[0, 1, 2, 3], 0, 0, 0, 10).unwrap();
    assert_eq!(
        result
            .sessions
            .iter()
            .map(|span| span.start.as_str())
            .collect::<Vec<_>>(),
        [
            "1969-12-31T23:59:59.999999999Z",
            "1970-01-01T00:00:00Z",
            "1970-01-01T00:00:00.000000001Z",
        ]
    );
    assert_eq!(
        series
            .cast(&DataType::Int64)
            .unwrap()
            .i64()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        raw
    );
}

#[test]
fn calendarless_time_and_out_of_range_native_values_are_invalid_without_formatting() {
    let time = Series::new("Timestamp".into(), [Some(0_i64), Some(1), None])
        .cast(&DataType::Time)
        .unwrap();
    let result = analyze_series("Timestamp", &time, &[0, 1, 2], 1, 1, 1, 1).unwrap();
    let histogram = histogram_series_annotated(
        "Timestamp",
        &time,
        &[0, 1, 2],
        3,
        None,
        &HashMap::new(),
        false,
    )
    .unwrap();
    assert_eq!((result.missing, result.invalid), (1, 2));
    assert_eq!((histogram.missing, histogram.invalid), (1, 2));
    assert!(result.sessions.is_empty() && result.gaps.is_empty() && result.bursts.is_empty());
    let check_invalid = |series: &Series| {
        let rows = [0, 1, 2];
        let result = analyze_series("Timestamp", series, &rows, 1, 1, 1, 1).unwrap();
        assert_eq!((result.missing, result.invalid), (1, 1));
        for histogram in [
            histogram_series("Timestamp", series, &rows, 3).unwrap(),
            histogram_series_annotated("Timestamp", series, &rows, 3, None, &HashMap::new(), false)
                .unwrap(),
        ] {
            assert_eq!((histogram.missing, histogram.invalid), (1, 1));
            assert_eq!(histogram.buckets.iter().map(|b| b.count).sum::<u64>(), 1);
            assert!(histogram
                .buckets
                .iter()
                .all(|b| b.start == "1970-01-01T00:00:00" && b.end == b.start));
        }
    };
    for unit in [TimeUnit::Microseconds, TimeUnit::Milliseconds] {
        let series = Series::new("Timestamp".into(), [Some(i64::MAX), None, Some(0)])
            .cast(&DataType::Datetime(unit, None))
            .unwrap();
        check_invalid(&series);
    }
    let dates = Series::new("Timestamp".into(), [Some(i32::MAX), None, Some(0)])
        .cast(&DataType::Date)
        .unwrap();
    check_invalid(&dates);
}

fn saved_case(store: &ProjectsStore, mut series: Series) -> Uuid {
    series.rename("c000001".into());
    let rows = series.len();
    let originals = (0..rows)
        .map(|row| {
            let value = series.get(row).unwrap();
            json!({"Timestamp": trivium_engine::value_utils::anyvalue_to_search_string(&value)})
                .to_string()
        })
        .collect::<Vec<_>>();
    let id = Uuid::new_v4();
    let directory = store.project_dir(&id);
    fs::create_dir_all(&directory).unwrap();
    let mut frame = DataFrame::new_infer_height(vec![
        series.into(),
        Series::new("__original".into(), originals).into(),
        Series::new("__rowid".into(), (0..rows as i64).collect::<Vec<_>>()).into(),
        Series::new(
            "__trivium_source_record".into(),
            (1..=rows as i64).collect::<Vec<_>>(),
        )
        .into(),
    ])
    .unwrap();
    write_project_dataframe(&directory.join("data.parquet"), id, &mut frame).unwrap();
    store
        .insert(ProjectMeta {
            id,
            name: "native temporal".into(),
            description: None,
            created_at: Utc::now(),
            total_records: frame.height(),
            flagged_records: 0,
            source_sha256: None,
            source_file_name: None,
            source_format: None,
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
                label: "Timestamp".into(),
                source: "/Timestamp".into(),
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

#[test]
fn typed_parquet_analysis_survives_reopen_without_changing_stored_units() {
    let root = tempfile::tempdir().unwrap();
    let cases = root.path().join("cases");
    let store = ProjectsStore::new(cases.clone()).unwrap();
    let inputs = [
        timestamp_series(TimeUnit::Nanoseconds),
        timestamp_series(TimeUnit::Microseconds),
        timestamp_series(TimeUnit::Milliseconds),
        date_series(),
    ];
    let saved = inputs
        .into_iter()
        .map(|series| {
            let dtype = series.dtype().clone();
            let id = saved_case(&store, series);
            let bytes = fs::read(store.project_dir(&id).join("data.parquet")).unwrap();
            (id, dtype, bytes)
        })
        .collect::<Vec<_>>();
    drop(store);
    let store = ProjectsStore::new(cases).unwrap();
    for (id, dtype, before) in saved {
        let params = json!({"projectId":id,"column":"c000001","gapSeconds":1,"sessionMinutes":1,"burstWindowSeconds":120,"burstMin":2,"buckets":3});
        let analysis =
            ops::time::time_analysis(&store, serde_json::from_value(params.clone()).unwrap())
                .unwrap();
        let histogram =
            ops::histogram::histogram(&store, serde_json::from_value(params).unwrap()).unwrap();
        assert_eq!((analysis.missing, analysis.invalid), (1, 0));
        assert_eq!((histogram.missing, histogram.invalid), (1, 0));
        assert_eq!(
            analysis.sessions.iter().map(|span| span.count).sum::<u64>(),
            3
        );
        assert_eq!(
            histogram
                .buckets
                .iter()
                .map(|bucket| bucket.count)
                .sum::<u64>(),
            3
        );
        let neighbors = ops::surround::surrounding_rows(
            &store,
            serde_json::from_value(json!({
                "projectId":id, "column":"c000001", "rowIndex":3, "mode":"neighbors", "count":1
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            neighbors
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            [2, 3, 0]
        );
        let path = store.project_dir(&id).join("data.parquet");
        assert_eq!(
            read_project_dataframe(&path)
                .unwrap()
                .column("c000001")
                .unwrap()
                .dtype(),
            &dtype
        );
        assert_eq!(fs::read(path).unwrap(), before);
    }
}

#[test]
fn nearby_and_stats_format_saved_zoned_datetimes_as_exact_utc_instants() {
    use trivium_engine::{
        jobs::JobContext,
        ops::nearby::{open_nearby_csv, OpenNearbyCsvPayload},
    };

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let zones = [
        Some(TimeZone::UTC),
        TimeZone::opt_try_new(Some("America/New_York")).unwrap(),
    ];
    for zone in zones {
        let values = Series::new("Timestamp".into(), [-1_i64, 1]);
        let series = values
            .i64()
            .unwrap()
            .clone()
            .into_datetime(TimeUnit::Nanoseconds, zone)
            .into_series();
        let id = saved_case(&store, series);
        let stats = ops::stats::column_stats(
            &store,
            serde_json::from_value(json!({"projectId":id,"column":"c000001"})).unwrap(),
        )
        .unwrap();
        assert_eq!(stats.kind, "datetime");
        assert_eq!((stats.missing, stats.unique), (0, 2));
        assert_eq!(
            stats
                .top
                .iter()
                .map(|value| (value.value.as_str(), value.count))
                .collect::<Vec<_>>(),
            [
                ("1969-12-31T23:59:59.999999999Z", 1),
                ("1970-01-01T00:00:00.000000001Z", 1),
            ]
        );
        let derived = open_nearby_csv(
            &store,
            OpenNearbyCsvPayload {
                expected_datetime_formats: Default::default(),
                project_id: id,
                row_index: 0,
                column_id: "c000001".into(),
                minutes: 5,
            },
            &JobContext::none(),
        )
        .unwrap();
        let path = derived.meta.source_path.unwrap();
        let mut csv = csv::Reader::from_path(path).unwrap();
        let rows = csv.records().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(
            rows[0].iter().collect::<Vec<_>>(),
            ["1", "1969-12-31T23:59:59.999999999Z"]
        );
        assert_eq!(
            rows[1].iter().collect::<Vec<_>>(),
            ["2", "1970-01-01T00:00:00.000000001Z"]
        );
    }
}

#[test]
fn group_and_diff_keys_keep_the_same_dates_across_storage_units() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let ns = saved_case(&store, timestamp_series(TimeUnit::Nanoseconds));
    let ms = saved_case(&store, timestamp_series(TimeUnit::Milliseconds));
    let column = "c000001";
    for (a, b) in [(ns, ms), (ms, ns)] {
        let groups = ops::group::group_tree(
            &store,
            serde_json::from_value(json!({"projectId":a,"groupColumns":[column]})).unwrap(),
        )
        .unwrap();
        let mut expected = Vec::new();
        for node in groups.nodes {
            if node.value.is_null() {
                continue;
            }
            assert_eq!(node.value.as_str(), Some(node.label.as_str()));
            expected.push(node.label);
        }
        assert_eq!(expected.len(), 3);
        let diff = ops::diff::diff_projects(
            &store,
            serde_json::from_value(json!({"projectIdA":a,"projectIdB":b,"keyColumns":[column]}))
                .unwrap(),
        )
        .unwrap();
        let mut actual: Vec<_> = diff
            .entries
            .iter()
            .filter_map(|entry| {
                assert_eq!(entry.status, "same");
                entry.key[column].as_str()
            })
            .collect();
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected);
    }
}

#[test]
fn diff_keys_distinguish_non_finite_measurements_from_null() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let id = saved_case(
        &store,
        Series::new(
            "value".into(),
            [
                Some(f64::NAN),
                Some(f64::INFINITY),
                Some(f64::NEG_INFINITY),
                None,
                Some(1.25),
            ],
        ),
    );
    let column = "c000001";
    let diff = ops::diff::diff_projects(
        &store,
        serde_json::from_value(json!({"projectIdA":id,"projectIdB":id,"keyColumns":[column]}))
            .unwrap(),
    )
    .unwrap();
    let keys: Vec<_> = diff.entries.iter().map(|e| e.key[column].clone()).collect();
    assert_eq!(keys.len(), 5);
    for expected in [
        json!("NaN"),
        json!("inf"),
        json!("-inf"),
        json!(null),
        json!(1.25),
    ] {
        assert!(keys.contains(&expected), "{keys:?}");
    }
}

#[test]
fn modern_source_strings_keep_their_spelling_and_numeric_text_is_not_an_epoch() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let raw = " 2026/11/14 12:4:5,123456789 +0900 ";
    let id = saved_case(
        &store,
        Series::new(
            "Timestamp".into(),
            [Some(raw), Some("1700000000"), Some("not a date"), None],
        ),
    );
    let result = ops::time::time_analysis(
        &store,
        serde_json::from_value(json!({"projectId":id,"column":"c000001","asDatetime":true}))
            .unwrap(),
    )
    .unwrap();
    assert_eq!((result.missing, result.invalid), (1, 2));
    assert_eq!(result.sessions.len(), 1);
    assert_eq!(result.sessions[0].start, raw);
    assert_eq!(result.sessions[0].end, raw);
}
