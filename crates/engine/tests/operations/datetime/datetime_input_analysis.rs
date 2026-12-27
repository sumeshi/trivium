use std::fs;

use serde_json::json;
use trivium_engine::{
    error::AppError,
    jobs::{queue_job, request_cancel, JobContext, JobKind},
    ops::{
        cell::get_comparison_rows,
        group::{group_tree, open_group_csv},
        histogram::histogram,
        nearby::{open_nearby_csv, OpenNearbyCsvPayload},
        projects::{
            create_project,
            datetime_format::{
                preview_datetime_format, preview_datetime_format_with_job,
                preview_datetime_samples, save_datetime_format, DateTimeFormatRequest,
            },
        },
        rows::query_project_rows_bounded,
        surround::{surrounding_rows, SurroundMode, SurroundingRowsPayload},
        time::time_analysis,
    },
    project_io::PROJECT_BATCH_ROWS,
    store::ProjectsStore,
};

use crate::common;

#[test]
fn configured_input_interpretation_is_shared_by_temporal_operations() {
    const PATTERN: &str = "dd/MM/yyyy HH:mm:ss.SSSSSSSSSZ";
    const ANCHOR: &str = "03/12/2026 09:00:00.000000001+09:00";
    const LOWER: &str = "02/12/2026 23:59:00.000000001Z";
    const BEFORE_LOWER: &str = "02/12/2026 23:59:00.000000000Z";
    const UPPER: &str = "03/12/2026 00:01:00.000000001Z";
    let records = [
        (ANCHOR, "keep"),
        (LOWER, "keep"),
        (BEFORE_LOWER, "keep"),
        ("2026-12-03T00:00:00.000000002Z", "skip"),
        ("", "skip"),
        (UPPER, "keep"),
    ];

    let directory = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(directory.path().join("workspace")).unwrap();
    for extension in ["csv", "jsonl"] {
        let path = directory.path().join(format!("source.{extension}"));
        let mut input = if extension == "csv" {
            "time,other,group\n".to_owned()
        } else {
            String::new()
        };
        for (timestamp, group) in records {
            let row = if extension == "csv" {
                format!("{timestamp},20261203,{group}")
            } else {
                json!({"time": timestamp, "other": "20261203", "group": group}).to_string()
            };
            input.push_str(&row);
            input.push('\n');
        }
        fs::write(&path, input).unwrap();
        let source = create_project(&store, common::import_payload(&path))
            .unwrap()
            .meta;
        let column = |label: &str| {
            &source
                .columns
                .iter()
                .find(|col| col.label == label)
                .unwrap()
                .id
        };
        let time_column = column("time");
        let group_column = column("group");
        for (column_id, pattern) in [(time_column, PATTERN), (column("other"), "yyyyMMdd")] {
            save_datetime_format(
                &store,
                DateTimeFormatRequest {
                    project_id: source.id,
                    column_id: column_id.clone(),
                    pattern: Some(pattern.into()),
                },
                None,
            )
            .unwrap();
        }

        let timeline = histogram(
            &store,
            serde_json::from_value(json!({
                "projectId": source.id, "column": time_column, "buckets": 1,
                "range": {"min": "2026-12-02T23:59:00.000000001Z", "max": "2026-12-03T00:01:00.000000001Z"},
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(timeline.kind, "datetime");
        assert_eq!(
            (timeline.missing, timeline.invalid, timeline.outside),
            (1, 1, 1)
        );
        assert_eq!(timeline.buckets[0].count, 3);

        let time = time_analysis(
            &store,
            serde_json::from_value(json!({"projectId": source.id, "column": time_column})).unwrap(),
        )
        .unwrap();
        assert_eq!((time.missing, time.invalid), (1, 1));
        let session = &time.sessions[0];
        assert_eq!(session.count, 4);
        assert_eq!(session.start, BEFORE_LOWER);
        assert_eq!(session.end, UPPER);
        assert_eq!(session.duration_nanos, "120000000001");

        let grouping = group_tree(
            &store,
            serde_json::from_value(json!({
                "projectId": source.id, "groupColumns": [group_column], "timeColumn": time_column,
            }))
            .unwrap(),
        )
        .unwrap();
        let group = grouping
            .nodes
            .iter()
            .find(|node| node.label == "keep")
            .unwrap();
        assert_eq!(group.first.as_ref().unwrap().row_index, 2);
        let last = group.last.as_ref().unwrap();
        assert_eq!(
            (last.row_index, last.timestamp.as_str()),
            (5, "2026-12-03T00:01:00.000000001Z")
        );
        let calendar = group_tree(
            &store,
            serde_json::from_value(json!({
                "projectId": source.id, "groupColumns": [time_column], "groupGranularities": ["day"],
                "condition": {"column": group_column, "op": "eq", "values": ["keep"], "negated": false},
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            calendar
                .nodes
                .iter()
                .map(|node| (node.label.as_str(), node.count))
                .collect::<Vec<_>>(),
            [("2026-12-02", 2), ("2026-12-03", 2)]
        );

        for (keys, granularities) in [
            (vec![time_column], vec![]),
            (vec![column("other"), time_column], vec!["day", "exact"]),
        ] {
            let grouped = open_group_csv(
                &store,
                serde_json::from_value(json!({
                    "projectId": source.id, "groupColumns": keys, "groupGranularities": granularities,
                    "timeColumn": time_column,
                    "condition": {"column": group_column, "op": "eq", "values": ["keep"]},
                })).unwrap(),
                &JobContext::none(),
            ).unwrap().meta;
            let ids = common::column_ids(&store, grouped.id);
            let time = &ids[&source.columns[0].source];
            let settings = grouped.datetime_formats.unwrap();
            assert_eq!(settings.len(), 1);
            assert_eq!(settings[time], PATTERN);
            let rows = common::rows(&store, grouped.id);
            assert_eq!(rows.len(), 4);
            for row in rows {
                let timestamp = &row.cells[time];
                let first = &row.cells[&ids["First seen"]];
                assert!(timestamp.datetime_nanos.is_some());
                assert_eq!(timestamp.datetime_nanos, first.datetime_nanos);
            }
        }

        let surround = surrounding_rows(
            &store,
            SurroundingRowsPayload {
                project_id: source.id,
                row_index: 0,
                column: time_column.clone(),
                mode: SurroundMode::Window,
                count: 60,
            },
        )
        .unwrap();
        assert_eq!(
            surround
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            [1, 0, 5]
        );
        assert_eq!(
            common::cell_text(&surround.rows[1], time_column),
            Some(ANCHOR)
        );
        assert!(surround.rows[1].cells[time_column].datetime_nanos.is_some());

        let nearby = open_nearby_csv(
            &store,
            OpenNearbyCsvPayload {
                expected_datetime_formats: Default::default(),
                project_id: source.id,
                row_index: 0,
                column_id: time_column.clone(),
                minutes: 1,
            },
            &JobContext::none(),
        )
        .unwrap()
        .meta;
        let derived = |label: &str| {
            &nearby
                .columns
                .iter()
                .find(|col| col.label == label)
                .unwrap()
                .id
        };
        let settings = nearby.datetime_formats.as_ref().unwrap();
        assert_eq!(settings.len(), 2);
        assert_eq!(settings[derived("time")], PATTERN);
        assert_eq!(settings[derived("other")], "yyyyMMdd");
        let rows = common::rows(&store, nearby.id);
        assert_eq!(
            rows.iter()
                .map(|row| common::cell_text(row, derived("Source row")))
                .collect::<Vec<_>>(),
            [Some("2"), Some("1"), Some("6")]
        );
        assert_eq!(common::cell_text(&rows[1], derived("time")), Some(ANCHOR));
        assert!(rows[1].cells[derived("time")].datetime_nanos.is_some());
    }
}

#[test]
fn saved_named_month_format_matches_preview_and_reset_restores_auto() {
    const PATTERN: &str = "d-MMM-yy h:mm:ss a";
    let directory = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(directory.path().join("workspace")).unwrap();
    let path = directory.path().join("named.csv");
    let source = "time\n4-Dec-26 9:30:00 AM\n[04/Dec/2026:19:00:00 +0900]\n";
    fs::write(&path, source).unwrap();
    let project_id = common::import(&store, &path);
    let column_id = common::column_ids(&store, project_id)["time"].clone();
    let request = |pattern: Option<&str>| DateTimeFormatRequest {
        project_id,
        column_id: column_id.clone(),
        pattern: pattern.map(str::to_owned),
    };
    let values: Vec<_> = preview_datetime_format(&store, request(None))
        .unwrap()
        .samples
        .into_iter()
        .map(|sample| sample.text)
        .collect();
    let draft = preview_datetime_samples("d-MMM-", &values).unwrap();
    assert!(draft.error.is_some());
    assert_eq!(draft.samples[0].text, values[0]);
    assert!(draft.samples.iter().all(|s| s.iso.is_none()));
    for (pattern, expected, matched, iso) in [
        (Some(PATTERN), None, 0, "2026-12-04T09:30:00Z"),
        (None, Some(PATTERN), 1, "2026-12-04T10:00:00Z"),
    ] {
        let preview = preview_datetime_format(&store, request(pattern)).unwrap();
        assert!(preview.error.is_none());
        if let Some(pattern) = pattern {
            let cached = preview_datetime_samples(pattern, &values).unwrap();
            assert_eq!(cached.samples[matched].iso, preview.samples[matched].iso);
        }
        assert_eq!(preview.samples[matched].iso.as_deref(), Some(iso));
        assert_eq!(preview.samples[1 - matched].iso, None);
        save_datetime_format(&store, request(pattern), expected).unwrap();
        let analysis = time_analysis(
            &store,
            serde_json::from_value(json!({
                "projectId": project_id, "column": column_id, "asDatetime": true,
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(analysis.invalid, 1);
        assert_eq!(analysis.sessions[0].start_utc, iso);
    }
    assert_eq!(fs::read_to_string(path).unwrap(), source);
}

#[test]
fn sparse_dates_match_across_preview_bounded_pages_and_comparisons() {
    let directory = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(directory.path().join("workspace")).unwrap();
    let path = directory.path().join("sparse.csv");
    let mut input = String::from("id,time,blank\n");
    for index in 0..=4 * PROJECT_BATCH_ROWS {
        let text = match index {
            128 => "2026-04-12",
            i if i == 2 * PROJECT_BATCH_ROWS => "invalid",
            i if i == 4 * PROJECT_BATCH_ROWS => "2026-12-04",
            _ => "",
        };
        input.push_str(&format!("{index},{text}, \n"));
    }
    fs::write(&path, input).unwrap();
    let source = create_project(
        &store,
        serde_json::from_value(json!({"path": path})).unwrap(),
    )
    .unwrap()
    .meta;
    let ids = common::column_ids(&store, source.id);
    let request = |column: &str| DateTimeFormatRequest {
        project_id: source.id,
        column_id: ids[column].clone(),
        pattern: Some("yyyy-dd-MM".into()),
    };
    let preview = |column: &str| {
        preview_datetime_format(&store, request(column))
            .unwrap()
            .samples
    };
    let samples = preview("time");
    assert_eq!(samples.len(), 3);
    assert_eq!(samples[0].iso.as_deref(), Some("2026-12-04T00:00:00Z"));
    assert_eq!(samples[1].text, "invalid");
    assert_eq!(samples[1].iso, None);
    assert_eq!(samples[2].iso.as_deref(), Some("2026-04-12T00:00:00Z"));
    assert!(preview("blank").is_empty());
    assert_eq!(preview("id").len(), 8);

    save_datetime_format(&store, request("time"), None).unwrap();
    let job = JobContext::none();
    let query = json!({"projectId": source.id, "search": "2026-", "searchColumns": [ids["time"]]});
    let time = &ids["time"];
    let page = query_project_rows_bounded(
        &store,
        serde_json::from_value(query).unwrap(),
        Some(std::slice::from_ref(time)),
        &job,
    )
    .unwrap();
    let selection = json!({"projectId": source.id, "scope": "selected",
        "rowIndices": [4 * PROJECT_BATCH_ROWS, 128], "ignoredColumns": [ids["id"], ids["blank"]]});
    let compared =
        get_comparison_rows(&store, serde_json::from_value(selection).unwrap(), &job).unwrap();
    assert_eq!(page.rows.len(), 2);
    for (position, sample) in [(0, &samples[0]), (1, &samples[2])] {
        let row = &page.rows[position];
        let other = &compared[1 - position];
        assert_eq!(row.row_index, other.index);
        assert_eq!(row.cells, other.cells);
        let nanos = chrono::DateTime::parse_from_rfc3339(sample.iso.as_ref().unwrap())
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert_eq!(row.cells[time].datetime_nanos, Some(nanos.to_string()));
    }
}

#[test]
fn preview_datetime_format_honors_job_cancellation() {
    let directory = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(directory.path().join("workspace")).unwrap();
    let path = directory.path().join("dates.csv");
    fs::write(&path, "time\n2026-01-01\n2026-01-02\n").unwrap();
    let source = create_project(
        &store,
        serde_json::from_value(json!({"path": path})).unwrap(),
    )
    .unwrap()
    .meta;
    let guard = queue_job(JobKind::Analysis, Some(source.id)).unwrap();
    request_cancel(guard.id());
    let job = JobContext::with_job(guard, None);
    let error = preview_datetime_format_with_job(
        &store,
        DateTimeFormatRequest {
            project_id: source.id,
            column_id: source.columns[0].id.clone(),
            pattern: None,
        },
        &job,
    )
    .unwrap_err();
    assert!(matches!(error, AppError::Cancelled), "{error}");
}
