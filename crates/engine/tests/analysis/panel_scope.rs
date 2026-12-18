//! T25: auxiliary analysis uses the applied QuerySpec.
//!
//! Column stats, histograms, and time analysis must not silently ignore the
//! bookmark-only or explicit search-column scope shown by the table.

use std::fs;
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::ops;
use trivium_engine::ops::flags::{update_annotation, UpdateAnnotationPayload};
use trivium_engine::ops::histogram::HistogramPayload;
use trivium_engine::ops::rows::QuerySpec;
use trivium_engine::ops::stats::ColumnStatsPayload;
use trivium_engine::ops::time::TimeAnalysisPayload;
use trivium_engine::store::ProjectsStore;

use crate::common;

fn setup() -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let (root, store) = common::workspace();
    let path = root.path().join("panels.csv");
    let body = "id,group,ts\n\
                row0,alpha,2024-01-01T00:00:01\n\
                row1,alpha,2024-01-01T00:00:02\n\
                row2,beta,2024-01-01T00:00:03\n\
                row3,beta,2024-01-01T00:00:04\n\
                row4,alpha,2024-01-01T00:00:05\n\
                row5,beta,2024-01-01T00:00:06\n";
    fs::write(&path, body).expect("failed to write fixture");
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    (root, store, id, ids)
}

fn bookmark(store: &ProjectsStore, id: Uuid, row_index: usize) {
    update_annotation(
        store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index,
            patch: AnnotationPatch {
                bookmarked: Some(true),
                ..Default::default()
            },
        },
    )
    .expect("bookmark failed");
}

#[test]
fn stats_histogram_and_time_follow_bookmark_and_search_scope() {
    let (_root, store, id, ids) = setup();
    let id_column = common::id(&ids, "id");
    let group_column = common::id(&ids, "group");
    let ts_column = common::id(&ids, "ts");

    bookmark(&store, id, 1);
    bookmark(&store, id, 4);

    let bookmarked = QuerySpec {
        filters: QueryFilters {
            bookmarked_only: Some(true),
            ..Default::default()
        },
        ..Default::default()
    };
    let stats = ops::stats::column_stats(
        &store,
        ColumnStatsPayload {
            project_id: id,
            column: id_column.clone(),
            rare_max: 1,
            spec: bookmarked.clone(),
        },
    )
    .expect("stats");
    assert_eq!(stats.unique, 2, "stats must cover only bookmarked rows");

    let histogram = ops::histogram::histogram(
        &store,
        HistogramPayload {
            as_datetime: false,
            tag_breakdown: false,
            project_id: id,
            column: ts_column.clone(),
            buckets: 6,
            filters: QueryFilters {
                bookmarked_only: Some(true),
                ..Default::default()
            },
            focus: false,
            range: None,
        },
    )
    .expect("histogram");
    assert_eq!(
        histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        2,
        "histogram must cover only bookmarked rows"
    );

    let time = ops::time::time_analysis(
        &store,
        TimeAnalysisPayload {
            as_datetime: false,
            project_id: id,
            column: ts_column.clone(),
            gap_seconds: 1,
            session_minutes: 30,
            burst_window_seconds: 60,
            burst_min: 10,
            filters: QueryFilters {
                bookmarked_only: Some(true),
                ..Default::default()
            },
        },
    )
    .expect("time analysis");
    let session_rows: u64 = time.sessions.iter().map(|span| span.count).sum();
    assert_eq!(
        session_rows, 2,
        "time analysis must cover only bookmarked rows"
    );

    // A search scoped to a column that does not contain the term yields no
    // rows, rather than falling back to the visible-column list.
    let scoped = QuerySpec {
        filters: QueryFilters {
            search: Some("alpha".to_string()),
            search_columns: Some(vec![id_column.clone()]),
            ..Default::default()
        },
        ..Default::default()
    };
    let scoped_stats = ops::stats::column_stats(
        &store,
        ColumnStatsPayload {
            project_id: id,
            column: group_column.clone(),
            rare_max: 1,
            spec: scoped,
        },
    )
    .expect("scoped stats");
    assert_eq!(scoped_stats.unique, 0);

    for (search_columns, expected) in [
        (None, 2),
        (Some(Vec::<String>::new()), 2),
        (Some(vec![group_column.clone()]), 2),
        (Some(vec![id_column]), 0),
    ] {
        let mut params = serde_json::json!({
            "projectId": id,
            "search": "alpha",
            "searchColumns": search_columns,
            "bookmarkedOnly": true,
            "column": ts_column,
        });
        let histogram =
            ops::histogram::histogram(&store, serde_json::from_value(params.clone()).unwrap())
                .unwrap();
        assert_eq!(
            histogram
                .buckets
                .iter()
                .map(|bucket| bucket.count)
                .sum::<u64>(),
            expected,
        );
        let time =
            ops::time::time_analysis(&store, serde_json::from_value(params.clone()).unwrap())
                .unwrap();
        assert_eq!(
            time.sessions.iter().map(|span| span.count).sum::<u64>(),
            expected
        );
        params.as_object_mut().unwrap().remove("column");
        params["groupColumns"] = serde_json::json!([group_column]);
        let grouped =
            ops::group::group_tree(&store, serde_json::from_value(params).unwrap()).unwrap();
        assert_eq!(grouped.total as u64, expected);
    }
}

#[test]
fn timeline_preview_and_output_intersect_tab_scope_with_an_all_column_literal() {
    use trivium_engine::jobs::JobContext;
    use trivium_engine::ops::logs::{
        count_log, open_logs_csv, LogInput, LogQuery, OpenLogsPayload,
    };

    let (root, store) = common::workspace();
    let path = root.path().join("vpn.csv");
    fs::write(
        &path,
        "time,user,status,other,other\n\
         2024-01-01T00:00:00Z,artex|x,deny,allow,\n\
         invalid,artex|x,allow,,\n\
         2024-01-01T00:00:02Z,artex,allow,,\n\
         2024-01-01T00:00:03Z,artex|x,allow,first,alice  host=pc2\n",
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let query = || LogQuery {
        project_id,
        time: Some(ids["time"].clone()),
        literal: "artex|x".into(),
        filters: QueryFilters {
            search: Some("allow".into()),
            search_columns: Some(vec![ids["status"].clone()]),
            ..Default::default()
        },
    };
    let job = JobContext::none();
    let count = count_log(&store, query(), &job).unwrap();
    assert_eq!(count.expected_count, 1);
    let result = open_logs_csv(
        &store,
        OpenLogsPayload {
            project_id,
            logs: vec![LogInput {
                query: query(),
                count,
                name: "vpn.csv".into(),
                fields: vec![ids["user"].clone(), ids["other"].clone()],
            }],
        },
        &job,
    )
    .unwrap();
    let columns = common::column_ids(&store, result.meta.id);
    let rows = common::rows(&store, result.meta.id);
    assert_eq!(rows.len(), 1);
    assert_eq!(common::cell_text(&rows[0], &columns["Row"]), Some("4"));
    assert_eq!(
        common::cell_text(&rows[0], &columns["Event"]),
        Some(r#"user=artex|x  other (column 5)="alice  host=pc2""#)
    );
}

#[test]
fn timeline_keeps_mixed_scalars_and_does_not_copy_hidden_fields_through_json_ancestors() {
    use trivium_engine::jobs::JobContext;
    use trivium_engine::ops::logs::{
        count_log, open_logs_csv, LogInput, LogQuery, OpenLogsPayload,
    };

    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    fs::write(&path, r#"{"time":"2024-01-01T00:00:00Z","event":{"actor":{"id":"hidden","user":"alice"}},"status":null}
{"time":"2024-01-01T00:00:01Z","event":{"actor":"bob"},"status":"null"}
{"time":"2024-01-01T00:00:02Z","event":"ping"}
{"time":"2024-01-01T00:00:03Z","status":"123","event":true}
{"time":"2024-01-01T00:00:04Z","status":123,"event":"true"}
{"time":"2024-01-01T00:00:05Z","status":[1],"event":"[1]"}
"#).unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let query = || LogQuery {
        project_id,
        time: Some(ids["/time"].clone()),
        literal: String::new(),
        filters: QueryFilters::default(),
    };
    let job = JobContext::none();
    let count = count_log(&store, query(), &job).unwrap();
    let fields = ["/event", "/event/actor", "/event/actor/user", "/status"]
        .map(|key| ids[key].clone())
        .to_vec();
    let result = open_logs_csv(
        &store,
        OpenLogsPayload {
            project_id,
            logs: vec![LogInput {
                query: query(),
                count,
                name: "events".into(),
                fields,
            }],
        },
        &job,
    )
    .unwrap();
    let columns = common::column_ids(&store, result.meta.id);
    let rows = common::rows(&store, result.meta.id);
    let event = |i: usize| common::cell_text(&rows[i], &columns["Event"]).unwrap();
    assert_eq!(event(0), "event/actor/user=alice  status=null");
    assert_eq!(event(1), r#"event/actor=bob  status="null""#);
    assert_eq!(event(2), "event=ping");
    assert_eq!(event(3), r#"event=true  status="123""#);
    assert_eq!(event(4), r#"event="true"  status=123"#);
    assert_eq!(event(5), r#"event="[1]"  status=[1]"#);
}
