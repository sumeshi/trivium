//! T25: auxiliary analysis uses the applied QuerySpec.
//!
//! Column stats, histograms, and time analysis must not silently ignore the
//! bookmark-only or explicit search-column scope shown by the table.

use trivium_engine::annotation::AnnotationPatch;
use std::fs;
use std::path::PathBuf;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::ops;
use trivium_engine::ops::flags::{update_annotation, UpdateAnnotationPayload};
use trivium_engine::ops::histogram::HistogramPayload;
use trivium_engine::ops::projects::CreateProjectPayload;
use trivium_engine::ops::rows::QuerySpec;
use trivium_engine::ops::stats::ColumnStatsPayload;
use trivium_engine::ops::time::TimeAnalysisPayload;
use trivium_engine::store::ProjectsStore;

use crate::common;

fn setup() -> (
    PathBuf,
    ProjectsStore,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let root = std::env::temp_dir().join(format!("trivium-panel-scope-{}", Uuid::new_v4()));
    fs::create_dir_all(&root).expect("failed to create temp dir");
    let path = root.join("panels.csv");
    let body = "id,group,ts\n\
                row0,alpha,2024-01-01T00:00:01\n\
                row1,alpha,2024-01-01T00:00:02\n\
                row2,beta,2024-01-01T00:00:03\n\
                row3,beta,2024-01-01T00:00:04\n\
                row4,alpha,2024-01-01T00:00:05\n\
                row5,beta,2024-01-01T00:00:06\n";
    fs::write(&path, body).expect("failed to write fixture");
    let store = ProjectsStore::new(root.clone()).expect("failed to create store");
    let id = ops::projects::create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().to_string(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .expect("failed to create project")
    .meta
    .id;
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
    let (root, store, id, ids) = setup();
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

    let _ = fs::remove_dir_all(root);
}
