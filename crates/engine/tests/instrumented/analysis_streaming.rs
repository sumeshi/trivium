//! Scope parity and actual projected decoding through the public engine APIs.
use crate::common;
use std::collections::HashMap;
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;
use trivium_engine::{
    jobs::JobContext,
    ops::{
        self,
        export::ExportProjectPayload,
        flags::{update_annotation, UpdateAnnotationPayload},
        rows::{QueryRowsPayload, QuerySpec},
        stats::ColumnStatsPayload,
    },
    project_io::{
        project_full_reads, project_read_stats, reset_project_read_counters,
        reset_project_read_stats, PROJECT_BATCH_ROWS,
    },
    store::ProjectsStore,
};

#[test]
fn analyses_and_sorted_export_share_cached_scope_and_decode_only_requested_columns() {
    let _guard = common::serial();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    let mut csv = csv::Writer::from_path(&path).unwrap();
    csv.write_record(["id", "cohort", "rank", "ts", "unused"])
        .unwrap();
    const ROWS: usize = 20001;
    for row in 0..ROWS {
        csv.write_record([
            format!("row-{row}"),
            if row % 3 == 0 {
                "keep".into()
            } else {
                "drop".into()
            },
            format!("{:05}", (row * 3571) % ROWS),
            format!(
                "2024-01-01T00:{:02}:{:02}.{:09}",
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
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index: row,
                patch: AnnotationPatch {
                    flag: Some("critical".into()),
                    memo: Some(Some(format!("memo {row}\n\"quoted\""))),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    let spec = QuerySpec {
        filters: QueryFilters {
            search: Some("keep".into()),
            search_columns: Some(vec![common::id(&ids, "cohort")]),
            ..Default::default()
        },
        sort_key: Some(common::id(&ids, "rank")),
        sort_direction: Some("desc".into()),
    };
    let query = ops::rows::query_project_rows(
        &store,
        QueryRowsPayload {
            project_id: id,
            spec: spec.clone(),
            offset: Some(0),
            limit: Some(10),
        },
    )
    .unwrap();
    assert_eq!(query.total_filtered_rows, 6667);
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
            allow_overwrite: false,
            project_id: id,
            destination: destination.to_string_lossy().into(),
            scope: None,
            spec: spec.clone(),
            columns: Some(vec![common::id(&ids, "id"), common::id(&ids, "rank")]),
            row_indices: None,
            include_annotations: None,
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
    reset_project_read_stats();
    let selected = root.path().join("selected.csv");
    let first = query.rows[0].row_index;
    let result = ops::export::export_project(
        &store,
        ExportProjectPayload {
            allow_overwrite: false,
            project_id: id,
            destination: selected.to_string_lossy().into(),
            scope: Some("selected".into()),
            spec,
            columns: Some(Vec::new()),
            row_indices: Some(vec![first, first]),
            include_annotations: Some(true),
        },
    )
    .unwrap();
    assert_eq!(
        result.rows, 1,
        "selection deduplicates source IDs and supports annotation-only output"
    );
    assert_eq!(project_read_stats().decoded_rows, 1);
}
