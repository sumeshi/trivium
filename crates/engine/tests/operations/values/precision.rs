use crate::common;
use std::fs;
use trivium_engine::ops::{
    export::export_project,
    rows::{QueryFilters, QuerySpec},
};

#[test]
fn sort_search_and_export_keep_i64_max_precision() {
    let (root, store) = common::workspace();
    // Descending input exposes a sort that treats adjacent integers as a floating-point tie.
    let path = root.path().join("bigint.csv");
    fs::write(
        &path,
        "ts,eventid\n\
                2024-01-01T00:00:01,9223372036854775807\n\
                2024-01-01T00:00:02,9223372036854775806\n\
                2024-01-01T00:00:03,5\n",
    )
    .unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    let event_id = &ids["eventid"];

    let sorted = common::query(
        &store,
        id,
        QuerySpec {
            sort_key: Some(event_id.clone()),
            sort_direction: Some("asc".into()),
            ..Default::default()
        },
    );
    let values: Vec<_> = sorted
        .rows
        .iter()
        .map(|row| common::cell_text(row, event_id).unwrap())
        .collect();
    assert_eq!(values, ["5", "9223372036854775806", "9223372036854775807"]);

    let hits = common::query(
        &store,
        id,
        common::filtered(QueryFilters {
            search: Some("9223372036854775807".into()),
            ..Default::default()
        }),
    );
    assert_eq!(hits.total_filtered_rows, 1);
    assert_eq!(common::row_ids(&hits), [0]);

    let destination = root.path().join("export.csv");
    export_project(&store, common::export_payload(id, &destination)).unwrap();
    let (headers, rows) = common::read_csv(&destination);
    let column = common::column_index(&headers, "eventid");
    let exported: Vec<_> = rows.iter().map(|row| row[column].as_str()).collect();
    assert_eq!(
        exported,
        ["9223372036854775807", "9223372036854775806", "5"]
    );
    assert!(!rows
        .iter()
        .flatten()
        .any(|v| v.contains("9223372036854776000")));
}
