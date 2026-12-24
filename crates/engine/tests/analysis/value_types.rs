//! JSON type tags stay consistent across stats, histograms and selections.
use std::fs;

use serde_json::json;
use trivium_engine::{models::CellKind, ops, store::ProjectsStore};

use crate::common;

#[test]
fn mixed_json_numbers_and_strings_keep_their_types_in_stats_and_histograms() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("mixed.jsonl");
    fs::write(&source, "{\"n\":0}\n{\"n\":\"0\"}\n").unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let project_id = common::import(&store, &source);
    let ids = common::column_ids(&store, project_id);
    let column = ids["/n"].clone();

    let loaded =
        ops::projects::load_project(&store, ops::projects::ProjectRequest { project_id }).unwrap();
    assert_eq!(loaded.column_kinds[&column], "string");

    let payload = json!({"projectId": project_id, "column": column});
    let stats =
        ops::stats::column_stats(&store, serde_json::from_value(payload.clone()).unwrap()).unwrap();
    assert_eq!(stats.kind, "string");
    assert_eq!((stats.unique, stats.missing), (2, 0));
    assert_eq!(stats.top.len(), 2);
    for item in &stats.top {
        assert_eq!((item.value.as_str(), item.count), ("0", 1));
        match item.value_kind {
            Some(CellKind::Int) => assert!(!item.quoted),
            Some(CellKind::String) => assert!(item.quoted),
            other => panic!("unexpected value kind: {other:?}"),
        }
    }

    let error =
        ops::histogram::histogram(&store, serde_json::from_value(payload).unwrap()).unwrap_err();
    assert!(
        error.to_string().contains("not numeric or datetime"),
        "{error}"
    );

    let filtered = |kind: &str| {
        json!({
            "projectId": project_id,
            "column": column,
            "condition": {"column": column, "op": "kind", "values": [kind]}
        })
    };
    let numeric_stats =
        ops::stats::column_stats(&store, serde_json::from_value(filtered("int")).unwrap()).unwrap();
    assert_eq!(numeric_stats.kind, "int");
    assert_eq!((numeric_stats.unique, numeric_stats.missing), (1, 0));
    assert_eq!(numeric_stats.top[0].value_kind, Some(CellKind::Int));
    assert!(!numeric_stats.top[0].quoted);
    let numeric_histogram =
        ops::histogram::histogram(&store, serde_json::from_value(filtered("int")).unwrap())
            .unwrap();
    assert_eq!(numeric_histogram.kind, "int");
    assert_eq!(numeric_histogram.missing, 0);
    assert_eq!(
        numeric_histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        1
    );

    let string_stats =
        ops::stats::column_stats(&store, serde_json::from_value(filtered("string")).unwrap())
            .unwrap();
    assert_eq!(string_stats.kind, "string");
    assert_eq!(string_stats.top[0].value_kind, Some(CellKind::String));
    assert!(string_stats.top[0].quoted);
    let error =
        ops::histogram::histogram(&store, serde_json::from_value(filtered("string")).unwrap())
            .unwrap_err();
    assert!(
        error.to_string().contains("not numeric or datetime"),
        "{error}"
    );
}

#[test]
fn tagged_json_integers_beyond_i128_stay_string_in_analysis() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("bigint.jsonl");
    fs::write(
        &source,
        "{\"big\":170141183460469231731687303715884105728,\"fits\":170141183460469231731687303715884105727}\n",
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let project_id = common::import(&store, &source);
    let ids = common::column_ids(&store, project_id);
    let loaded =
        ops::projects::load_project(&store, ops::projects::ProjectRequest { project_id }).unwrap();
    assert_eq!(loaded.column_kinds[&ids["/big"]], "string");
    assert_eq!(loaded.column_kinds[&ids["/fits"]], "int");

    let payload = json!({"projectId": project_id, "column": ids["/big"]});
    let stats =
        ops::stats::column_stats(&store, serde_json::from_value(payload.clone()).unwrap()).unwrap();
    assert_eq!(stats.kind, "string");
    assert_eq!(stats.missing, 0);
    assert_eq!(stats.unique, 1);
    let error =
        ops::histogram::histogram(&store, serde_json::from_value(payload).unwrap()).unwrap_err();
    assert!(
        error.to_string().contains("not numeric or datetime"),
        "{error}"
    );

    let fits = json!({"projectId": project_id, "column": ids["/fits"]});
    let histogram =
        ops::histogram::histogram(&store, serde_json::from_value(fits).unwrap()).unwrap();
    assert_eq!(histogram.kind, "int");
    assert_eq!(histogram.missing, 0);
    assert_eq!(
        histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        1
    );
}
