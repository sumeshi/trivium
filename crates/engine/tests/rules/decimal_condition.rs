//! Exact decimal ordering is shared by filtering, histogram bounds and sort.
use std::{collections::HashMap, fs};
use trivium_engine::ops::rows::QueryFilters;

use polars::prelude::*;
use serde_json::json;
use trivium_engine::{
    analysis::histogram::{histogram_series_annotated, histogram_series_ranged},
    condition::{Condition, Node, Op},
    jobs::JobContext,
    ops::{
        self,
        rows::{resolve_target, QuerySpec},
    },
    store::ProjectsStore,
};

use crate::common;

fn predicate(column: &str, op: Op, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.into(),
        op,
        values: vec![value.into()],
        negated: false,
    })
}

#[test]
fn unparseable_numeric_sources_do_not_match_but_invalid_bounds_remain_errors() {
    for invalid in ["", " ", "NaN", "Infinity", "not numeric", "1.2.3", "1e"] {
        for (source, value) in [(invalid, "0"), ("1.5", invalid)] {
            let frame = DataFrame::new_infer_height(vec![Series::new("n".into(), [source]).into()])
                .unwrap();
            let spec = QuerySpec {
                filters: QueryFilters {
                    condition: Some(predicate("n", Op::Ge, value)),
                    ..Default::default()
                },
                ..Default::default()
            };
            let result = resolve_target(
                &frame,
                &spec,
                &["n".into()],
                &HashMap::new(),
                &JobContext::none(),
            );
            if value == invalid {
                assert!(result.is_err(), "source={source:?} value={value:?}");
            } else {
                assert!(result.unwrap().filtered.is_empty(), "source={source:?}");
            }
        }
    }
}

#[test]
fn float_histograms_keep_single_values_inclusive_and_large_bounds_finite() {
    for series in [
        Series::new("n".into(), ["1.5"; 3]),
        Series::new("n".into(), [1.5_f64; 3]),
    ] {
        let frame = DataFrame::new_infer_height(vec![series.clone().into()]).unwrap();
        for range in [None, Some(("1.5", "1.5"))] {
            for histogram in [
                histogram_series_ranged("n", &series, &[0, 1, 2], 3, range).unwrap(),
                histogram_series_annotated(
                    "n",
                    &series,
                    &[0, 1, 2],
                    3,
                    range,
                    &HashMap::new(),
                    false,
                )
                .unwrap(),
            ] {
                for (index, bucket) in histogram.buckets.iter().enumerate() {
                    assert_eq!(bucket.end_inclusive, index == 0);
                    let spec = QuerySpec {
                        filters: QueryFilters {
                            condition: Some(Node::Group(trivium_engine::condition::Group {
                                kind: trivium_engine::condition::GroupKind::And,
                                children: vec![
                                    predicate("n", Op::Ge, &bucket.start),
                                    predicate(
                                        "n",
                                        if bucket.end_inclusive { Op::Le } else { Op::Lt },
                                        &bucket.end,
                                    ),
                                ],
                            })),
                            ..Default::default()
                        },
                        ..Default::default()
                    };
                    let target = resolve_target(
                        &frame,
                        &spec,
                        &["n".into()],
                        &HashMap::new(),
                        &JobContext::none(),
                    )
                    .unwrap();
                    assert_eq!(target.filtered.len() as u64, bucket.count, "{bucket:?}");
                }
            }
        }
    }
    let series = Series::new("n".into(), ["1e307", "1e308"]);
    let histogram = histogram_series_ranged("n", &series, &[0, 1], 50, None).unwrap();
    assert!(histogram.buckets.iter().all(|bucket| bucket
        .start
        .parse::<f64>()
        .unwrap()
        .is_finite()
        && bucket.end.parse::<f64>().unwrap().is_finite()));
}

#[test]
fn exact_exponents_beyond_f64_range_are_numeric_across_validation_analysis_queries_and_sort() {
    use trivium_engine::ops::value_validation::{
        validate_condition_values, ValidateConditionValuesPayload,
    };
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("exponents.csv");
    fs::write(&path, "n\n1e308\n1e309\n1e400\n").unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let project_id = common::import(&store, &path);
    let column = common::id(&common::column_ids(&store, project_id), "n");
    let validation = validate_condition_values(ValidateConditionValuesPayload {
        kind: "float".into(),
        op: Op::Ge,
        values: vec!["1e308".into(), "1e309".into(), "1e400".into()],
    })
    .unwrap();
    assert!(validation.valid);

    let stats = ops::stats::column_stats(
        &store,
        serde_json::from_value(json!({"projectId": project_id, "column": column})).unwrap(),
    )
    .unwrap();
    assert_eq!(
        (stats.kind.as_str(), stats.unique, stats.missing),
        ("float", 3, 0)
    );
    let histogram = ops::histogram::histogram(
        &store,
        serde_json::from_value(json!({
            "projectId": project_id, "column": column, "buckets": 3
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(histogram.kind, "float");
    assert_eq!(
        (histogram.missing, histogram.invalid, histogram.outside),
        (0, 0, 0)
    );
    assert_eq!(
        histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        3
    );
    let ordered = ops::rows::query_project_rows(
        &store,
        serde_json::from_value(json!({
            "projectId": project_id,
            "condition": {"column": column, "op": "ge", "values": ["1e309"]}
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        ordered
            .rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    for (direction, expected) in [("asc", vec![0, 1, 2]), ("desc", vec![2, 1, 0])] {
        let sorted = ops::rows::query_project_rows(
            &store,
            serde_json::from_value(json!({
                "projectId": project_id, "sortKey": column, "sortDirection": direction
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            sorted
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            expected,
            "{direction}"
        );
    }
}

#[test]
fn decimal_ordering_keeps_digits_exponents_and_integer_boundaries_exact() {
    let frame = DataFrame::new_infer_height(vec![Series::new(
        "n".into(),
        [
            Some("-2.5"),
            Some("-0"),
            Some("0.1"),
            Some("1.5"),
            Some("1.500000000000000000001"),
            Some("2.5"),
            Some("10"),
            Some("1e1"),
            Some("170141183460469231731687303715884105728"),
            Some("170141183460469231731687303715884105729"),
            None,
            Some("9007199254740993.000000000000000000"),
            Some("9007199254740993.000000000000000001"),
            Some("1.50"),
        ],
    )
    .into()])
    .unwrap();
    for (op, value, expected) in [
        (Op::Ge, "1.5", vec![3, 4, 5, 6, 7, 8, 9, 11, 12, 13]),
        (Op::Gt, "1.5", vec![4, 5, 6, 7, 8, 9, 11, 12]),
        (Op::Lt, "1.5", vec![0, 1, 2]),
        (Op::Le, "1.5", vec![0, 1, 2, 3, 13]),
        (Op::Ge, "0", vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13]),
        (
            Op::Gt,
            "9007199254740993.000000000000000000",
            vec![8, 9, 12],
        ),
        (Op::Gt, "170141183460469231731687303715884105728", vec![9]),
        (Op::Lt, "-2.500000000000000000001", vec![]),
        (Op::Eq, "1.5", vec![3]),
        (Op::Eq, "1e1", vec![7]),
        (
            Op::Ne,
            "1.5",
            vec![0, 1, 2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13],
        ),
        (Op::In, "1.50", vec![13]),
    ] {
        let spec = QuerySpec {
            filters: QueryFilters {
                condition: Some(predicate("n", op, value)),
                ..Default::default()
            },
            ..Default::default()
        };
        let target = resolve_target(
            &frame,
            &spec,
            &["n".into()],
            &HashMap::new(),
            &JobContext::none(),
        )
        .unwrap();
        assert_eq!(target.filtered, expected, "{op:?} {value}");
    }
    // Native float columns from older projects use their existing source text
    // adapter too, without turning string-backed CSV values into f64.
    let frame =
        DataFrame::new_infer_height(vec![Series::new("n".into(), [0.1_f64, 1.5, 2.5]).into()])
            .unwrap();
    let target = resolve_target(
        &frame,
        &QuerySpec {
            filters: QueryFilters {
                condition: Some(predicate("n", Op::Ge, "1.5")),
                ..Default::default()
            },
            ..Default::default()
        },
        &["n".into()],
        &HashMap::new(),
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(target.filtered, [1, 2]);
}

#[test]
fn decimal_histogram_bounds_query_export_and_bulk_resolve_the_same_rows() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("decimals.csv");
    fs::write(&source, "n\n0.1\n1.5\n2.5\n").unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let project = ops::projects::create_project(
        &store,
        serde_json::from_value(json!({"path":source})).unwrap(),
    )
    .unwrap();
    let id = project.meta.id;
    let n = common::id(&common::column_ids(&store, id), "n");
    let histogram = ops::histogram::histogram(
        &store,
        serde_json::from_value(json!({
            "projectId":id,"column":n,"buckets":2,
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(histogram.kind, "float");
    for bucket in &histogram.buckets {
        let condition = json!({"kind":"and","children":[
            {"column":n,"op":"ge","values":[bucket.start]},
            {"column":n,"op":if bucket.end_inclusive {"le"} else {"lt"},"values":[bucket.end]},
        ]});
        let query = ops::rows::query_project_rows(
            &store,
            serde_json::from_value(json!({
                "projectId":id,"condition":condition,
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(query.total_filtered_rows as u64, bucket.count);
    }
    let bucket = &histogram.buckets[1];
    let condition = json!({"kind":"and","children":[
        {"column":n,"op":"ge","values":[bucket.start]},
        {"column":n,"op":"le","values":[bucket.end]},
    ]});
    let destination = root.path().join("filtered.csv");
    let exported = ops::export::export_project(&store, serde_json::from_value(json!({
        "projectId":id,"destination":destination,"condition":condition,"includeAnnotations":false,
    })).unwrap()).unwrap();
    assert_eq!(exported.rows, 2);
    let values: Vec<_> = csv::Reader::from_path(&destination)
        .unwrap()
        .records()
        .map(|row| row.unwrap()[0].to_owned())
        .collect();
    assert_eq!(values, ["1.5", "2.5"]);

    let mut bulk =
        json!({"projectId":id,"target":"filtered","condition":condition,"flag":"critical"});
    let preview =
        ops::bulk::bulk_preview(&store, serde_json::from_value(bulk.clone()).unwrap()).unwrap();
    assert_eq!(preview.count, 2);
    bulk["previewToken"] = json!(preview.preview_token);
    assert_eq!(
        ops::bulk::bulk_update(&store, serde_json::from_value(bulk).unwrap())
            .unwrap()
            .updated,
        2
    );
    let flagged = ops::rows::query_project_rows(
        &store,
        serde_json::from_value(json!({
            "projectId":id,"flagFilter":"critical",
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        flagged
            .rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(fs::read_to_string(&source).unwrap(), "n\n0.1\n1.5\n2.5\n");
    drop(store);
    root.close().unwrap();
}
