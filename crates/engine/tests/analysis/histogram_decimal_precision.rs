//! Histogram labels, membership and flags share exact numeric query semantics.
use std::{collections::HashMap, fs, path::PathBuf};

use polars::prelude::{NamedFrom, Series};
use serde_json::json;
use trivium_engine::{
    analysis::histogram::{
        histogram_series_annotated, histogram_series_ranged, Histogram, MAX_HISTOGRAM_BUCKETS,
    },
    models::FlagEntry,
    ops::{self, projects::CreateProjectPayload, rows::QueryRowsPayload},
    store::ProjectsStore,
};
use uuid::Uuid;

use crate::common;

struct Fixture {
    _root: tempfile::TempDir,
    store: ProjectsStore,
    id: Uuid,
    column: String,
    series: Series,
    flags: HashMap<usize, FlagEntry>,
    source: PathBuf,
    data: PathBuf,
    source_bytes: Vec<u8>,
    data_bytes: Vec<u8>,
}

impl Fixture {
    fn new(values: &[&str]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("decimals.csv");
        fs::write(&source, format!("n\n{}\n", values.join("\n"))).unwrap();
        let store = ProjectsStore::new(root.path().join("cases")).unwrap();
        let id = ops::projects::create_project(
            &store,
            CreateProjectPayload {
                path: source.to_string_lossy().into_owned(),
                import_options: None,
                description: None,
                delimiter: None,
                restore_annotations: None,
            },
        )
        .unwrap()
        .meta
        .id;
        let column = common::id(&common::column_ids(&store, id), "n");
        let flags = ["safe", "critical"]
            .into_iter()
            .enumerate()
            .map(|(row, flag)| {
                ops::flags::update_annotation(
                    &store,
                    serde_json::from_value(json!({"projectId":id,"row_index":row,"flag":flag}))
                        .unwrap(),
                )
                .unwrap();
                (
                    row,
                    FlagEntry {
                        flag: flag.into(),
                        memo: None,
                        tags: vec![],
                        bookmarked: false,
                    },
                )
            })
            .collect();
        let series = Series::new(column.as_str().into(), values);
        let data = store.project_dir(&id).join("data.parquet");
        let source_bytes = fs::read(&source).unwrap();
        let data_bytes = fs::read(&data).unwrap();
        Self {
            _root: root,
            store,
            id,
            column,
            series,
            flags,
            source,
            data,
            source_bytes,
            data_bytes,
        }
    }

    fn histogram(&self, buckets: usize, range: Option<(&str, &str)>) -> Result<Histogram, String> {
        let mut payload = json!({"projectId":self.id,"column":self.column,"buckets":buckets});
        if let Some((min, max)) = range {
            payload["range"] = json!({"min":min,"max":max});
        }
        ops::histogram::histogram(&self.store, serde_json::from_value(payload).unwrap())
            .map_err(|error| error.to_string())
    }

    fn assert_intervals(&self, histogram: &Histogram, annotated: bool) {
        assert_eq!(histogram.missing, 0);
        assert_eq!(histogram.invalid, 0);
        assert_eq!(
            histogram
                .buckets
                .iter()
                .map(|bucket| bucket.count)
                .sum::<u64>()
                + histogram.outside,
            self.series.len() as u64
        );
        for bucket in &histogram.buckets {
            let payload: QueryRowsPayload = serde_json::from_value(json!({
                "projectId":self.id,"limit":10,
                "condition":{"kind":"and","children":[
                    {"column":self.column,"op":"ge","values":[bucket.start]},
                    {"column":self.column,"op":if bucket.end_inclusive {"le"} else {"lt"},"values":[bucket.end]}
                ]}
            })).unwrap();
            let result = ops::rows::query_project_rows(&self.store, payload).unwrap();
            let ids = result
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>();
            assert_eq!(
                result.total_filtered_rows as u64, bucket.count,
                "{bucket:?}"
            );
            assert_eq!(bucket.flags.suspicious, 0);
            if annotated {
                assert_eq!(bucket.flags.safe, u64::from(ids.contains(&0)), "{bucket:?}");
                assert_eq!(
                    bucket.flags.critical,
                    u64::from(ids.contains(&1)),
                    "{bucket:?}"
                );
                assert_eq!(
                    bucket.flags.unflagged,
                    ids.iter()
                        .filter(|row| !self.flags.contains_key(row))
                        .count() as u64
                );
            } else {
                assert_eq!(bucket.flags.safe + bucket.flags.critical, 0);
                assert_eq!(bucket.flags.unflagged, bucket.count);
            }
        }
        assert_eq!(fs::read(&self.source).unwrap(), self.source_bytes);
        assert_eq!(fs::read(&self.data).unwrap(), self.data_bytes);
    }

    fn all_histograms(
        &self,
        buckets: usize,
        range: Option<(&str, &str)>,
    ) -> Vec<(Histogram, bool)> {
        let rows = (0..self.series.len()).collect::<Vec<_>>();
        vec![
            (
                histogram_series_ranged(&self.column, &self.series, &rows, buckets, range).unwrap(),
                false,
            ),
            (
                histogram_series_annotated(
                    &self.column,
                    &self.series,
                    &rows,
                    buckets,
                    range,
                    &self.flags,
                    false,
                )
                .unwrap(),
                true,
            ),
            (self.histogram(buckets, range).unwrap(), true),
        ]
    }
}

#[test]
fn decimal_bounds_returned_for_a_broader_scope_work_after_filtering_to_integers() {
    let fixture = Fixture::new(&["0.5", "1", "1.5"]);
    let broad = fixture.histogram(2, None).unwrap();
    assert_eq!(broad.kind, "float");
    let payload = json!({
        "projectId": fixture.id,
        "column": fixture.column,
        "buckets": 2,
        "condition": {"column": fixture.column, "op": "eq", "values": ["1"]},
        "range": {"min": broad.buckets[0].start, "max": broad.buckets[1].end},
    });
    let narrowed =
        ops::histogram::histogram(&fixture.store, serde_json::from_value(payload).unwrap())
            .unwrap();
    assert_eq!(narrowed.kind, "int");
    assert_eq!(narrowed.outside, 0);
    for (actual, original) in narrowed.buckets.iter().zip(&broad.buckets) {
        assert_eq!(actual.start, original.start);
        assert_eq!(actual.end, original.end);
        assert_eq!(actual.end_inclusive, original.end_inclusive);
    }
    assert_eq!(narrowed.buckets[0].count, 0);
    assert_eq!(narrowed.buckets[1].count, 1);
    assert_eq!(narrowed.buckets[1].flags.critical, 1);
}

#[test]
fn decimal_bounds_keep_exact_integer_membership_and_reject_invalid_ranges() {
    let fixture = Fixture::new(&[
        "9223372036854775806",
        "9223372036854775807",
        "9223372036854775808",
    ]);
    let min = "9223372036854775806.5";
    let max = "9223372036854775807.5";
    for (histogram, annotated) in fixture.all_histograms(2, Some((min, max))) {
        assert_eq!(histogram.kind, "int");
        assert_eq!(histogram.outside, 2);
        assert_eq!(histogram.buckets[0].count, 0);
        assert_eq!(histogram.buckets[1].count, 1);
        fixture.assert_intervals(&histogram, annotated);
    }
    let range = Some(("9223372036854775806", "9223372036854775808"));
    for (histogram, annotated) in fixture.all_histograms(4, range) {
        assert_eq!(histogram.kind, "int");
        assert_eq!(histogram.outside, 0);
        assert_eq!(histogram.buckets[0].end, "9223372036854775807");
        fixture.assert_intervals(&histogram, annotated);
    }
    for range in [(max, min), ("NaN", max), (min, "1e400")] {
        assert!(fixture.histogram(2, Some(range)).is_err(), "{range:?}");
    }
}

#[test]
fn explicit_decimal_ranges_keep_distinct_values_that_round_to_the_same_float() {
    for values in [
        ["0.1", "0.10000000000000000001"],
        ["-0.10000000000000000001", "-0.1"],
        ["9007199254740992.1", "9007199254740992.2"],
        ["1e-400", "2e-400"],
    ] {
        let fixture = Fixture::new(&values);
        for bound in values {
            for (histogram, annotated) in fixture.all_histograms(3, Some((bound, bound))) {
                assert_eq!(histogram.outside, 1, "{bound}: {histogram:?}");
                fixture.assert_intervals(&histogram, annotated);
            }
        }
    }
}

#[test]
fn reversed_exact_decimal_ranges_are_rejected_before_float_rounding() {
    let fixture = Fixture::new(&["0.1", "0.10000000000000000001"]);
    let range = Some(("0.10000000000000000001", "0.1"));
    assert!(histogram_series_ranged(&fixture.column, &fixture.series, &[0, 1], 3, range).is_err());
    assert!(histogram_series_annotated(
        &fixture.column,
        &fixture.series,
        &[0, 1],
        3,
        range,
        &fixture.flags,
        false,
    )
    .is_err());
    assert!(fixture.histogram(3, range).is_err());
    assert_eq!(fs::read(&fixture.source).unwrap(), fixture.source_bytes);
    assert_eq!(fs::read(&fixture.data).unwrap(), fixture.data_bytes);
}

#[test]
fn automatic_decimal_bucket_labels_preserve_exact_source_extents_and_query_counts() {
    for values in [
        ["0.1", "0.10000000000000000001"],
        ["-0.10000000000000000001", "-0.1"],
        ["9007199254740992.1", "9007199254740992.2"],
        ["1e-400", "2e-400"],
    ] {
        let fixture = Fixture::new(&values);
        for (histogram, annotated) in fixture.all_histograms(3, None) {
            assert_eq!(histogram.outside, 0);
            assert_eq!(histogram.buckets.first().unwrap().start, values[0]);
            assert_eq!(histogram.buckets.last().unwrap().end, values[1]);
            fixture.assert_intervals(&histogram, annotated);
        }
    }
}

#[test]
fn finite_extrema_that_overflow_the_float_span_keep_exact_bucket_membership() {
    let fixture = Fixture::new(&["-1e308", "0", "1e308"]);
    for range in [None, Some(("-1e308", "1e308"))] {
        for (histogram, annotated) in fixture.all_histograms(3, range) {
            assert_eq!(histogram.buckets.first().unwrap().start, "-1e308");
            assert_eq!(histogram.buckets.last().unwrap().end, "1e308");
            assert_eq!(
                histogram
                    .buckets
                    .iter()
                    .map(|bucket| bucket.count)
                    .collect::<Vec<_>>(),
                [1, 1, 1]
            );
            assert_eq!(histogram.outside, 0);
            fixture.assert_intervals(&histogram, annotated);
        }
    }
}

#[test]
fn ordinary_decimal_midpoints_split_histogram_and_queries_at_the_same_exact_value() {
    for values in [["0.1", "0.3", "0.5"], ["-0.5", "-0.3", "-0.1"]] {
        let fixture = Fixture::new(&values);
        for range in [None, Some((values[0], values[2]))] {
            for (histogram, annotated) in fixture.all_histograms(2, range) {
                assert_eq!(histogram.buckets[0].end, values[1]);
                assert_eq!(histogram.buckets[1].start, values[1]);
                assert_eq!(
                    (histogram.buckets[0].count, histogram.buckets[1].count),
                    (1, 2)
                );
                fixture.assert_intervals(&histogram, annotated);
            }
        }
    }
}

#[test]
fn maximum_bucket_count_keeps_ordinary_decimal_edges_exact() {
    let series = Series::new("n".into(), ["0.1", "0.3", "0.5"]);
    let histogram =
        histogram_series_ranged("n", &series, &[0, 1, 2], MAX_HISTOGRAM_BUCKETS, None).unwrap();
    let middle = MAX_HISTOGRAM_BUCKETS / 2;
    assert_eq!(histogram.buckets.len(), MAX_HISTOGRAM_BUCKETS);
    assert_eq!(histogram.buckets[middle - 1].end, "0.3");
    assert_eq!(histogram.buckets[middle].start, "0.3");
    assert_eq!(histogram.buckets[middle].count, 1);
    assert_eq!(
        histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        3
    );
}

#[test]
fn json_negative_zero_is_numeric_without_rewriting_its_text() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("zeros.jsonl");
    let input = "{\"n\":-0,\"id\":\"001\"}\n{\"n\":1,\"id\":\"002\"}\n";
    fs::write(&source, input).unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let project_id = ops::projects::create_project(
        &store,
        CreateProjectPayload {
            path: source.to_string_lossy().into_owned(),
            import_options: None,
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    let ids = common::column_ids(&store, project_id);
    let column = common::id(&ids, "/n");
    let loaded =
        ops::projects::load_project(&store, ops::projects::ProjectRequest { project_id }).unwrap();
    assert_eq!(loaded.column_kinds[&column], "int");
    assert_eq!(loaded.column_kinds[&common::id(&ids, "/id")], "string");
    let rows = common::rows(&store, project_id);
    assert_eq!(common::cell_text(&rows[0], &column), Some("-0"));
    assert_eq!(rows[0].cells[&column].kind, "int");
    let payload = json!({"projectId": project_id, "column": column});
    let stats =
        ops::stats::column_stats(&store, serde_json::from_value(payload.clone()).unwrap()).unwrap();
    assert_eq!(stats.kind, "int");
    assert!(stats
        .top
        .iter()
        .any(|item| item.value == "-0" && item.count == 1));
    let histogram =
        ops::histogram::histogram(&store, serde_json::from_value(payload).unwrap()).unwrap();
    assert_eq!(histogram.kind, "int");
    assert_eq!(histogram.missing, 0);
    assert_eq!(histogram.buckets[0].start, "0");
    assert_eq!(
        histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        2
    );
    assert_eq!(fs::read_to_string(source).unwrap(), input);
}

#[test]
fn collapsed_float_axes_keep_distinct_equal_width_decimal_intervals() {
    for values in [
        [
            "9007199254740992.1",
            "9007199254740992.2",
            "9007199254740992.3",
        ],
        ["1e-400", "2e-400", "3e-400"],
        ["-3e-400", "-2e-400", "-1e-400"],
        ["-1e-400", "0", "1e-400"],
    ] {
        let fixture = Fixture::new(&values);
        for range in [None, Some((values[0], values[2]))] {
            for (histogram, annotated) in fixture.all_histograms(2, range) {
                assert_eq!(histogram.buckets[0].start, values[0]);
                assert_eq!(histogram.buckets[0].end, values[1]);
                assert_eq!(histogram.buckets[1].start, values[1]);
                assert_eq!(histogram.buckets[1].end, values[2]);
                assert_eq!(
                    (histogram.buckets[0].count, histogram.buckets[1].count),
                    (1, 2)
                );
                fixture.assert_intervals(&histogram, annotated);
            }
            for (histogram, annotated) in fixture.all_histograms(3, range) {
                assert!(histogram.buckets.iter().all(|bucket| bucket.count == 1));
                fixture.assert_intervals(&histogram, annotated);
            }
        }
    }
}

#[test]
fn collapsed_float_axes_reject_exponent_alignment_above_the_boundary_budget() {
    let fixture = Fixture::new(&["1e-400", "1e-1000000000"]);
    let error = fixture.histogram(2, None).unwrap_err();
    assert!(error.contains("32 MiB exact boundary budget"), "{error}");
}

#[test]
fn unsupported_exponents_are_not_reported_as_missing_numbers() {
    let exponent = format!("1e-{}", "9".repeat(40));
    let fixture = Fixture::new(&[&exponent, "0"]);
    let stats = ops::stats::column_stats(
        &fixture.store,
        serde_json::from_value(json!({"projectId":fixture.id,"column":fixture.column})).unwrap(),
    )
    .unwrap();
    assert_eq!(
        (stats.kind.as_str(), stats.unique, stats.missing),
        ("string", 2, 0)
    );
    assert!(stats.top.iter().any(|item| item.value == exponent));
    assert!(fixture
        .histogram(2, None)
        .unwrap_err()
        .contains("not numeric"));
}

#[test]
fn non_finite_floats_do_not_count_as_nulls_even_without_finite_bounds() {
    for valid in [None, Some(0.5)] {
        let values = [
            None,
            Some(f64::INFINITY),
            Some(f64::NAN),
            Some(f64::NEG_INFINITY),
            valid,
        ];
        let series = Series::new("value".into(), values);
        for range in [None, Some(("0", "1"))] {
            let result =
                histogram_series_ranged("value", &series, &[0, 1, 2, 3, 4], 2, range).unwrap();
            assert_eq!(result.invalid, 3);
            assert_eq!(result.missing, if valid.is_some() { 1 } else { 2 });
            assert_eq!(result.outside, 0);
            assert_eq!(
                result
                    .buckets
                    .iter()
                    .map(|bucket| bucket.count)
                    .sum::<u64>(),
                u64::from(valid.is_some())
            );
        }
    }
}
