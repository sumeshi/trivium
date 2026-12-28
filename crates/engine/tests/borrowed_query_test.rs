//! Compare indexed Polars evaluation with the scalar condition evaluator and
//! measure real heap allocations independently of timing and mocked counters.
use trivium_engine::ops::rows::QueryFilters;
#[path = "common/bound_eval.rs"]
pub mod bound_eval;
use bound_eval::{eval_prepared, search_to_node};

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::HashMap,
};

use polars::prelude::*;
use serde_json::Value;
use trivium_engine::{
    condition::{Condition, Group, GroupKind, Node, Op, PreparedNode},
    jobs::JobContext,
    ops::rows::{resolve_target, QuerySpec},
    value_utils::anyvalue_to_search_string,
};

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
}
struct CountAlloc;
unsafe impl GlobalAlloc for CountAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        TRACK.with(|track| {
            if track.get() {
                ALLOCS.with(|count| count.set(count.get() + 1));
            }
        });
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        TRACK.with(|track| {
            if track.get() {
                ALLOCS.with(|count| count.set(count.get() + 1));
            }
        });
        unsafe { System.realloc(ptr, layout, size) }
    }
}
#[global_allocator]
static ALLOCATOR: CountAlloc = CountAlloc;

fn condition(column: &str, op: Op, values: &[&str], negated: bool) -> Node {
    Node::Condition(Condition {
        column: column.into(),
        op,
        values: values.iter().map(|value| (*value).into()).collect(),
        negated,
    })
}

// Use the current scalar evaluator to check the indexed-column adapter.
fn scalar_rows(df: &DataFrame, spec: &QuerySpec) -> Result<Vec<usize>, String> {
    let search = search_to_node(spec.filters.search.as_deref().unwrap_or_default())?;
    let node = match (search, spec.filters.condition.clone()) {
        (Some(search), Some(condition)) => Some(Node::Group(Group {
            kind: GroupKind::And,
            children: vec![search, condition],
        })),
        (Some(node), None) | (None, Some(node)) => Some(node),
        (None, None) => None,
    };
    let Some(node) = node else {
        return Ok((0..df.height()).collect());
    };
    let prepared = PreparedNode::prepare(&node).map_err(|error| error.to_string())?;
    let mut output = Vec::new();
    for index in 0..df.height() {
        let mut row = HashMap::new();
        for column in df.columns() {
            if let Some(text) = anyvalue_to_search_string(&column.get(index).unwrap()) {
                row.insert(column.name().to_string(), Value::String(text));
            }
        }
        if eval_prepared(&prepared, &row).map_err(|error| error.to_string())? {
            output.push(index);
        }
    }
    Ok(output)
}

fn borrowed_rows(df: &DataFrame, spec: &QuerySpec) -> Result<Vec<usize>, String> {
    let columns = df
        .get_column_names()
        .iter()
        .map(|name| (*name).to_string())
        .collect::<Vec<_>>();
    resolve_target(df, spec, &columns, &HashMap::new(), &JobContext::none())
        .map(|target| target.filtered)
        .map_err(|error| error.to_string())
}

#[test]
fn literal_search_and_text_operators_follow_regex_unicode_simple_folding() {
    // The late match straddles a fold boundary after repeated partial matches.
    let repeated = "xxAb".repeat(16_914);
    let late_match = format!("{repeated}Q");
    let needle = format!("{}q", "XXaB".repeat(32));
    let df = DataFrame::new_infer_height(vec![Series::new(
        "text".into(),
        [
            "ΟΣ",
            "ος",
            "οσ",
            "ΟΣtrail",
            "before-οσ",
            "K",
            "k",
            "K",
            "ſ",
            "S",
            "i",
            "İ",
            "ΰ",
            "ΰ",
            "Δ192.0.2.1",
            "192.0.2.1Ω",
            &repeated,
            &late_match,
        ],
    )
    .into()])
    .unwrap();
    for needle in [
        "ΟΣ",
        "ος",
        "οσ",
        "k",
        "K",
        "ſ",
        "S",
        "İ",
        "i",
        "ΰ",
        "ΰ",
        "192.0.2.1",
        &needle,
    ] {
        let literal = regex::escape(needle);
        let result = |op, value: &str| {
            borrowed_rows(
                &df,
                &QuerySpec {
                    filters: QueryFilters {
                        condition: Some(condition("text", op, &[value], false)),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let expected = result(Op::Regex, &format!("(?i){literal}"));
        for search in [
            needle.to_string(),
            format!("text:{needle}"),
            format!("text:\"{needle}\""),
        ] {
            let spec = QuerySpec {
                filters: QueryFilters {
                    search: Some(search.clone()),
                    ..Default::default()
                },
                ..Default::default()
            };
            assert_eq!(borrowed_rows(&df, &spec).unwrap(), expected, "{search}");
            assert_eq!(scalar_rows(&df, &spec).unwrap(), expected, "{search}");
        }
        assert_eq!(result(Op::Contains, needle), expected, "{needle}");
        assert_eq!(
            result(Op::StartsWith, needle),
            result(Op::Regex, &format!("(?i)\\A{literal}")),
            "{needle}"
        );
        assert_eq!(
            result(Op::EndsWith, needle),
            result(Op::Regex, &format!("(?i){literal}\\z")),
            "{needle}"
        );
    }
    let spec = QuerySpec {
        filters: QueryFilters {
            condition: Some(condition("text", Op::Eq, &["ΟΣ"], false)),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(borrowed_rows(&df, &spec).unwrap(), [0]);
}

#[test]
fn strings_null_unicode_negation_groups_and_typed_values_match_scalar_evaluator() {
    let df = DataFrame::new_infer_height(vec![
        Series::new(
            "text".into(),
            [
                Some(""),
                None,
                Some("ΟΣ"),
                Some("İSTANBUL"),
                Some("Alpha beta"),
                Some("0007"),
            ],
        )
        .into(),
        Series::new(
            "integer".into(),
            [0i64, -1, 7, i64::MAX, 9007199254740993, 6],
        )
        .into(),
        Series::new("bool".into(), [true, false, true, false, true, false]).into(),
    ])
    .unwrap();
    for op in [
        Op::Eq,
        Op::Ne,
        Op::In,
        Op::Contains,
        Op::StartsWith,
        Op::EndsWith,
        Op::Regex,
    ] {
        for negated in [false, true] {
            for values in [
                &[""][..],
                &["ος", "i̇stan"][..],
                &["0007", "Alpha beta"][..],
                &["0007", "0007", "0007", "0007", "0007"][..],
                &["", "a", "ΟΣ", "İSTANBUL", "0007", "İSTANBUL"][..],
                &["^$", "β"][..],
                &[][..],
            ] {
                let spec = QuerySpec {
                    filters: QueryFilters {
                        condition: Some(condition("TEXT", op, values, negated)),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                assert_eq!(
                    borrowed_rows(&df, &spec),
                    scalar_rows(&df, &spec),
                    "{spec:?}"
                );
            }
        }
    }
    for search in [
        "ΟΣ",
        "text:alpha|0007",
        "-text:alpha",
        "\"Alpha beta\"",
        "text:alpha |0007",
        "bool:true|text:0007",
        "integer:9007199254740993",
    ] {
        let spec = QuerySpec {
            filters: QueryFilters {
                search: Some(search.into()),
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(
            borrowed_rows(&df, &spec),
            scalar_rows(&df, &spec),
            "{spec:?}"
        );
    }
    let spec = QuerySpec {
        filters: QueryFilters {
            condition: Some(Node::Group(Group {
                kind: GroupKind::Or,
                children: vec![
                    condition("integer", Op::Gt, &["9007199254740992"], false),
                    Node::Group(Group {
                        kind: GroupKind::And,
                        children: vec![
                            condition("text", Op::Eq, &["0007"], false),
                            condition("bool", Op::Eq, &["true"], true),
                        ],
                    }),
                ],
            })),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(borrowed_rows(&df, &spec), scalar_rows(&df, &spec));
    assert_eq!(borrowed_rows(&df, &spec).unwrap(), vec![3, 4, 5]);
}

#[test]
fn raw_large_integers_datetime_offsets_ns_and_errors_match_scalar_evaluator() {
    for (values, operands) in [
        (
            vec![
                Some("0007"),
                Some("9007199254740993"),
                Some("1700000000123456789"),
                None,
            ],
            vec!["7", "9007199254740992"],
        ),
        (
            vec![
                Some("2026-11-08T01:02:03.000000001+09:00"),
                Some("2026-11-07T16:02:03.000000002Z"),
                None,
                None,
            ],
            vec!["2026-11-07T16:02:03.000000001Z"],
        ),
        (
            vec![
                Some("170141183460469231731687303715884105728"),
                Some("1"),
                None,
                None,
            ],
            vec!["1"],
        ),
        (
            vec![Some("2"), None, None, None],
            vec!["1", "not-an-integer"],
        ),
    ] {
        let df =
            DataFrame::new_infer_height(vec![Series::new("value".into(), values).into()]).unwrap();
        for op in [Op::Eq, Op::Ne, Op::Gt, Op::Ge, Op::Lt, Op::Le] {
            for negated in [false, true] {
                let spec = QuerySpec {
                    filters: QueryFilters {
                        condition: Some(condition("value", op, &operands, negated)),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                assert_eq!(
                    borrowed_rows(&df, &spec),
                    scalar_rows(&df, &spec),
                    "{spec:?}"
                );
            }
        }
    }
    let df = DataFrame::new_infer_height(vec![Series::new("value".into(), ["a"]).into()]).unwrap();
    let bad = QuerySpec {
        filters: QueryFilters {
            condition: Some(condition("value", Op::Regex, &["["], false)),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(borrowed_rows(&df, &bad), scalar_rows(&df, &bad));
}

#[test]
fn exact_column_names_take_precedence_over_case_insensitive_aliases() {
    let df = DataFrame::new_infer_height(vec![
        Series::new("Name".into(), ["a", "b"]).into(),
        Series::new("name".into(), ["x", "y"]).into(),
    ])
    .unwrap();
    let spec = QuerySpec {
        filters: QueryFilters {
            condition: Some(Node::Group(Group {
                kind: GroupKind::And,
                children: vec![
                    condition("Name", Op::Eq, &["a"], false),
                    condition("name", Op::Eq, &["x"], false),
                ],
            })),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(borrowed_rows(&df, &spec).unwrap(), vec![0]);
}

fn allocations<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    ALLOCS.with(|count| count.set(0));
    TRACK.with(|track| track.set(true));
    let output = operation();
    TRACK.with(|track| track.set(false));
    (output, ALLOCS.with(Cell::get))
}

#[test]
fn string_query_allocations_are_bounded_as_row_count_increases() {
    let small =
        DataFrame::new_infer_height(vec![
            Series::new("value".into(), vec!["keep needle"; 1000]).into()
        ])
        .unwrap();
    let large = DataFrame::new_infer_height(vec![Series::new(
        "value".into(),
        vec!["keep needle"; 20000],
    )
    .into()])
    .unwrap();
    for spec in [
        QuerySpec::default(),
        QuerySpec {
            filters: QueryFilters {
                condition: Some(condition("value", Op::Contains, &["NEEDLE"], false)),
                ..Default::default()
            },
            ..Default::default()
        },
        QuerySpec {
            filters: QueryFilters {
                condition: Some(condition("value", Op::Eq, &["keep needle"], false)),
                ..Default::default()
            },
            ..Default::default()
        },
        QuerySpec {
            filters: QueryFilters {
                search: Some("needle".into()),
                ..Default::default()
            },
            ..Default::default()
        },
    ] {
        // Warm lazy instrumentation before counting; all frames are prebuilt.
        borrowed_rows(&small, &spec).unwrap();
        let (small_result, small_allocations) =
            allocations(|| borrowed_rows(&small, &spec).unwrap());
        let (large_result, large_allocations) =
            allocations(|| borrowed_rows(&large, &spec).unwrap());
        assert_eq!(small_result.len(), 1000);
        assert_eq!(large_result.len(), 20000);
        assert!(
            large_allocations <= small_allocations + 8,
            "per-row allocations returned: {small_allocations} -> {large_allocations}, {spec:?}"
        );
        let (_, scalar_allocations) = allocations(|| scalar_rows(&large, &spec).unwrap());
        if spec.filters.condition.is_some() || spec.filters.search.is_some() {
            assert!(
                scalar_allocations > large_allocations * 100,
                "scalar={scalar_allocations}, borrowed={large_allocations}"
            );
        }
        eprintln!("1000/20000-row allocations: {small_allocations}/{large_allocations}; scalar evaluator={scalar_allocations}");
    }
}

#[test]
fn selective_sort_allocations_follow_matches_instead_of_source_rows() {
    let frame = |rows: usize| {
        let mut selected = vec!["drop"; rows];
        let mut rank = vec!["not selected"; rows];
        for (index, value) in [(0, "10.5"), (rows / 2, "2.5"), (rows - 1, "2.5")] {
            selected[index] = "keep";
            rank[index] = value;
        }
        DataFrame::new_infer_height(vec![
            Series::new("selected".into(), selected).into(),
            Series::new("rank".into(), rank).into(),
        ])
        .unwrap()
    };
    let small = frame(1000);
    let large = frame(20000);
    let spec = QuerySpec {
        filters: QueryFilters {
            condition: Some(condition("selected", Op::Eq, &["keep"], false)),
            ..Default::default()
        },
        sort_key: Some("rank".into()),
        sort_direction: Some("asc".into()),
    };
    borrowed_rows(&small, &spec).unwrap();
    let (small_rows, small_allocations) = allocations(|| borrowed_rows(&small, &spec).unwrap());
    let (large_rows, large_allocations) = allocations(|| borrowed_rows(&large, &spec).unwrap());
    assert_eq!(small_rows, vec![500, 999, 0]);
    assert_eq!(large_rows, vec![10000, 19999, 0]);
    assert!(
        large_allocations <= small_allocations + 8,
        "sort allocated for excluded rows: {small_allocations} -> {large_allocations}"
    );
}
