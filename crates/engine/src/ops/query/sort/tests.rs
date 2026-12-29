use super::*;

fn sorted(values: &[Option<&str>], direction: &str) -> Vec<usize> {
    let frame =
        DataFrame::new_infer_height(vec![Series::new("value".into(), values).into()]).unwrap();
    sort_row_indices(
        &frame,
        (0..values.len()).collect(),
        Some("value"),
        Some(direction),
        None,
        &JobContext::none(),
    )
    .unwrap()
}

#[test]
fn text_sort_keys_borrow_lowercase_ascii_and_keep_other_text_owned() {
    let text = "lowercase-command-".repeat(4096);
    let padded = format!("\t{text} \n");
    let series = Series::new(
        "value".into(),
        [padded.as_str(), "UPPER", "ΟΣ", "ǅelta", "İSTANBUL"],
    );
    let keys: Vec<_> = (0..series.len())
        .map(|row| build_sort_key(&series, row, None))
        .collect();
    let SortKey::Text(Cow::Borrowed(borrowed)) = &keys[0] else {
        panic!("ASCII key was copied");
    };
    assert_eq!(*borrowed, text);
    assert_eq!(
        borrowed.as_ptr(),
        series.str().unwrap().get(0).unwrap().trim().as_ptr()
    );
    for (key, expected) in keys[1..]
        .iter()
        .zip(["upper", "ος", "ǆelta", "i\u{307}stanbul"])
    {
        assert!(matches!(key, SortKey::Text(Cow::Owned(value)) if value == expected));
    }
    let owned_bytes: usize = keys
        .iter()
        .map(|key| match key {
            SortKey::Text(Cow::Owned(value)) => value.capacity(),
            _ => 0,
        })
        .sum();
    assert!(
        owned_bytes > 0 && owned_bytes < text.len(),
        "long ASCII key is not retained twice"
    );
    let typed = Series::new("value".into(), [true]);
    assert!(
        matches!(build_sort_key(&typed, 0, None), SortKey::Text(Cow::Owned(value)) if value == "true")
    );
}

#[test]
fn batch_sort_shares_normalized_keys_across_frames_and_preserves_order() {
    let text = "m".repeat(MEDIUM_KEY_BYTES);
    let upper = format!("  {}  ", text.to_uppercase());
    let greek = format!("{}ος", "m".repeat(16 * 1024));
    let greek_upper = greek.to_uppercase();
    let first = [text.as_str(), "z", &greek, "skip"];
    let second = ["a", &upper, &greek_upper, "skip"];
    let job = JobContext::none();
    for (direction, expected) in [("asc", [4, 0, 5, 2, 6, 1]), ("desc", [1, 2, 6, 0, 5, 4])] {
        let mut sort = BatchSort::new("value", None);
        for (offset, values, rows) in [(0, first, [0, 1, 2]), (4, second, [4, 5, 6])] {
            let frame =
                DataFrame::new_infer_height(vec![Series::new("value".into(), values).into()])
                    .unwrap();
            sort.append(&frame, offset, &rows, &job).unwrap();
        }
        assert_eq!(sort.shared_text.len(), 2);
        assert_shared(&sort.keys[0], &sort.keys[4]);
        assert_shared(&sort.keys[2], &sort.keys[5]);
        let rows = vec![0, 1, 2, 4, 5, 6];
        assert_eq!(sort.finish(rows, Some(direction), &job).unwrap(), expected);
    }
}

fn assert_shared(first: &SortKey<'_>, second: &SortKey<'_>) {
    let (SortKey::SharedText(a), SortKey::SharedText(b)) = (first, second) else {
        panic!("long text keys were not shared");
    };
    assert!(Arc::ptr_eq(a, b));
}

#[test]
fn batch_sort_reuses_known_keys_and_runs_after_the_dictionary_fills() {
    let prefix = "key-".repeat(MEDIUM_KEY_BYTES / 4);
    let late = MEDIUM_KEY_LIMIT;
    let mut values: Vec<_> = (0..=late).map(|i| format!("{prefix}{i:04}")).collect();
    values.push(values[late].to_uppercase());
    values.push(values[late].clone());
    values.push(values[0].to_uppercase());
    values.push(values[late].clone());
    let frame =
        DataFrame::new_infer_height(vec![Series::new("value".into(), &values).into()]).unwrap();
    let rows: Vec<_> = (0..values.len()).collect();
    let job = JobContext::none();
    let mut sort = BatchSort::new("value", None);
    sort.append(&frame, 0, &rows, &job).unwrap();
    assert_eq!(sort.shared_text.len(), MEDIUM_KEY_LIMIT);
    assert_shared(&sort.keys[0], &sort.keys[late + 3]);
    assert_shared(&sort.keys[late], &sort.keys[late + 1]);
    assert_shared(&sort.keys[late], &sort.keys[late + 2]);
    assert!(matches!(sort.keys[late + 4], SortKey::Text(_)));
    let sorted = sort.finish(rows, Some("desc"), &job).unwrap();
    assert_eq!(&sorted[..4], &[late, late + 1, late + 2, late + 4]);
    assert_eq!(&sorted[sorted.len() - 2..], &[0, late + 3]);
}

#[test]
fn borrowed_keys_keep_owned_lowercase_order_and_stable_unicode_ties() {
    let values = [
        Some("lower"),
        Some(" UPPER "),
        Some("upper"),
        Some("ΟΣ"),
        Some("ος"),
        Some("ǅelta"),
        Some("ǆelta"),
        Some("İSTANBUL"),
        Some("i\u{307}stanbul"),
        Some(""),
        None,
    ];
    for direction in ["asc", "desc"] {
        let mut expected: Vec<_> = (0..values.len()).collect();
        expected.sort_by(|a, b| {
            let order = values[*a]
                .map(|value| value.trim().to_lowercase())
                .cmp(&values[*b].map(|value| value.trim().to_lowercase()));
            if direction == "desc" {
                order.reverse()
            } else {
                order
            }
        });
        assert_eq!(sorted(&values, direction), expected);
    }
}

#[test]
fn datetime_offsets_formats_and_nanoseconds_compare_as_instants() {
    let values = [
        Some("2026-11-14T01:00:00Z"),
        Some("2026-11-14T09:00:00+09:00"),
        Some("2026/11/14 00:00:00.000000001"),
        Some("2026-11-14T00:00:00Z"),
        Some("2026-11-13T19:00:00-05:00"),
    ];
    assert_eq!(sorted(&values, "asc"), [1, 3, 4, 2, 0]);
    assert_eq!(sorted(&values, "desc"), [0, 2, 1, 3, 4]);
}

#[test]
fn decimals_and_huge_integers_never_round_through_float() {
    let values = [
        Some("10.5"),
        Some("2.5"),
        Some("9007199254740993.000000000000000001"),
        Some("9007199254740993.000000000000000000"),
        Some("170141183460469231731687303715884105729"),
        Some("170141183460469231731687303715884105728"),
        Some("2.50e0"),
        Some("-10.5"),
        Some("-2.5"),
        Some("1e1000000"),
        Some("9e999999"),
    ];
    assert_eq!(sorted(&values, "asc"), [7, 8, 1, 6, 0, 3, 2, 5, 4, 10, 9]);
    assert_eq!(sorted(&values, "desc"), [9, 10, 4, 5, 2, 3, 0, 1, 6, 8, 7]);
}

#[test]
fn mixed_values_keep_text_missing_and_stable_ties_deterministic() {
    let values = [
        Some("zebra"),
        None,
        Some("10"),
        Some("2"),
        Some("ALPHA"),
        Some("alpha"),
        Some("2026-02-30"),
        Some("2026-01-01"),
    ];
    assert_eq!(sorted(&values, "asc"), [3, 2, 7, 1, 6, 4, 5, 0]);
    assert_eq!(sorted(&values, "desc"), [0, 4, 5, 6, 1, 7, 2, 3]);
}

#[test]
fn native_datetime_units_and_selected_indices_keep_source_ties() {
    let values = Series::new("value".into(), &[3_i64, 1, 2, 1])
        .cast(&DataType::Datetime(TimeUnit::Nanoseconds, None))
        .unwrap();
    let custom = DateTimeFormat::compile("dd/MM/yyyy").unwrap();
    assert!(matches!(
        build_sort_key(&values, 0, Some(&custom)),
        SortKey::Text(_)
    ));
    let frame = DataFrame::new_infer_height(vec![values.into()]).unwrap();
    let selected = vec![3, 0, 1];
    assert_eq!(
        sort_row_indices(
            &frame,
            selected.clone(),
            Some("value"),
            Some("asc"),
            None,
            &JobContext::none(),
        )
        .unwrap(),
        [1, 3, 0]
    );
    assert_eq!(
        sort_row_indices(
            &frame,
            selected.clone(),
            Some("value"),
            Some("desc"),
            None,
            &JobContext::none(),
        )
        .unwrap(),
        [0, 1, 3]
    );
    for key in [None, Some(" \t")] {
        assert_eq!(
            sort_row_indices(
                &frame,
                selected.clone(),
                key,
                None,
                None,
                &JobContext::none()
            )
            .unwrap(),
            selected
        );
    }
}

#[test]
fn case_insensitive_sort_lookup_prefers_an_exact_source_name() {
    let frame = DataFrame::new_infer_height(vec![
        Series::new("Value".into(), [2_i64, 1, 1]).into(),
        Series::new("value".into(), [1_i64, 2, 3]).into(),
    ])
    .unwrap();
    for (key, expected) in [
        ("value", vec![0, 1, 2]),
        ("Value", vec![1, 2, 0]),
        ("VALUE", vec![1, 2, 0]),
    ] {
        assert_eq!(
            sort_row_indices(
                &frame,
                vec![0, 1, 2],
                Some(key),
                Some("asc"),
                None,
                &JobContext::none(),
            )
            .unwrap(),
            expected,
            "{key}"
        );
    }
}

#[test]
fn custom_sort_compares_valid_instants_without_auto_detecting_other_formats() {
    let values = [
        Some("12/01/2024"),
        Some("02/02/2024"),
        Some("12/01/2024"),
        Some("2023-01-01"),
        None,
        Some("31/04/2024"),
        Some("03/01/2024"),
    ];
    let input = DateTimeFormat::compile("dd/MM/yyyy").unwrap();
    let frame =
        DataFrame::new_infer_height(vec![Series::new("date".into(), &values).into()]).unwrap();
    for (direction, expected) in [
        ("asc", [6, 0, 2, 1, 4, 3, 5]),
        ("desc", [5, 3, 4, 1, 0, 2, 6]),
    ] {
        assert_eq!(
            sort_row_indices(
                &frame,
                (0..values.len()).collect(),
                Some("date"),
                Some(direction),
                Some(&input),
                &JobContext::none(),
            )
            .unwrap(),
            expected
        );
    }
    let numeric = Series::new("date".into(), [20240101, 20231231, 20201301]);
    let compact = DateTimeFormat::compile("yyyyMMdd").unwrap();
    assert!(matches!(
        build_sort_key(&numeric, 0, Some(&compact)),
        SortKey::Datetime(_)
    ));
    assert!(matches!(
        build_sort_key(&numeric, 2, Some(&compact)),
        SortKey::Int(20201301)
    ));
}

#[test]
fn custom_sort_falls_back_to_numeric_and_text_keys_instead_of_missing() {
    let values = [
        Some("12/01/2024"),
        Some("31/04/2024"),
        Some("12345"),
        None,
        Some("02/02/2024"),
        Some("not-a-date"),
    ];
    let input = DateTimeFormat::compile("dd/MM/yyyy").unwrap();
    let frame =
        DataFrame::new_infer_height(vec![Series::new("date".into(), &values).into()]).unwrap();
    for (direction, expected) in [("asc", [2, 0, 4, 3, 1, 5]), ("desc", [5, 1, 3, 4, 0, 2])] {
        assert_eq!(
            sort_row_indices(
                &frame,
                (0..values.len()).collect(),
                Some("date"),
                Some(direction),
                Some(&input),
                &JobContext::none(),
            )
            .unwrap(),
            expected,
            "{direction}"
        );
    }
}

#[test]
fn merge_passes_match_standard_sort_and_observe_cancellation() {
    let len = SORT_RUN_ROWS * 2 + 3;
    let compare = |a: usize, b: usize| ((a * 7919) % 193).cmp(&((b * 7919) % 193));
    let mut expected: Vec<_> = (0..len).collect();
    expected.sort_by(|a, b| compare(*a, *b));
    assert_eq!(
        cancellable_order(len, compare, || Ok(())).unwrap(),
        Some(expected)
    );

    let mut checks = 0;
    let error = cancellable_order(len, compare, || {
        checks += 1;
        // Stop in a merge pass, after all bounded runs have been sorted.
        if checks == 12 {
            Err(crate::jobs::cancelled_error())
        } else {
            Ok(())
        }
    })
    .unwrap_err();
    assert_eq!(error.to_string(), "Cancelled.");
    assert_eq!(checks, 12);
}

#[test]
fn monotonic_values_skip_identity_permutations_and_preserve_ties() {
    let len = 20_003;
    let ascending = |a: usize, b: usize| (a / 7).cmp(&(b / 7));
    assert_eq!(cancellable_order(len, ascending, || Ok(())).unwrap(), None);
    let compare = |a: usize, b: usize| (b / 7).cmp(&(a / 7));
    let mut expected: Vec<_> = (0..len).collect();
    expected.sort_by(|a, b| compare(*a, *b));
    assert_eq!(
        cancellable_order(len, compare, || Ok(())).unwrap(),
        Some(expected)
    );
}
