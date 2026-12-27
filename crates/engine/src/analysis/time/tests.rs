use super::*;
use polars::prelude::NamedFrom;

#[test]
fn event_order_is_stable_and_observes_job_cancellation() {
    let labels = ["second", "first", "later", "first"].map(str::to_string);
    let events = || {
        vec![
            Event { nanos: 2, row: 2 },
            Event { nanos: 1, row: 0 },
            Event { nanos: 1, row: 3 },
            Event { nanos: 1, row: 1 },
        ]
    };
    let sorted = sorted_events(events(), Some(&labels), &crate::jobs::JobContext::none()).unwrap();
    let rows: Vec<_> = sorted.iter().map(|event| event.row).collect();
    assert_eq!(rows, [3, 1, 0, 2]);

    let guard = crate::jobs::queue_job(crate::jobs::JobKind::Analysis, None).unwrap();
    crate::jobs::request_cancel(guard.id());
    let job = crate::jobs::JobContext::with_job(guard, None);
    let error = sorted_events(events(), Some(&labels), &job)
        .err()
        .expect("cancelled event sort");
    assert_eq!(error.to_string(), "Cancelled.");
}

#[test]
fn interval_budget_is_shared_and_never_returns_a_partial_analysis() {
    let series = Series::new(
        "time".into(),
        vec!["2026-11-18T00:00:00Z"; MAX_SPANS / 2 + 2],
    );
    let rows = (0..series.len()).collect::<Vec<_>>();
    // Each list fits separately, but their combined result would not.
    let error = analyze_series("time", &series, &rows, 0, 0, 60, 10).unwrap_err();
    assert!(error.contains("interval limit"), "{error}");
    let narrowed = analyze_series("time", &series, &rows[..3], 0, 0, 60, 10).unwrap();
    assert_eq!(narrowed.gaps.len(), 2);
    assert_eq!(narrowed.sessions.len(), 3);
    assert!(narrowed.bursts.is_empty());
}

#[test]
fn many_events_with_few_intervals_remain_analyzable() {
    let series = Series::new(
        "time".into(),
        vec!["2026-11-18T00:00:00.123456789Z"; MAX_SPANS + 1],
    );
    let rows = (0..series.len()).collect::<Vec<_>>();
    let result = analyze_series("time", &series, &rows, 60, 30, 60, 10).unwrap();
    assert!(result.gaps.is_empty());
    assert_eq!(result.sessions.len(), 1);
    assert_eq!(result.bursts.len(), 1);
    assert_eq!(result.sessions[0].count, series.len() as u64);
    assert_eq!(result.bursts[0].count, series.len() as u64);
    assert_eq!(result.bursts[0].start, "2026-11-18T00:00:00.123456789Z");
}

#[test]
fn adjacent_gaps_keep_both_labels_of_a_shared_instant() {
    let first = "2026-01-01T00:02:00+00:00";
    let last = "2026-01-01T00:02:00Z";
    let values = [last, "2026-01-01T00:04:00Z", first, "2026-01-01T00:00:00Z"];
    let series = Series::new("time".into(), values);
    let time = analyze_series("time", &series, &[0, 1, 2, 3], 60, 1, 1, 1).unwrap();
    assert_eq!(time.gaps[0].end, first);
    assert_eq!(time.gaps[1].start, last);
    assert_eq!(time.bursts[0].count, 2);
    assert_eq!(time.bursts[0].start, first);
    assert_eq!(time.bursts[0].end, last);
}

#[test]
fn timestamp_labels_are_budgeted_before_cloning() {
    let mut budget = SpanBudget {
        count: 0,
        bytes: MAX_SPAN_BYTES - 4,
    };
    let interval = Interval {
        start: Event { nanos: 0, row: 0 },
        end: Event { nanos: 1, row: 1 },
        count: 2,
    };
    assert!(budget
        .render(interval, "start", "end")
        .unwrap_err()
        .contains("interval limit"));
    assert_eq!(budget.bytes, MAX_SPAN_BYTES - 4);
}

#[test]
fn burst_windows_cannot_build_an_unbounded_intermediate_list() {
    let job = crate::jobs::JobContext::none();
    let events = [Event { nanos: 0, row: 0 }, Event { nanos: 1, row: 1 }];
    let mut budget = SpanBudget {
        count: MAX_SPANS - 1,
        bytes: 0,
    };
    assert!(bursts(&events, 0, 0, &job, &mut budget)
        .err()
        .unwrap()
        .contains("interval limit"));
}

#[test]
fn intervals_publish_engine_normalized_bounds_and_exact_durations_with_original_labels() {
    for (values, nanos) in [
        (
            vec![
                "1969/12/31 23:59:59,999999999 UTC".to_string(),
                "Thu, 1 Jan 1970 09:00:00 +0900".to_string(),
                "1970.1.1t0:0:0.000000001z".to_string(),
            ],
            vec![-1_i64, 0, 1],
        ),
        (
            [i64::MIN, i64::MAX]
                .map(|nanos| chrono::DateTime::from_timestamp_nanos(nanos).to_rfc3339())
                .to_vec(),
            vec![i64::MIN, i64::MAX],
        ),
    ] {
        let series = Series::new("time".into(), &values);
        let rows = (0..values.len()).collect::<Vec<_>>();
        let result = analyze_series("time", &series, &rows, 0, u64::MAX, u64::MAX, 0).unwrap();
        assert_eq!(result.gaps.len(), values.len() - 1);
        assert_eq!(result.sessions.len(), 1);
        assert_eq!(result.bursts.len(), 1);
        for span in result
            .gaps
            .iter()
            .chain(&result.sessions)
            .chain(&result.bursts)
        {
            let first = values.iter().position(|text| text == &span.start).unwrap();
            let last = values.iter().position(|text| text == &span.end).unwrap();
            let wire = serde_json::to_value(span).unwrap();
            let canonical = |index| {
                chrono::DateTime::from_timestamp_nanos(nanos[index])
                    .to_rfc3339_opts(SecondsFormat::AutoSi, true)
            };
            assert_eq!(wire["start_utc"], canonical(first));
            assert_eq!(wire["end_utc"], canonical(last));
            assert_eq!(
                wire["duration_nanos"],
                (i128::from(nanos[last]) - i128::from(nanos[first])).to_string()
            );
        }
        for (row, text) in values.iter().enumerate() {
            assert_eq!(series.str().unwrap().get(row), Some(text.as_str()));
        }
    }
}

#[test]
fn only_required_tie_extrema_use_the_working_label_budget() {
    let mut ties = TieLabels {
        need_first: true,
        need_last: true,
        ..Default::default()
    };
    let mut retained = MAX_SPAN_BYTES - 6;
    ties.include("bbb", &mut retained).unwrap();
    assert_eq!(retained, MAX_SPAN_BYTES - 3);
    ties.include("aaa", &mut retained).unwrap();
    ties.include("c", &mut retained).unwrap();
    assert_eq!(retained, MAX_SPAN_BYTES - 2);
    ties.include("between", &mut retained).unwrap();
    assert!(ties
        .include("zzzz", &mut retained)
        .unwrap_err()
        .contains("interval limit"));

    let mut first = TieLabels {
        need_first: true,
        ..Default::default()
    };
    let mut retained = MAX_SPAN_BYTES - 1;
    first.include("a", &mut retained).unwrap();
    first.include("zzz", &mut retained).unwrap();
    assert_eq!(retained, MAX_SPAN_BYTES);
}
