//! Column stats sent to the UI are bounded (T25).
//!
//! `rareMax` is a frequency threshold, not a row limit. A column where every
//! value is unique would otherwise send every value to the UI.

use polars::prelude::{NamedFrom, Series};

use trivium_engine::analysis::stats::summarize_series;

#[test]
fn rare_max_zero_returns_no_rare_values() {
    let series = Series::new("token".into(), &["a", "b", "a"]);
    let stats = summarize_series("token", &series, 0).unwrap();
    assert!(stats.rare.is_empty());
    assert_eq!(stats.top.len(), 2);
    assert_eq!(stats.unique, 2);
}

#[test]
fn capped_lists_rank_top_and_rare_by_opposite_frequencies_then_by_value() {
    let names = (0..20).map(|i| format!("host-{i:02}")).collect::<Vec<_>>();
    let mut values = names.iter().map(String::as_str).collect::<Vec<_>>();
    values.extend_from_within(..);
    values.push("singleton");
    let series = Series::new("host".into(), &values);
    let narrow = summarize_series("host", &series, 1).unwrap();
    let wider = summarize_series("host", &series, 2).unwrap();
    assert_eq!(wider.unique, 21);
    assert_eq!(narrow.rare.len(), 1);
    assert_eq!(narrow.rare[0].value, "singleton");
    assert!(wider.top.iter().map(|item| &item.value).eq(&names));
    assert_eq!(wider.rare[0], narrow.rare[0]);
    assert_eq!(wider.rare[1..], wider.top[..19]);
}
