use chrono::SecondsFormat;
use polars::prelude::{AnyValue, Series};

use crate::analysis::{
    datetime::DateTimeFormat,
    infer::{series_kind_for_rows_with_job, ColumnKind},
    temporal::{datetime_value_nanos, datetime_value_present},
};
use crate::value_utils::anyvalue_to_search_string;

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct TimeSpan {
    /// Original endpoint text for display and evidence inspection.
    pub start: String,
    pub end: String,
    /// Engine-resolved UTC bounds for generated range conditions.
    pub start_utc: String,
    pub end_utc: String,
    /// Exact elapsed nanoseconds as decimal text, including spans wider than i64.
    pub duration_nanos: String,
    #[ts(type = "number")]
    pub count: u64,
}

#[derive(Debug, Clone, serde::Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct TimeAnalysis {
    pub column: String,
    #[ts(type = "number")]
    pub missing: u64,
    #[ts(type = "number")]
    pub invalid: u64,
    pub gaps: Vec<TimeSpan>,
    pub sessions: Vec<TimeSpan>,
    pub bursts: Vec<TimeSpan>,
}

struct Event {
    nanos: i64,
    row: usize,
}

const MAX_SPANS: usize = super::MAX_PANEL_ITEMS;
const MAX_SPAN_BYTES: usize = super::MAX_PANEL_LABEL_BYTES;

#[derive(Default)]
struct SpanBudget {
    count: usize,
    bytes: usize,
}

fn span_limit_error() -> String {
    "Time analysis exceeds the interval limit. Narrow the filters or increase the analysis thresholds.".into()
}

impl SpanBudget {
    fn remaining(&self) -> usize {
        MAX_SPANS - self.count
    }

    fn push(
        &mut self,
        spans: &mut Vec<TimeSpan>,
        start: &str,
        end: &str,
        start_nanos: i64,
        end_nanos: i64,
        count: u64,
    ) -> Result<(), String> {
        let bytes = self
            .bytes
            .saturating_add(start.len())
            .saturating_add(end.len())
            // Two UTC timestamps (at most 30 bytes each), a duration of at
            // most 20 digits, and overhead for all five string allocations.
            .saturating_add(std::mem::size_of::<TimeSpan>() + 80 + 5 * 32);
        if self.count == MAX_SPANS || bytes > MAX_SPAN_BYTES {
            return Err(span_limit_error());
        }
        // Account before cloning timestamps. Large padded source timestamps
        // must not bypass the retained result bound through their labels.
        self.count += 1;
        self.bytes = bytes;
        spans.push(TimeSpan {
            start: start.to_owned(),
            end: end.to_owned(),
            start_utc: chrono::DateTime::from_timestamp_nanos(start_nanos)
                .to_rfc3339_opts(SecondsFormat::AutoSi, true),
            end_utc: chrono::DateTime::from_timestamp_nanos(end_nanos)
                .to_rfc3339_opts(SecondsFormat::AutoSi, true),
            duration_nanos: (i128::from(end_nanos) - i128::from(start_nanos)).to_string(),
            count,
        });
        Ok(())
    }
}

/// Gaps are quiet intervals of at least `gap_seconds`. Sessions break on a gap of
/// `session_minutes`. Bursts are merged windows of `burst_window_seconds` with more
/// than `burst_min` events.
pub fn analyze_series(
    column: &str,
    series: &Series,
    row_indices: &[usize],
    gap_seconds: u64,
    session_minutes: u64,
    burst_window_seconds: u64,
    burst_min: u64,
) -> Result<TimeAnalysis, String> {
    let job = crate::jobs::JobContext::none();
    let kind =
        series_kind_for_rows_with_job(series, row_indices, &job).map_err(|e| e.to_string())?;
    analyze_series_with_job(
        column,
        series,
        row_indices,
        gap_seconds,
        session_minutes,
        burst_window_seconds,
        burst_min,
        kind,
        None,
        &job,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn analyze_series_with_job(
    column: &str,
    series: &Series,
    row_indices: &[usize],
    gap_seconds: u64,
    session_minutes: u64,
    burst_window_seconds: u64,
    burst_min: u64,
    kind: ColumnKind,
    format: Option<&DateTimeFormat>,
    job: &crate::jobs::JobContext,
) -> Result<TimeAnalysis, String> {
    if kind != ColumnKind::Datetime {
        return Err("Column is not datetime.".into());
    }
    let mut events = Vec::new();
    let mut missing = 0;
    let mut invalid = 0;
    for (position, idx) in row_indices.iter().enumerate() {
        if position % 1024 == 0 {
            job.check_cancelled().map_err(|e| e.to_string())?;
        }
        if let Some(event) = event_at(series, *idx, format) {
            events.push(event);
        } else {
            let present = series
                .get(*idx)
                .ok()
                .is_some_and(|value| datetime_value_present(&value));
            if present {
                invalid += 1;
            } else {
                missing += 1;
            }
        }
    }
    let events = sorted_events(events, series, job)?;
    job.check_cancelled().map_err(|e| e.to_string())?;
    let mut budget = SpanBudget::default();
    let result = TimeAnalysis {
        column: column.to_string(),
        missing,
        invalid,
        gaps: gaps(&events, series, gap_seconds, job, &mut budget)?,
        sessions: sessions(&events, series, session_minutes, job, &mut budget)?,
        bursts: bursts(
            &events,
            series,
            burst_window_seconds,
            burst_min,
            job,
            &mut budget,
        )?,
    };
    job.check_cancelled().map_err(|e| e.to_string())?;
    Ok(result)
}

fn sorted_events(
    mut events: Vec<Event>,
    series: &Series,
    job: &crate::jobs::JobContext,
) -> Result<Vec<Event>, String> {
    let order = crate::ops::query::cancellable_order(
        events.len(),
        |left, right| {
            let left = &events[left];
            let right = &events[right];
            left.nanos.cmp(&right.nanos).then_with(|| {
                event_label(series, left)
                    .unwrap_or_default()
                    .cmp(&event_label(series, right).unwrap_or_default())
            })
        },
        || job.check_cancelled(),
    )
    .map_err(|error| error.to_string())?;
    crate::ops::query::apply_order(&mut events, order);
    Ok(events)
}

fn event_at(series: &Series, idx: usize, format: Option<&DateTimeFormat>) -> Option<Event> {
    let value = series.get(idx).ok()?;
    // Keep this analysis's existing i64 nanosecond range. Native date/unit
    // scaling is exact and never inferred from a numeric string.
    let nanos = datetime_value_nanos(&value, format)?;
    Some(Event { nanos, row: idx })
}

fn event_label(series: &Series, event: &Event) -> Option<String> {
    let value = series.get(event.row).ok()?;
    Some(match value {
        AnyValue::Date(_) => chrono::DateTime::from_timestamp_nanos(event.nanos)
            .format("%Y-%m-%d")
            .to_string(),
        AnyValue::Datetime(_, _, _) | AnyValue::DatetimeOwned(_, _, _) => {
            chrono::DateTime::from_timestamp_nanos(event.nanos)
                .to_rfc3339_opts(SecondsFormat::AutoSi, true)
        }
        _ => anyvalue_to_search_string(&value)?,
    })
}

fn gaps(
    events: &[Event],
    series: &Series,
    gap_seconds: u64,
    job: &crate::jobs::JobContext,
    budget: &mut SpanBudget,
) -> Result<Vec<TimeSpan>, String> {
    let minimum = i128::from(gap_seconds) * 1_000_000_000;
    let mut spans = Vec::new();
    for (index, pair) in events.windows(2).enumerate() {
        if index % 1024 == 0 {
            job.check_cancelled().map_err(|e| e.to_string())?;
        }
        let delta = i128::from(pair[1].nanos) - i128::from(pair[0].nanos);
        if delta >= minimum {
            let start = event_label(series, &pair[0])
                .ok_or_else(|| "Timestamp label unavailable.".to_string())?;
            let end = event_label(series, &pair[1])
                .ok_or_else(|| "Timestamp label unavailable.".to_string())?;
            budget.push(
                &mut spans,
                &start,
                &end,
                pair[0].nanos,
                pair[1].nanos,
                (delta / 1_000_000_000) as u64,
            )?;
        }
    }
    Ok(spans)
}

fn sessions(
    events: &[Event],
    series: &Series,
    session_minutes: u64,
    job: &crate::jobs::JobContext,
    budget: &mut SpanBudget,
) -> Result<Vec<TimeSpan>, String> {
    if events.is_empty() {
        return Ok(Vec::new());
    }
    let minimum = i128::from(session_minutes) * 60 * 1_000_000_000;
    let mut spans = Vec::new();
    let mut start = 0;
    for index in 1..events.len() {
        if index % 1024 == 0 {
            job.check_cancelled().map_err(|e| e.to_string())?;
        }
        let delta = i128::from(events[index].nanos) - i128::from(events[index - 1].nanos);
        if delta >= minimum {
            push_span(&events[start..index], series, &mut spans, budget)?;
            start = index;
        }
    }
    push_span(&events[start..], series, &mut spans, budget)?;
    Ok(spans)
}

fn bursts(
    events: &[Event],
    series: &Series,
    window_seconds: u64,
    burst_min: u64,
    job: &crate::jobs::JobContext,
    budget: &mut SpanBudget,
) -> Result<Vec<TimeSpan>, String> {
    let window = i128::from(window_seconds) * 1_000_000_000;
    let mut merged: Vec<(usize, usize)> = Vec::new();
    let mut end = 0;
    for start in 0..events.len() {
        if start % 1024 == 0 {
            job.check_cancelled().map_err(|e| e.to_string())?;
        }
        end = end.max(start);
        while end + 1 < events.len()
            && i128::from(events[end + 1].nanos) - i128::from(events[start].nanos) <= window
        {
            end += 1;
            if end % 1024 == 0 {
                job.check_cancelled().map_err(|e| e.to_string())?;
            }
        }
        if (end - start + 1) as u64 > burst_min {
            if let Some(last) = merged.last_mut() {
                if start <= last.1 {
                    last.1 = last.1.max(end);
                    continue;
                }
            }
            if merged.len() == budget.remaining() {
                return Err(span_limit_error());
            }
            merged.push((start, end));
        }
    }
    let mut spans = Vec::new();
    for (index, (start, end)) in merged.into_iter().enumerate() {
        if index.is_multiple_of(1024) {
            job.check_cancelled().map_err(|e| e.to_string())?;
        }
        push_span(&events[start..=end], series, &mut spans, budget)?;
    }
    Ok(spans)
}

fn push_span(
    events: &[Event],
    series: &Series,
    spans: &mut Vec<TimeSpan>,
    budget: &mut SpanBudget,
) -> Result<(), String> {
    let start = &events[0];
    let end = &events[events.len() - 1];
    let start_label =
        event_label(series, start).ok_or_else(|| "Timestamp label unavailable.".to_string())?;
    let end_label =
        event_label(series, end).ok_or_else(|| "Timestamp label unavailable.".to_string())?;
    budget.push(
        spans,
        &start_label,
        &end_label,
        start.nanos,
        end.nanos,
        events.len() as u64,
    )
}

#[cfg(test)]
mod tests;
