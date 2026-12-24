use std::{borrow::Cow, collections::HashMap, rc::Rc};

use chrono::SecondsFormat;
use polars::prelude::{AnyValue, Series};

use crate::analysis::{
    datetime::DateTimeFormat,
    infer::{series_kind_for_rows_with_job, ColumnKind},
    temporal::{datetime_value_nanos, datetime_value_present},
};
use crate::{
    error::AppError, jobs::JobContext, ops::analysis_data::AnalysisColumn,
    value_utils::anyvalue_to_search_string,
};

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

#[derive(Clone, Copy)]
struct Event {
    nanos: i64,
    row: usize,
}

struct Interval {
    start: Event,
    end: Event,
    count: u64,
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
        spans: &mut Vec<Interval>,
        start: &Event,
        end: &Event,
        count: u64,
    ) -> Result<(), String> {
        if self.count == MAX_SPANS {
            return Err(span_limit_error());
        }
        self.count += 1;
        spans.push(Interval {
            start: *start,
            end: *end,
            count,
        });
        Ok(())
    }

    fn render(
        &mut self,
        interval: Interval,
        start_label: &str,
        end_label: &str,
    ) -> Result<TimeSpan, String> {
        let Interval { start, end, count } = interval;
        let bytes = self
            .bytes
            .saturating_add(start_label.len())
            .saturating_add(end_label.len())
            // Two UTC timestamps (at most 30 bytes each), a duration of at
            // most 20 digits, and overhead for all five string allocations.
            .saturating_add(std::mem::size_of::<TimeSpan>() + 80 + 5 * 32);
        if bytes > MAX_SPAN_BYTES {
            return Err(span_limit_error());
        }
        // Account before cloning timestamps. Large padded source timestamps
        // must not bypass the retained result bound through their labels.
        self.bytes = bytes;
        Ok(TimeSpan {
            start: start_label.to_owned(),
            end: end_label.to_owned(),
            start_utc: chrono::DateTime::from_timestamp_nanos(start.nanos)
                .to_rfc3339_opts(SecondsFormat::AutoSi, true),
            end_utc: chrono::DateTime::from_timestamp_nanos(end.nanos)
                .to_rfc3339_opts(SecondsFormat::AutoSi, true),
            duration_nanos: (i128::from(end.nanos) - i128::from(start.nanos)).to_string(),
            count,
        })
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
        &AnalysisColumn::series(series, row_indices),
        gap_seconds,
        session_minutes,
        burst_window_seconds,
        burst_min,
        kind,
        None,
        &job,
    )
    .map_err(String::from)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn analyze_series_with_job(
    column: &str,
    input: &AnalysisColumn<'_>,
    gap_seconds: u64,
    session_minutes: u64,
    burst_window_seconds: u64,
    burst_min: u64,
    kind: ColumnKind,
    format: Option<&DateTimeFormat>,
    job: &JobContext,
) -> Result<TimeAnalysis, AppError> {
    if kind != ColumnKind::Datetime {
        return Err(AppError::InvalidInput("Column is not datetime.".into()));
    }
    let mut events = Vec::new();
    let mut missing = 0;
    let mut invalid = 0;
    // A zero threshold splits ties, so every event label appears in the
    // output. With positive thresholds, only tie extrema can be endpoints.
    let split_ties = gap_seconds == 0 || session_minutes == 0;
    let mut labels = split_ties.then(Vec::new);
    let mut label_bytes = 0usize;
    input.visit(job, |cell| {
        if let Some(mut event) = event_at(cell.series, cell.row, format) {
            if let Some(labels) = &mut labels {
                let text =
                    event_label(cell.series, &event).ok_or("Timestamp label unavailable.")?;
                label_bytes = label_bytes.saturating_add(text.len());
                if label_bytes > MAX_SPAN_BYTES || labels.len() > MAX_SPANS {
                    return Err(span_limit_error());
                }
                event.row = labels.len();
                labels.push(text.into_owned());
            }
            events.push(event);
        } else {
            let present = cell
                .series
                .get(cell.row)
                .ok()
                .is_some_and(|value| datetime_value_present(&value));
            if present {
                invalid += 1;
            } else {
                missing += 1;
            }
        }
        Ok(())
    })?;
    let events = sorted_events(events, labels.as_deref(), job)?;
    let mut budget = SpanBudget::default();
    let gaps = gaps(&events, gap_seconds, job, &mut budget).map_err(AppError::InvalidInput)?;
    let sessions =
        sessions(&events, session_minutes, job, &mut budget).map_err(AppError::InvalidInput)?;
    let bursts = bursts(&events, burst_window_seconds, burst_min, job, &mut budget)
        .map_err(AppError::InvalidInput)?;
    drop(events);

    let mut endpoints = HashMap::<i64, TieLabels>::new();
    if labels.is_none() && !sessions.is_empty() {
        for interval in &gaps {
            endpoints.entry(interval.start.nanos).or_default().need_last = true;
            endpoints.entry(interval.end.nanos).or_default().need_first = true;
        }
        for interval in sessions.iter().chain(&bursts) {
            endpoints
                .entry(interval.start.nanos)
                .or_default()
                .need_first = true;
            endpoints.entry(interval.end.nanos).or_default().need_last = true;
        }
        input.visit(job, |cell| {
            if let Some(event) = event_at(cell.series, cell.row, format) {
                if let Some(ties) = endpoints.get_mut(&event.nanos) {
                    let label =
                        event_label(cell.series, &event).ok_or("Timestamp label unavailable.")?;
                    ties.include(&label, &mut label_bytes)?;
                }
            }
            Ok(())
        })?;
    }
    let label = |event: Event, first: bool| -> Result<&str, AppError> {
        if let Some(labels) = &labels {
            return Ok(&labels[event.row]);
        }
        endpoints
            .get(&event.nanos)
            .and_then(|ties| {
                if first {
                    ties.first.as_deref()
                } else {
                    ties.last.as_deref()
                }
            })
            .ok_or_else(|| AppError::InvalidInput("Timestamp label unavailable.".into()))
    };
    let mut render = |intervals: Vec<Interval>, gap: bool| -> Result<Vec<TimeSpan>, AppError> {
        let mut output = Vec::with_capacity(intervals.len());
        for interval in intervals {
            if output.len().is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            // A gap starts at the last event before it and ends at the first
            // event after it. Sessions and bursts span both whole tie groups.
            let start = label(interval.start, !gap)?;
            let end = label(interval.end, gap)?;
            output.push(
                budget
                    .render(interval, start, end)
                    .map_err(AppError::InvalidInput)?,
            );
        }
        Ok(output)
    };
    let result = TimeAnalysis {
        column: column.to_string(),
        missing,
        invalid,
        gaps: render(gaps, true)?,
        sessions: render(sessions, false)?,
        bursts: render(bursts, false)?,
    };
    job.check_cancelled()?;
    Ok(result)
}

#[derive(Default)]
struct TieLabels {
    need_first: bool,
    need_last: bool,
    first: Option<Rc<str>>,
    last: Option<Rc<str>>,
}

impl TieLabels {
    fn include(&mut self, label: &str, retained: &mut usize) -> Result<(), String> {
        let first = self.need_first && self.first.as_deref().is_none_or(|text| label < text);
        let last = self.need_last && self.last.as_deref().is_none_or(|text| label > text);
        if !first && !last {
            return Ok(());
        }
        // Charge a shared extremum once, and return space when a provisional
        // label loses a tie. The final result has its own per-span accounting.
        for (replace, slot) in [(first, &mut self.first), (last, &mut self.last)] {
            if replace {
                if let Some(old) = slot.take() {
                    if Rc::strong_count(&old) == 1 {
                        *retained -= old.len();
                    }
                }
            }
        }
        if label.len() > MAX_SPAN_BYTES - *retained {
            return Err(span_limit_error());
        }
        *retained += label.len();
        let label = Rc::<str>::from(label);
        if first {
            self.first = Some(Rc::clone(&label));
        }
        if last {
            self.last = Some(label);
        }
        Ok(())
    }
}

fn sorted_events(
    mut events: Vec<Event>,
    labels: Option<&[String]>,
    job: &JobContext,
) -> Result<Vec<Event>, AppError> {
    let order = crate::ops::query::cancellable_order(
        events.len(),
        |left, right| {
            let left = &events[left];
            let right = &events[right];
            left.nanos.cmp(&right.nanos).then_with(|| {
                if let Some(labels) = labels {
                    labels[left.row].cmp(&labels[right.row])
                } else {
                    std::cmp::Ordering::Equal
                }
            })
        },
        || job.check_cancelled(),
    )?;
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

fn event_label<'a>(series: &'a Series, event: &Event) -> Option<Cow<'a, str>> {
    let value = series.get(event.row).ok()?;
    Some(Cow::Owned(match value {
        AnyValue::String(text) => return Some(Cow::Borrowed(text)),
        AnyValue::Date(_) => chrono::DateTime::from_timestamp_nanos(event.nanos)
            .format("%Y-%m-%d")
            .to_string(),
        AnyValue::Datetime(_, _, _) | AnyValue::DatetimeOwned(_, _, _) => {
            chrono::DateTime::from_timestamp_nanos(event.nanos)
                .to_rfc3339_opts(SecondsFormat::AutoSi, true)
        }
        _ => anyvalue_to_search_string(&value)?,
    }))
}

fn gaps(
    events: &[Event],
    gap_seconds: u64,
    job: &JobContext,
    budget: &mut SpanBudget,
) -> Result<Vec<Interval>, String> {
    let minimum = i128::from(gap_seconds) * 1_000_000_000;
    let mut spans = Vec::new();
    for (index, pair) in events.windows(2).enumerate() {
        if index % 1024 == 0 {
            job.check_cancelled().map_err(|e| e.to_string())?;
        }
        let delta = i128::from(pair[1].nanos) - i128::from(pair[0].nanos);
        if delta >= minimum {
            budget.push(
                &mut spans,
                &pair[0],
                &pair[1],
                (delta / 1_000_000_000) as u64,
            )?;
        }
    }
    Ok(spans)
}

fn sessions(
    events: &[Event],
    session_minutes: u64,
    job: &JobContext,
    budget: &mut SpanBudget,
) -> Result<Vec<Interval>, String> {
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
            push_span(&events[start..index], &mut spans, budget)?;
            start = index;
        }
    }
    push_span(&events[start..], &mut spans, budget)?;
    Ok(spans)
}

fn bursts(
    events: &[Event],
    window_seconds: u64,
    burst_min: u64,
    job: &JobContext,
    budget: &mut SpanBudget,
) -> Result<Vec<Interval>, String> {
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
        push_span(&events[start..=end], &mut spans, budget)?;
    }
    Ok(spans)
}

fn push_span(
    events: &[Event],
    spans: &mut Vec<Interval>,
    budget: &mut SpanBudget,
) -> Result<(), String> {
    budget.push(
        spans,
        &events[0],
        &events[events.len() - 1],
        events.len() as u64,
    )
}

#[cfg(test)]
mod tests;
