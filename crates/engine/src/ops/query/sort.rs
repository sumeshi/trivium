use std::{borrow::Cow, cmp::Ordering, sync::Arc};

use polars::prelude::*;

use crate::analysis::datetime::{parse_datetime_nanos, DateTimeFormat};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::number::ExactNumber;
use crate::value_utils::anyvalue_text;

use super::labels::unknown_sort_column;

const SORT_RUN_ROWS: usize = 262_144;
// Limit new dictionary entries for medium keys. Large keys still justify
// the overhead even with infrequent repeats.
const MEDIUM_KEY_BYTES: usize = 128;
const LARGE_KEY_BYTES: usize = 1024;
const MEDIUM_KEY_LIMIT: usize = 256;

enum SortKey<'a> {
    Int(i128),
    Number(Box<ExactNumber>),
    Datetime(i128),
    Missing,
    Text(Cow<'a, str>),
    SharedText(Arc<str>),
}

fn build_sort_key<'a>(
    series: &'a Series,
    row_index: usize,
    datetime_format: Option<&DateTimeFormat>,
) -> SortKey<'a> {
    let Ok(value) = series.get(row_index) else {
        return SortKey::Missing;
    };
    if let Some(format) = datetime_format {
        if let Some((nanos, _)) = anyvalue_text(&value).and_then(|text| format.parse(&text)) {
            return SortKey::Datetime(i128::from(nanos));
        }
    }
    // A failed custom parse keeps the numeric or text key, never an inferred date.
    let auto_datetime = datetime_format.is_none();
    // Native temporal values already have a unit. Scaling through i128 keeps
    // nanoseconds intact without parsing a display string or guessing epochs.
    match value {
        AnyValue::Int8(value) => return SortKey::Int(i128::from(value)),
        AnyValue::Int16(value) => return SortKey::Int(i128::from(value)),
        AnyValue::Int32(value) => return SortKey::Int(i128::from(value)),
        AnyValue::Int64(value) => return SortKey::Int(i128::from(value)),
        AnyValue::UInt8(value) => return SortKey::Int(i128::from(value)),
        AnyValue::UInt16(value) => return SortKey::Int(i128::from(value)),
        AnyValue::UInt32(value) => return SortKey::Int(i128::from(value)),
        AnyValue::UInt64(value) => return SortKey::Int(i128::from(value)),
        AnyValue::Datetime(value, unit, _) | AnyValue::DatetimeOwned(value, unit, _)
            if auto_datetime =>
        {
            let scale = match unit {
                TimeUnit::Nanoseconds => 1,
                TimeUnit::Microseconds => 1_000,
                TimeUnit::Milliseconds => 1_000_000,
            };
            return SortKey::Datetime(i128::from(value) * scale);
        }
        AnyValue::Date(days) if auto_datetime => {
            return SortKey::Datetime(i128::from(days) * 86_400 * 1_000_000_000);
        }
        AnyValue::Time(nanos) if auto_datetime => return SortKey::Datetime(i128::from(nanos)),
        AnyValue::String(text) => {
            let text = text.trim();
            if let Some(key) = parsed_text_key(text, auto_datetime) {
                return key;
            }
            // ASCII lowercase is byte-for-byte unchanged. Other strings keep
            // Rust's whole-string lowercase, including contextual Unicode.
            return SortKey::Text(
                if text
                    .bytes()
                    .all(|byte| byte.is_ascii() && !byte.is_ascii_uppercase())
                {
                    Cow::Borrowed(text)
                } else {
                    Cow::Owned(text.to_lowercase())
                },
            );
        }
        _ => {}
    }
    let Some(text) = anyvalue_text(&value) else {
        return SortKey::Missing;
    };
    let text = text.trim();
    parsed_text_key(text, auto_datetime)
        .unwrap_or_else(|| SortKey::Text(Cow::Owned(text.to_lowercase())))
}

// These are comparison keys only. Never rewrite the stored/displayed cell.
fn parsed_text_key(text: &str, auto_datetime: bool) -> Option<SortKey<'static>> {
    // Share ordered conditions' numeric grammar; punctuation inside source
    // text must not silently become a different number during sorting.
    if let Ok(integer) = text.parse::<i128>() {
        return Some(SortKey::Int(integer));
    }
    if let Some(number) = ExactNumber::parse(text) {
        return Some(SortKey::Number(Box::new(number)));
    }
    if auto_datetime {
        return parse_datetime_nanos(text).map(|nanos| SortKey::Datetime(i128::from(nanos)));
    }
    None
}

fn compare_keys(a: &SortKey<'_>, b: &SortKey<'_>) -> Ordering {
    match (a, b) {
        (SortKey::Int(a), SortKey::Int(b)) => a.cmp(b),
        (SortKey::Int(a), SortKey::Number(b)) => b.cmp_integer(*a).reverse(),
        (SortKey::Number(a), SortKey::Int(b)) => a.cmp_integer(*b),
        (SortKey::Number(a), SortKey::Number(b)) => a.cmp(b),
        (SortKey::Datetime(a), SortKey::Datetime(b)) => a.cmp(b),
        (SortKey::Text(a), SortKey::Text(b)) => a.cmp(b),
        (SortKey::SharedText(a), SortKey::SharedText(b)) if Arc::ptr_eq(a, b) => Ordering::Equal,
        (SortKey::SharedText(a), SortKey::SharedText(b)) => a.cmp(b),
        (SortKey::Text(a), SortKey::SharedText(b)) => a.as_ref().cmp(b),
        (SortKey::SharedText(a), SortKey::Text(b)) => a.as_ref().cmp(b),
        (SortKey::Missing, SortKey::Missing) => Ordering::Equal,
        // Preserve number < null < text for mixed columns. Parsed datetimes
        // have their own typed range between numbers and nulls; invalid dates
        // stay text instead of silently becoming a timestamp.
        _ => key_rank(a).cmp(&key_rank(b)),
    }
}

fn key_rank(key: &SortKey<'_>) -> u8 {
    match key {
        SortKey::Int(_) | SortKey::Number(_) => 0,
        SortKey::Datetime(_) => 1,
        SortKey::Missing => 2,
        SortKey::Text(_) | SortKey::SharedText(_) => 3,
    }
}

/// Matches outlive their decoded batch. Retain just their comparison keys.
pub(super) struct BatchSort<'a> {
    column: &'a str,
    format: Option<DateTimeFormat>,
    keys: Vec<SortKey<'static>>,
    shared_text: PlHashSet<Arc<str>>,
}

impl<'a> BatchSort<'a> {
    pub(super) fn new(column: &'a str, format: Option<DateTimeFormat>) -> Self {
        Self {
            column,
            format,
            keys: Vec::new(),
            shared_text: PlHashSet::default(),
        }
    }

    pub(super) fn append(
        &mut self,
        frame: &DataFrame,
        offset: usize,
        rows: &[usize],
        job: &JobContext,
    ) -> Result<(), AppError> {
        let series = frame
            .column(self.column)
            .map_err(|_| unknown_sort_column(self.column))?
            .as_materialized_series();
        for (position, &row) in rows.iter().enumerate() {
            if position.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            let key = match build_sort_key(series, row - offset, self.format.as_ref()) {
                SortKey::Int(value) => SortKey::Int(value),
                SortKey::Number(value) => SortKey::Number(value),
                SortKey::Datetime(value) => SortKey::Datetime(value),
                SortKey::Missing => SortKey::Missing,
                SortKey::Text(text) => match self.share_text(&text) {
                    Some(shared) => SortKey::SharedText(shared),
                    None => SortKey::Text(Cow::Owned(text.into_owned())),
                },
                SortKey::SharedText(text) => SortKey::SharedText(text),
            };
            self.keys.push(key);
        }
        Ok(())
    }

    fn share_text(&mut self, text: &str) -> Option<Arc<str>> {
        if text.len() < MEDIUM_KEY_BYTES {
            return None;
        }
        if text.len() >= LARGE_KEY_BYTES || self.shared_text.len() < MEDIUM_KEY_LIMIT {
            let shared = self.shared_text.get_or_insert_with(text, |s| s.into());
            return Some(Arc::clone(shared));
        }
        if let Some(shared) = self.shared_text.get(text) {
            return Some(Arc::clone(shared));
        }

        // Share late runs without evicting known keys or indexing every miss.
        let previous = self.keys.last_mut()?;
        match previous {
            SortKey::SharedText(value) if value.as_ref() == text => Some(Arc::clone(value)),
            SortKey::Text(value) if value == text => {
                let shared = Arc::from(text);
                *previous = SortKey::SharedText(Arc::clone(&shared));
                Some(shared)
            }
            _ => None,
        }
    }

    pub(super) fn finish(
        self,
        indices: Vec<usize>,
        direction: Option<&str>,
        job: &JobContext,
    ) -> Result<Vec<usize>, AppError> {
        drop(self.shared_text);
        sort_by_keys(indices, &self.keys, direction, job)
    }
}

pub(in crate::ops) fn source_order(
    indices: &[usize],
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    sorted_ids(
        Cow::Borrowed(indices),
        |a, b| indices[a].cmp(&indices[b]),
        job,
    )
}

/// Sort only the selected original row ids, retaining source order for ties.
#[cfg(feature = "test-support")]
pub fn sort_row_indices(
    df: &DataFrame,
    mut indices: Vec<usize>,
    sort_key: Option<&str>,
    sort_direction: Option<&str>,
    datetime_format: Option<&DateTimeFormat>,
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    job.check_cancelled()?;
    let Some(sort_key) = sort_key.filter(|key| !key.trim().is_empty()) else {
        return Ok(indices);
    };
    // Projection already resolves internal IDs case-insensitively. Resolve
    // the same column here. Standalone DataFrames can contain both `Value`
    // and `value`, so prefer an exact match before ignoring case.
    let Some(series) = df.column(sort_key).ok().or_else(|| {
        df.columns()
            .iter()
            .find(|series| series.name().eq_ignore_ascii_case(sort_key))
    }) else {
        return Err(unknown_sort_column(sort_key));
    };
    if !indices.is_sorted() {
        indices = source_order(&indices, job)?;
    }
    let mut sort = BatchSort::new(series.name(), datetime_format.cloned());
    sort.append(df, 0, &indices, job)?;
    sort.finish(indices, sort_direction, job)
}

fn sort_by_keys(
    indices: Vec<usize>,
    keys: &[SortKey<'_>],
    sort_direction: Option<&str>,
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    debug_assert_eq!(indices.len(), keys.len());
    let descending = sort_direction == Some("desc");
    let compare = |a: usize, b: usize| {
        let order = compare_keys(&keys[a], &keys[b]);
        if descending {
            order.reverse()
        } else {
            order
        }
    };
    sorted_ids(Cow::Owned(indices), compare, job)
}

fn sorted_ids(
    indices: Cow<'_, [usize]>,
    compare: impl Fn(usize, usize) -> Ordering,
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    let Some(order) = cancellable_order(indices.len(), compare, || job.check_cancelled())? else {
        return Ok(indices.into_owned());
    };
    Ok(order
        .into_iter()
        .map(|position| indices[position])
        .collect())
}

/// Return no permutation when the input is already in the requested order.
/// The standard sort cannot return a cancellation error from its comparator.
/// Bound that work to small runs, then merge with cooperative checkpoints.
pub(crate) fn cancellable_order(
    len: usize,
    compare: impl Fn(usize, usize) -> Ordering,
    mut checkpoint: impl FnMut() -> Result<(), AppError>,
) -> Result<Option<Vec<usize>>, AppError> {
    checkpoint()?;
    let mut sorted = true;
    let mut reversed = true;
    for index in 1..len {
        if index.is_multiple_of(1024) {
            checkpoint()?;
        }
        match compare(index - 1, index) {
            Ordering::Less => reversed = false,
            Ordering::Greater => sorted = false,
            Ordering::Equal => {}
        }
        if !sorted && !reversed {
            break;
        }
    }
    if sorted {
        checkpoint()?;
        return Ok(None);
    }
    let mut order: Vec<usize> = (0..len).collect();
    if reversed {
        order.reverse();
        // Reverse the value order without reversing rows that share a key.
        let mut start = 0;
        for end in 1..=len {
            if end.is_multiple_of(1024) {
                checkpoint()?;
            }
            if end == len || compare(order[start], order[end]) != Ordering::Equal {
                order[start..end].reverse();
                start = end;
            }
        }
        checkpoint()?;
        return Ok(Some(order));
    }
    for run in order.chunks_mut(SORT_RUN_ROWS) {
        checkpoint()?;
        run.sort_by(|a, b| compare(*a, *b));
    }
    let mut width = SORT_RUN_ROWS;
    if width >= len {
        checkpoint()?;
        return Ok(Some(order));
    }
    let mut merged = vec![0; len];
    while width < len {
        for start in (0..len).step_by(width.saturating_mul(2)) {
            checkpoint()?;
            let middle = start.saturating_add(width).min(len);
            let end = middle.saturating_add(width).min(len);
            let (mut left, mut right) = (start, middle);
            for (offset, output) in merged[start..end].iter_mut().enumerate() {
                if (start + offset).is_multiple_of(1024) {
                    checkpoint()?;
                }
                if left < middle && (right == end || !compare(order[left], order[right]).is_gt()) {
                    *output = order[left];
                    left += 1;
                } else {
                    *output = order[right];
                    right += 1;
                }
            }
        }
        std::mem::swap(&mut order, &mut merged);
        width = width.saturating_mul(2);
    }
    checkpoint()?;
    Ok(Some(order))
}

/// Applies the sorted position order returned by [`cancellable_order`] in place.
pub(crate) fn apply_order<T>(items: &mut [T], order: Option<Vec<usize>>) {
    let Some(mut order) = order else { return };
    debug_assert_eq!(items.len(), order.len());
    let done = usize::MAX;
    for start in 0..order.len() {
        if order[start] == done {
            continue;
        }
        let mut current = start;
        loop {
            let next = order[current];
            if next == done {
                break;
            }
            order[current] = done;
            if next == start {
                break;
            }
            items.swap(current, next);
            current = next;
        }
    }
}

#[cfg(test)]
mod tests;
