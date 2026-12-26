use super::{
    empty_buckets, AnalysisColumn, AppError, ColumnKind, FlagEntry, Histogram, HistogramBucket,
    JobContext,
};
use crate::{
    models::CellKind,
    number::parse_canonical_i128,
    value_utils::{anyvalue_to_search_string, json_kind},
};
use polars::prelude::{AnyValue, Series};
use std::collections::HashMap;

/// Equal-width integer bins. Unsigned distances cover the entire i128 domain;
/// labels and membership use the same rounded-up boundaries.
pub(super) struct IntegerBins {
    min: i128,
    max: i128,
    span: u128,
    buckets: usize,
}

impl IntegerBins {
    pub(super) fn new(min: i128, max: i128, buckets: usize) -> Self {
        debug_assert!(min <= max && buckets > 0);
        Self {
            min,
            max,
            span: max.abs_diff(min),
            buckets,
        }
    }

    fn offset(&self, index: usize) -> u128 {
        let buckets = self.buckets as u128;
        let index = index as u128;
        // Divide before multiplying. Both products and their sum fit even
        // when span is u128::MAX (i128::MIN .. i128::MAX).
        self.span / buckets * index + (self.span % buckets * index).div_ceil(buckets)
    }

    pub(super) fn buckets(&self, label: impl Fn(i128) -> String) -> Vec<HistogramBucket> {
        (0..self.buckets)
            .map(|index| {
                HistogramBucket::new(
                    label(self.edge(index)),
                    label(self.edge(index + 1)),
                    self.end_inclusive(index),
                )
            })
            .collect()
    }

    fn edge(&self, index: usize) -> i128 {
        debug_assert!(index <= self.buckets);
        self.min
            .checked_add_unsigned(self.offset(index))
            .expect("integer bin edge lies between min and max")
    }

    fn end_inclusive(&self, index: usize) -> bool {
        if self.span == 0 {
            index == 0
        } else {
            index + 1 == self.buckets
        }
    }

    pub(super) fn index(&self, value: i128) -> Option<usize> {
        if value < self.min || value > self.max {
            return None;
        }
        if self.span == 0 {
            return Some(0);
        }
        let offset = value.abs_diff(self.min);
        let index = if let Some(scaled) = offset.checked_mul(self.buckets as u128) {
            (scaled / self.span) as usize
        } else {
            // Very wide integer ranges need no wider integer or float:
            // locate the last edge at/below the value instead.
            let mut low = 0;
            let mut high = self.buckets;
            while low < high {
                let middle = low + (high - low).div_ceil(2);
                if self.offset(middle) <= offset {
                    low = middle;
                } else {
                    high = middle - 1;
                }
            }
            low
        };
        Some(index.min(self.buckets - 1))
    }
}

fn int_point(series: &Series, idx: usize, tag: u8) -> Option<i128> {
    let value = series.get(idx).ok()?;
    if value.is_null() {
        return None;
    }
    if tag != json_kind::CSV && json_kind::cell_kind(tag, &value).ok()? != CellKind::Int {
        return None;
    }
    match value {
        AnyValue::Null => None,
        AnyValue::Int8(value) => Some(i128::from(value)),
        AnyValue::Int16(value) => Some(i128::from(value)),
        AnyValue::Int32(value) => Some(i128::from(value)),
        AnyValue::Int64(value) => Some(i128::from(value)),
        AnyValue::UInt8(value) => Some(i128::from(value)),
        AnyValue::UInt16(value) => Some(i128::from(value)),
        AnyValue::UInt32(value) => Some(i128::from(value)),
        AnyValue::UInt64(value) => Some(i128::from(value)),
        _ => canonical_i128(&value),
    }
}

fn canonical_i128(value: &AnyValue) -> Option<i128> {
    let text = anyvalue_to_search_string(value)?;
    parse_canonical_i128(text.trim())
}

pub(super) fn histogram(
    column: &str,
    input: &AnalysisColumn<'_>,
    buckets: usize,
    mut range: Option<(i128, i128)>,
    flags: &HashMap<usize, FlagEntry>,
    job: &JobContext,
) -> Result<Histogram, AppError> {
    if range.is_some_and(|(min, max)| min > max) {
        return Err(AppError::InvalidInput(
            "Invalid range: min is greater than max.".into(),
        ));
    }
    if range.is_none() {
        input.visit(job, |cell| {
            if let Some(value) = int_point(cell.series, cell.row, cell.tag) {
                range = Some(match range {
                    Some((min, max)) => (min.min(value), max.max(value)),
                    None => (value, value),
                });
            }
            Ok(())
        })?;
    }
    let mut missing = 0;
    let mut outside = 0;
    let buckets = if let Some((min, max)) = range {
        let bins = IntegerBins::new(min, max, buckets);
        let mut output = bins.buckets(|value| value.to_string());
        input.visit(job, |cell| {
            match int_point(cell.series, cell.row, cell.tag) {
                None => missing += 1,
                Some(value) => match bins.index(value) {
                    Some(index) => output[index].record(flags.get(&cell.source)),
                    None => outside += 1,
                },
            }
            Ok(())
        })?;
        output
    } else {
        missing = input.len() as u64;
        empty_buckets(buckets)
    };
    job.check_cancelled()?;
    Ok(Histogram {
        column: column.to_string(),
        kind: ColumnKind::Int.as_str().to_string(),
        buckets,
        missing,
        invalid: 0,
        outside,
        full_range: None,
        auto_focused: false,
        tags: None,
        annotation_snapshot: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobs::{queue_job, request_cancel, JobKind};
    use polars::prelude::NamedFrom;

    #[test]
    fn integer_histogram_loops_observe_cancellation() {
        let guard = queue_job(JobKind::Analysis, None).unwrap();
        request_cancel(guard.id());
        let job = JobContext::with_job(guard, None);
        let series = Series::new("n".into(), (0..2048).collect::<Vec<i64>>());
        let rows: Vec<usize> = (0..series.len()).collect();
        for range in [None, Some((1, 2))] {
            assert_eq!(
                histogram(
                    "n",
                    &AnalysisColumn::series(&series, &rows),
                    2,
                    range,
                    &HashMap::new(),
                    &job
                )
                .unwrap_err()
                .to_string(),
                "Cancelled."
            );
        }
    }
    #[test]
    fn every_integer_lands_in_its_advertised_bounds() {
        for min in -8..=8 {
            for max in min..=8 {
                for count in 1..=20 {
                    let bins = IntegerBins::new(min, max, count);
                    for value in min..=max {
                        let index = bins.index(value).unwrap();
                        for bucket in 0..count {
                            let inside = value >= bins.edge(bucket)
                                && (value < bins.edge(bucket + 1)
                                    || bins.end_inclusive(bucket)
                                        && value == bins.edge(bucket + 1));
                            assert_eq!(inside, bucket == index);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn full_i128_span_keeps_exact_edges_and_indices() {
        let bins = IntegerBins::new(i128::MIN, i128::MAX, 2);
        assert_eq!(
            (bins.edge(0), bins.edge(1), bins.edge(2)),
            (i128::MIN, 0, i128::MAX)
        );
        for value in [i128::MIN, i128::MIN + 1, -1] {
            assert_eq!(bins.index(value), Some(0));
        }
        for value in [0, 1, i128::MAX - 1, i128::MAX] {
            assert_eq!(bins.index(value), Some(1));
        }
        let bins = IntegerBins::new(i128::MIN, i128::MAX, 200);
        assert_eq!(bins.edge(0), i128::MIN);
        assert_eq!(bins.edge(200), i128::MAX);
        for index in 0..200 {
            assert!(bins.edge(index) < bins.edge(index + 1));
            assert_eq!(bins.index(bins.edge(index)), Some(index));
        }
    }
}
