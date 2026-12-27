use std::{collections::HashMap, mem::size_of};

use crate::{
    analysis::{
        key_table::{reserve_entry, table_peak_bytes, ALLOCATION_OVERHEAD},
        AggregationLimits,
    },
    error::AppError,
    jobs::JobContext,
};

pub(super) struct ExtractValue {
    pub value: String,
    pub count: u64,
    pub rows: u64,
}

pub(super) const MAX_VALUE_BYTES: usize = 64 * 1024;

struct Count {
    occurrences: u64,
    rows: u64,
    last_row: usize,
}

/// Rows arrive once in source order, with every selected column of one row
/// adjacent. A last-seen ID counts a row once without retaining hit/row sets.
pub(super) struct Accumulator {
    counts: HashMap<String, Count>,
    bytes: usize,
    scratch: usize,
    limits: AggregationLimits,
}

pub(super) fn limit_error() -> AppError {
    AppError::Message("Extraction exceeds the exact aggregation limit. Narrow the rows or columns and run again; no complete result was produced.".into())
}

impl Accumulator {
    pub fn new(limits: AggregationLimits) -> Self {
        Self {
            counts: HashMap::new(),
            bytes: 0,
            scratch: 0,
            limits,
        }
    }

    pub fn available(&self) -> usize {
        self.limits
            .bytes
            .saturating_sub(self.bytes)
            .saturating_sub(table_peak_bytes(&self.counts))
    }

    // Keep room for the largest decoded cell, regardless of when it occurs.
    pub fn reserve_scratch(&mut self, bytes: usize) -> Result<(), AppError> {
        if bytes > self.scratch {
            if bytes > self.available() {
                return Err(limit_error());
            }
            self.scratch = bytes;
        }
        Ok(())
    }

    pub fn finish(self, job: &JobContext) -> Result<Vec<ExtractValue>, AppError> {
        job.check_cancelled()?;
        let mut values = Vec::new();
        values
            .try_reserve_exact(self.counts.len())
            .map_err(|_| limit_error())?;
        for (index, (value, count)) in self.counts.into_iter().enumerate() {
            if index.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            values.push(ExtractValue {
                value,
                count: count.occurrences,
                rows: count.rows,
            });
        }
        // Sorting is bounded by the distinct limit. Stable ties use raw values.
        values.sort_unstable_by(|a, b| b.count.cmp(&a.count).then_with(|| a.value.cmp(&b.value)));
        job.check_cancelled()?;
        Ok(values)
    }

    pub fn observe(&mut self, row: usize, value: &str) -> Result<(), AppError> {
        if value.len() > MAX_VALUE_BYTES {
            return Err(AppError::Message("An extracted value exceeds 64 KiB. Choose a narrower pattern; no complete result was produced.".into()));
        }
        if let Some(count) = self.counts.get_mut(value) {
            count.occurrences = count.occurrences.checked_add(1).ok_or_else(limit_error)?;
            if count.last_row != row {
                count.rows += 1;
                count.last_row = row;
            }
        } else {
            if self.counts.len() >= self.limits.distinct {
                return Err(limit_error());
            }
            // The ranked output vector coexists with the map during finish.
            let bytes = self
                .bytes
                .saturating_add(value.len())
                .saturating_add(ALLOCATION_OVERHEAD + size_of::<ExtractValue>());
            let budget = self
                .limits
                .bytes
                .saturating_sub(bytes)
                .saturating_sub(self.scratch);
            reserve_entry(&mut self.counts, budget).map_err(|_| limit_error())?;
            self.bytes = bytes;
            self.counts.insert(
                value.into(),
                Count {
                    occurrences: 1,
                    rows: 1,
                    last_row: row,
                },
            );
        }
        Ok(())
    }
}

#[test]
fn key_order_does_not_change_the_budget_across_table_growth() {
    let long = "x".repeat(1024);
    let scan = |keys: [&str; 5], scratch| {
        let mut counts = Accumulator::new(AggregationLimits {
            distinct: 5,
            bytes: 3200,
        });
        for (row, key) in keys.iter().enumerate() {
            if key.len() == long.len() {
                counts.reserve_scratch(scratch)?;
            }
            counts.observe(row, key)?;
        }
        counts.finish(&JobContext::none())
    };
    let keys = [long.as_str(), "a", "b", "c", "d"];
    let mut reversed = keys;
    reversed.reverse();
    for order in [keys, reversed] {
        assert_eq!(scan(order, 1024).unwrap().len(), 5);
        assert!(scan(order, 2048).is_err());
    }
}
