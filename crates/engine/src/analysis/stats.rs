use std::{borrow::Cow, cell::Cell, cmp::Reverse, collections::HashMap, convert::identity};

use polars::prelude::{DataType, Series};
use serde::Serialize;

use super::key_table::{reserve_entry, table_bytes, ALLOCATION_OVERHEAD};
use super::{AggregationLimits, AGGREGATION_LIMITS};
use crate::analysis::infer::{dtype_kind, ColumnKind, KindFlags};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::CellKind;
use crate::value_utils::{bounded_text as text, json_kind};

#[cfg(test)]
mod tests;

const TOP_VALUES: usize = 20;
/// The rare list is bounded too: the UI must never receive every unique value.
const RARE_VALUES: usize = 20;

#[derive(Debug, Clone, Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct ValueCount {
    #[serde(rename = "valueKind", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub value_kind: Option<CellKind>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[ts(as = "Option<bool>", optional)]
    pub quoted: bool,
    pub value: String,
    #[ts(type = "number")]
    pub count: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct ColumnStats {
    pub column: String,
    pub kind: String,
    #[ts(type = "number")]
    pub missing: u64,
    #[ts(type = "number")]
    pub unique: u64,
    pub top: Vec<ValueCount>,
    pub rare: Vec<ValueCount>,
    // First frequency omitted from a size-limited desktop prefetch.
    #[serde(rename = "rareMoreAt", skip_serializing_if = "Option::is_none")]
    #[ts(as = "Option<f64>", optional)]
    pub rare_more_at: Option<u64>,
}

impl ColumnStats {
    // Limit speculative text only. Never truncate a value or split a frequency tie.
    pub(crate) fn limit_rare_prefetch(&mut self, requested: u64, mut bytes: usize) {
        for item in self.rare.iter().filter(|item| item.count > requested) {
            let Some(rest) = bytes.checked_sub(item.value.len()) else {
                let cutoff = item.count;
                self.rare_more_at = Some(cutoff);
                self.rare.retain(|other| other.count < cutoff);
                break;
            };
            bytes = rest;
        }
    }
}

/// One pass over `series`: missing count, distinct values, and the column kind.
pub fn summarize_series(
    column: &str,
    series: &Series,
    rare_max: u64,
) -> Result<ColumnStats, AppError> {
    let job = JobContext::none();
    let mut accumulator = StatsAccumulator::new(column, series.dtype());
    accumulator.observe(series, 0..series.len(), &job)?;
    accumulator.finish(rare_max, &job)
}

/// Exact statistics retain distinct values, not the source column or frame.
/// Top and rare ranking retain only their bounded output, instead of sorting
/// and allocating a second vector containing every distinct value.
pub(crate) struct StatsAccumulator {
    column: String,
    hinted: Option<ColumnKind>,
    flags: KindFlags,
    counts: HashMap<(Cow<'static, str>, Option<CellKind>), Cell<u64>>,
    missing: u64,
    limits: AggregationLimits,
    key_bytes: usize,
    failure: Option<String>,
}

impl StatsAccumulator {
    pub fn new(column: &str, dtype: &DataType) -> Self {
        Self::with_limits(column, dtype_kind(dtype), AGGREGATION_LIMITS)
    }

    pub(crate) fn with_limits(
        column: &str,
        hinted: Option<ColumnKind>,
        limits: AggregationLimits,
    ) -> Self {
        Self {
            column: column.into(),
            hinted,
            flags: KindFlags::default(),
            counts: HashMap::new(),
            missing: 0,
            limits,
            key_bytes: 0,
            failure: None,
        }
    }

    pub fn observe(
        &mut self,
        series: &Series,
        rows: impl IntoIterator<Item = usize>,
        job: &JobContext,
    ) -> Result<(), AppError> {
        self.observe_tagged(series, rows, job, |_| Ok(json_kind::CSV))
    }

    pub(crate) fn observe_tagged(
        &mut self,
        series: &Series,
        rows: impl IntoIterator<Item = usize>,
        job: &JobContext,
        tag: impl Fn(usize) -> Result<u8, AppError>,
    ) -> Result<(), AppError> {
        if let Some(error) = &self.failure {
            return Err(AppError::Message(error.clone()));
        }
        let result = self.observe_rows(series, rows, job, tag);
        if let Err(error) = &result {
            self.failure = Some(error.to_string());
            self.counts = HashMap::new();
            self.key_bytes = 0;
        }
        result
    }

    fn observe_rows(
        &mut self,
        series: &Series,
        rows: impl IntoIterator<Item = usize>,
        job: &JobContext,
        tag: impl Fn(usize) -> Result<u8, AppError>,
    ) -> Result<(), AppError> {
        self.check_budget(self.key_bytes, table_bytes(&self.counts))?;
        for (index, row) in rows.into_iter().enumerate() {
            if index % 1024 == 0 {
                job.check_cancelled()?;
            }
            let Ok(value) = series.get(row) else {
                self.missing += 1;
                continue;
            };
            // Output clones do not exist during observation. Their reserved
            // space can format one typed/list value, including repeats
            // when steady-state accounting is exactly at the limit.
            let retained = self
                .fixed_bytes()
                .saturating_add(self.key_bytes)
                .saturating_add(table_bytes(&self.counts));
            let available = self
                .limits
                .bytes
                .saturating_sub(retained)
                .saturating_sub(ALLOCATION_OVERHEAD);
            let Some(text) =
                text::present_text(&value, available).map_err(|()| self.limit_error())?
            else {
                self.missing += 1;
                continue;
            };
            let tag = tag(row)?;
            let kind = if tag == json_kind::CSV {
                None
            } else {
                Some(json_kind::cell_kind(tag, &value)?)
            };
            // Borrow the composite key on hits, including long repeated JSON values.
            if let Some(count) = self.counts.get(&(Cow::Borrowed(text.as_ref()), kind)) {
                count.set(count.get() + 1);
                continue;
            }
            if self.counts.len() >= self.limits.distinct {
                return Err(self.limit_error());
            }
            let key_bytes = self
                .key_bytes
                .saturating_add(match &text {
                    Cow::Borrowed(s) => s.len(),
                    Cow::Owned(s) => s.capacity(),
                })
                .saturating_add(ALLOCATION_OVERHEAD);
            let available = self
                .limits
                .bytes
                .saturating_sub(self.aggregation_bytes(key_bytes, 0));
            reserve_entry(&mut self.counts, available).map_err(|_| self.limit_error())?;
            if self.hinted.is_none() {
                self.flags.observe_tagged(tag, &value)?;
            }
            self.counts
                .insert((Cow::Owned(text.into_owned()), kind), Cell::new(1));
            self.key_bytes = key_bytes;
        }
        job.check_cancelled()
    }

    pub(crate) fn needs_source_kind(&self) -> bool {
        self.hinted.is_none() && self.flags.nonblank_kind() == ColumnKind::Null
    }

    pub fn finish(self, rare_max: u64, job: &JobContext) -> Result<ColumnStats, AppError> {
        if let Some(error) = &self.failure {
            return Err(AppError::Message(error.clone()));
        }
        self.check_budget(self.key_bytes, table_bytes(&self.counts))?;
        let kind = self.hinted.unwrap_or_else(|| self.flags.finish());
        let unique = self.counts.len() as u64;
        let mut top = Vec::with_capacity(TOP_VALUES);
        let mut rare = Vec::with_capacity(RARE_VALUES);
        for (index, ((value, value_kind), count)) in self.counts.into_iter().enumerate() {
            if index % 1024 == 0 {
                job.check_cancelled()?;
            }
            let count = count.get();
            let item = ValueCount {
                value_kind,
                quoted: false,
                value: value.into_owned(),
                count,
            };
            if count <= rare_max {
                if let Some(index) = insertion_index(&rare, &item, RARE_VALUES, identity) {
                    if rare.len() == RARE_VALUES {
                        rare.pop();
                    }
                    rare.insert(index, item.clone());
                }
            }
            if let Some(index) = insertion_index(&top, &item, TOP_VALUES, Reverse) {
                if top.len() == TOP_VALUES {
                    top.pop();
                }
                top.insert(index, item);
            }
        }
        for item in top.iter_mut().chain(&mut rare) {
            item.quoted =
                item.value_kind == Some(CellKind::String) && json_kind::quote_string(&item.value);
        }
        job.check_cancelled()?;
        Ok(ColumnStats {
            column: self.column,
            kind: kind.as_str().into(),
            missing: self.missing,
            unique,
            top,
            rare,
            rare_more_at: None,
        })
    }

    fn fixed_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.column.capacity()
            + ALLOCATION_OVERHEAD
            + (TOP_VALUES + RARE_VALUES) * std::mem::size_of::<ValueCount>()
            + 2 * ALLOCATION_OVERHEAD
    }

    #[cfg(test)]
    fn accounted_bytes(&self) -> usize {
        self.aggregation_bytes(self.key_bytes, table_bytes(&self.counts))
    }

    fn aggregation_bytes(&self, key_bytes: usize, table_bytes: usize) -> usize {
        // Reserve a second copy of every key for temporary formatting and the
        // bounded rare/top output. This is an aggregation-allocation budget,
        // not a claim about the input batch or whole-process RSS.
        self.fixed_bytes()
            .saturating_add(key_bytes.saturating_mul(2))
            .saturating_add(table_bytes)
    }

    fn check_budget(&self, key_bytes: usize, table_bytes: usize) -> Result<(), AppError> {
        if self.aggregation_bytes(key_bytes, table_bytes) > self.limits.bytes {
            return Err(self.limit_error());
        }
        Ok(())
    }

    fn limit_error(&self) -> AppError {
        let bytes = if self.limits.bytes.is_multiple_of(1024 * 1024) {
            format!("{} MiB", self.limits.bytes / (1024 * 1024))
        } else {
            format!("{} bytes", self.limits.bytes)
        };
        AppError::InvalidInput(format!("Exact column statistics exceed the limit ({} distinct values / {} aggregation memory). Narrow the current filters and try again.", self.limits.distinct, bytes))
    }
}

fn insertion_index<K: Ord>(
    items: &[ValueCount],
    candidate: &ValueCount,
    limit: usize,
    rank: impl Fn(u64) -> K,
) -> Option<usize> {
    let index = items
        .binary_search_by(|item| {
            rank(item.count)
                .cmp(&rank(candidate.count))
                .then_with(|| item.value.cmp(&candidate.value))
                .then_with(|| item.value_kind.cmp(&candidate.value_kind))
        })
        .unwrap_or_else(|index| index);
    (index < limit).then_some(index)
}
