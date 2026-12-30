use std::ops::Range;

use super::RowSet;
use crate::{error::AppError, jobs::JobContext, ops::query::source_order};

/// An auxiliary index for repeated lookups without changing the display order.
#[derive(Debug)]
pub(crate) enum RowIndex {
    Bitmap(SelectedRows),
    Ordered(RowSet),
    Sparse(Vec<usize>),
}

impl RowIndex {
    pub fn from_sorted(ids: Vec<usize>, job: &JobContext) -> Result<Self, AppError> {
        if let Some(end) = ids.last().and_then(|id| id.checked_add(1)) {
            if SelectedRows::prefer_bitmap(end, ids.len()) {
                return Ok(Self::Bitmap(SelectedRows::from_ids(end, &ids, job)?));
            }
        }
        Ok(Self::Sparse(ids))
    }

    pub fn new(total: usize, rows: &RowSet, job: &JobContext) -> Result<Self, AppError> {
        Ok(match rows {
            RowSet::Ids { ids, .. } if SelectedRows::prefer_bitmap(total, ids.len()) => {
                Self::Bitmap(SelectedRows::from_ids(total, ids, job)?)
            }
            RowSet::Ids {
                ids,
                source_order: false,
            } => Self::Sparse(source_order(ids, job)?),
            _ => Self::Ordered(rows.clone()),
        })
    }

    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Ordered(_) => 0, // Uses the original row buffer.
            Self::Bitmap(rows) => rows.heap_bytes(),
            Self::Sparse(ids) => ids.capacity() * size_of::<usize>(),
        }
    }

    pub fn contains(&self, row: usize) -> bool {
        match self {
            Self::Ordered(rows) => rows.contains(row),
            Self::Bitmap(rows) => rows.contains(row),
            Self::Sparse(ids) => ids.binary_search(&row).is_ok(),
        }
    }
}

/// A compact membership bitmap, independent of the result's display order.
/// No bitmap is allocated when the result includes every source row.
#[derive(Debug)]
pub(crate) struct SelectedRows {
    words: Option<Vec<u64>>,
    total: usize,
}

impl SelectedRows {
    fn heap_bytes(&self) -> usize {
        self.words
            .as_ref()
            .map_or(0, |bits| bits.capacity() * size_of::<u64>())
    }

    pub fn new(total: usize, rows: &RowSet, job: &JobContext) -> Result<Self, AppError> {
        match rows {
            RowSet::Range { excluded, .. } => Self::build(total, excluded, true, job),
            RowSet::Ids { ids, .. } => Self::from_ids(total, ids, job),
        }
    }

    pub fn from_ids(total: usize, ids: &[usize], job: &JobContext) -> Result<Self, AppError> {
        Self::build(total, ids, false, job)
    }

    fn build(
        total: usize,
        ids: &[usize],
        excluded: bool,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        if (excluded && ids.is_empty()) || (!excluded && ids.len() == total) {
            return Ok(Self { words: None, total });
        }
        Ok(Self {
            words: Some(Self::bitmap(total, ids, excluded, job)?),
            total,
        })
    }

    fn bitmap(
        total: usize,
        ids: &[usize],
        excluded: bool,
        job: &JobContext,
    ) -> Result<Vec<u64>, AppError> {
        let initial = if excluded { u64::MAX } else { 0 };
        let mut words = vec![initial; total.div_ceil(64)];
        for chunk in ids.chunks(4096) {
            job.check_cancelled()?;
            for &id in chunk {
                if id < total {
                    words[id / 64] ^= 1 << (id % 64);
                }
            }
        }
        Ok(words)
    }

    pub fn prefer_bitmap(total: usize, count: usize) -> bool {
        count >= total.div_ceil(64)
    }

    /// First through last hit in each nonempty word, clipped to the requested rows.
    pub fn spans(&self, rows: Range<usize>) -> impl DoubleEndedIterator<Item = Range<usize>> + '_ {
        let end = rows.end.min(self.total);
        let start = rows.start.min(end);
        (start / 64..end.div_ceil(64)).filter_map(move |i| {
            let base = i * 64;
            let mut word = self.words.as_ref().map_or(u64::MAX, |words| words[i]);
            word &= u64::MAX << start.saturating_sub(base);
            word &= u64::MAX >> (64 - (end - base).min(64));
            (word != 0).then(|| {
                base + word.trailing_zeros() as usize..base + (64 - word.leading_zeros() as usize)
            })
        })
    }

    /// Enumerate unique source IDs or their complement, whichever the caller needs.
    pub fn ordered_ids(
        total: usize,
        ids: &[usize],
        complement: bool,
        job: &JobContext,
    ) -> Result<Vec<usize>, AppError> {
        // Keep the smaller sort buffer for sparse results.
        if !complement && !Self::prefer_bitmap(total, ids.len()) {
            return source_order(ids, job);
        }
        let words = Self::bitmap(total, ids, complement, job)?;
        let count = if complement {
            total - ids.len()
        } else {
            ids.len()
        };
        Self::bitmap_ids(&words, total, false, 0..count, job)
    }

    /// Skip whole words when a large, uncached selection needs only a late page.
    pub fn bitmap_ids(
        words: &[u64],
        total: usize,
        complement: bool,
        range: Range<usize>,
        job: &JobContext,
    ) -> Result<Vec<usize>, AppError> {
        let mut ids = Vec::with_capacity(range.len());
        let mut skip = range.start;
        for (index, &bits) in words.iter().enumerate() {
            if index.is_multiple_of(64) {
                job.check_cancelled()?;
            }
            if ids.len() == range.len() {
                break;
            }
            let mut word = if complement { !bits } else { bits };
            if skip > 0 && skip >= word.count_ones() as usize {
                skip -= word.count_ones() as usize;
                continue;
            }
            while word != 0 && ids.len() < range.len() {
                let id = index * 64 + word.trailing_zeros() as usize;
                if skip > 0 {
                    skip -= 1;
                } else if id < total {
                    ids.push(id);
                }
                word &= word - 1;
            }
        }
        Ok(ids)
    }

    pub fn contains(&self, id: usize) -> bool {
        id < self.total
            && self
                .words
                .as_ref()
                .is_none_or(|words| words[id / 64] & (1 << (id % 64)) != 0)
    }
}
