use std::ops::Range;

use anyhow::Result;

use super::PROJECT_BATCH_ROWS;
use crate::jobs::JobContext;

fn in_group<'a>(sorted: &'a [usize], group: &Range<usize>) -> &'a [usize] {
    let first = sorted.partition_point(|&row| row < group.start);
    let last = sorted.partition_point(|&row| row < group.end);
    &sorted[first..last]
}

// Keep full scans lazy, even when a footer claims a very large row count.
pub(super) enum Batches {
    Contiguous(Range<usize>),
    Selected(Vec<Range<usize>>),
}

impl Batches {
    pub(super) fn excluding(mut group: Range<usize>, excluded: &[usize]) -> Self {
        let mut missing = in_group(excluded, &group);
        if missing.len() == group.len() {
            return Self::Contiguous(0..0);
        }
        while missing.first() == Some(&group.start) {
            group.start += 1;
            missing = &missing[1..];
        }
        while missing.last() == Some(&(group.end - 1)) {
            group.end -= 1;
            missing = &missing[..missing.len() - 1];
        }
        Self::Contiguous(group)
    }

    pub(super) fn for_rows(group: Range<usize>, sorted: &[usize]) -> Self {
        let mut pending = in_group(sorted, &group);
        let mut batches = Vec::new();
        while let Some(&start) = pending.first() {
            let limit = start.saturating_add(PROJECT_BATCH_ROWS);
            let count = pending.partition_point(|&row| row < limit);
            batches.push(start..pending[count - 1] + 1);
            pending = &pending[count..];
        }
        Self::Selected(batches)
    }

    pub(super) fn for_bitmap<I: DoubleEndedIterator<Item = Range<usize>>>(
        mut group: Range<usize>,
        spans: &impl Fn(Range<usize>) -> I,
        job: &JobContext,
    ) -> Result<Self> {
        let mut batches = Vec::new();
        let batch_end = |start: usize| start.saturating_add(PROJECT_BATCH_ROWS).min(group.end);
        while !group.is_empty() {
            job.check_cancelled()?;
            let limit = batch_end(group.start);
            let Some(first) = spans(group.start..limit).next() else {
                group.start = limit;
                continue;
            };
            group.start = batch_end(first.start);
            let end = spans(first.end..group.start)
                .next_back()
                .map_or(first.end, |last| last.end);
            batches.push(first.start..end);
        }
        Ok(Self::Selected(batches))
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Contiguous(range) => range.len().div_ceil(PROJECT_BATCH_ROWS),
            Self::Selected(batches) => batches.len(),
        }
    }

    pub(super) fn get(&self, index: usize) -> Option<Range<usize>> {
        match self {
            Self::Contiguous(range) => {
                let start = range.clone().step_by(PROJECT_BATCH_ROWS).nth(index)?;
                Some(start..start.saturating_add(PROJECT_BATCH_ROWS).min(range.end))
            }
            Self::Selected(batches) => batches.get(index).cloned(),
        }
    }

    pub(super) fn covering(&self, row: usize) -> Option<(usize, Range<usize>)> {
        let index = match self {
            Self::Contiguous(range) => row.checked_sub(range.start)? / PROJECT_BATCH_ROWS,
            Self::Selected(batches) => batches.partition_point(|range| range.end <= row),
        };
        let range = self.get(index)?;
        range.contains(&row).then_some((index, range))
    }
}
