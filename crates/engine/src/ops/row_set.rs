use std::{borrow::Cow, ops::Range, sync::Arc};

use crate::{
    error::{messages::SELECTION_CHANGED, AppError},
    jobs::JobContext,
};

/// Dense results in source order need only the missing IDs. Other orders stay explicit.
#[derive(Debug, Clone)]
pub(crate) enum RowSet {
    Range {
        total: usize,
        excluded: Arc<Vec<usize>>,
    },
    Ids {
        ids: Arc<Vec<usize>>,
        source_order: bool,
    },
}

impl From<Vec<usize>> for RowSet {
    fn from(ids: Vec<usize>) -> Self {
        let source_order = ids.is_sorted();
        Self::indexed(ids, source_order)
    }
}

impl RowSet {
    fn indexed(mut ids: Vec<usize>, source_order: bool) -> Self {
        ids.shrink_to_fit();
        Self::Ids {
            ids: Arc::new(ids),
            source_order,
        }
    }

    pub fn all(total: usize) -> Self {
        Self::ordered(total, Vec::new(), true)
    }

    pub fn matches(ids: Vec<usize>, total: usize, job: &JobContext) -> Result<Self, AppError> {
        let source_order = ids.is_sorted();
        if !source_order || ids.len() <= total / 2 {
            return Ok(Self::indexed(ids, source_order));
        }
        if ids.len() == total {
            return Ok(Self::all(total));
        }
        let mut excluded = Vec::with_capacity(total - ids.len());
        let mut start = 0;
        for (position, &id) in ids.iter().enumerate() {
            if position.is_multiple_of(4096) {
                job.check_cancelled()?;
            }
            if start < id {
                excluded.extend(start..id);
            }
            start = id + 1;
        }
        excluded.extend(start..total);
        Ok(Self::ordered(total, excluded, true))
    }

    pub fn reordered(&self) -> Option<&[usize]> {
        match self {
            Self::Ids {
                ids,
                source_order: false,
            } => Some(ids),
            _ => None,
        }
    }

    /// Restore source order without changing the cached display order.
    pub fn in_source_order(&self, total: usize, job: &JobContext) -> Result<Self, AppError> {
        if self.len() == total {
            return Ok(Self::all(total));
        }
        let Some(ids) = self.reordered() else {
            return Ok(self.clone());
        };
        let dense = ids.len() > total / 2;
        let ordered = SelectedRows::ordered_ids(total, ids, dense, job)?;
        Ok(Self::ordered(total, ordered, dense))
    }

    pub(super) fn ordered(total: usize, ids: Vec<usize>, excluded: bool) -> Self {
        if excluded {
            Self::Range {
                total,
                excluded: Arc::new(ids),
            }
        } else {
            Self::indexed(ids, true)
        }
    }

    pub fn heap_bytes(&self) -> usize {
        let buffer = match self {
            Self::Range { excluded, .. } => excluded,
            Self::Ids { ids, .. } => ids,
        };
        buffer.capacity() * size_of::<usize>()
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Range { total, excluded } => total - excluded.len(),
            Self::Ids { ids, .. } => ids.len(),
        }
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.slice(0..self.len())
    }

    fn slice(&self, range: Range<usize>) -> impl ExactSizeIterator<Item = usize> + '_ {
        let mut skipped = 0;
        if let Self::Range { excluded, .. } = self {
            // Each missing ID shifts every result at or after its logical position.
            let mut end = excluded.len();
            while skipped < end {
                let mid = skipped + (end - skipped) / 2;
                if excluded[mid] - mid <= range.start {
                    skipped = mid + 1;
                } else {
                    end = mid;
                }
            }
        }
        range.map(move |index| match self {
            Self::Range { excluded, .. } => {
                while excluded.get(skipped) == Some(&(index + skipped)) {
                    skipped += 1;
                }
                index + skipped
            }
            Self::Ids { ids, .. } => ids[index],
        })
    }

    pub fn at(&self, position: usize) -> usize {
        self.slice(position..position + 1).next().unwrap()
    }

    pub fn page(&self, range: Range<usize>) -> Cow<'_, [usize]> {
        match self {
            Self::Range { .. } => Cow::Owned(self.slice(range).collect()),
            Self::Ids { ids, .. } => Cow::Borrowed(&ids[range]),
        }
    }

    pub fn position(&self, id: usize, job: &JobContext) -> Result<Option<usize>, AppError> {
        let Some(rows) = self.reordered() else {
            return Ok(self.source_position(id));
        };
        for (index, chunk) in rows.chunks(4096).enumerate() {
            job.check_cancelled()?;
            if let Some(offset) = chunk.iter().position(|&row| row == id) {
                return Ok(Some(index * 4096 + offset));
            }
        }
        Ok(None)
    }

    pub fn contains(&self, id: usize) -> bool {
        match self.reordered() {
            Some(rows) => rows.contains(&id),
            None => self.source_position(id).is_some(),
        }
    }

    fn source_position(&self, id: usize) -> Option<usize> {
        match self {
            Self::Range { total, excluded } => {
                if id >= *total {
                    return None;
                }
                excluded
                    .binary_search(&id)
                    .err()
                    .map(|skipped| id - skipped)
            }
            Self::Ids { ids, .. } => ids.binary_search(&id).ok(),
        }
    }

    pub fn explicit(&self) -> Option<&[usize]> {
        match self {
            Self::Range { .. } => None,
            Self::Ids { ids, .. } => Some(ids),
        }
    }

    pub fn into_ids(self) -> Arc<Vec<usize>> {
        match self {
            Self::Ids { ids, .. } => ids,
            Self::Range { .. } => Arc::new(self.iter().collect()),
        }
    }

    pub fn reconcile(&self, ids: &[usize], job: &JobContext) -> Result<Vec<usize>, AppError> {
        job.check_cancelled()?;
        if let &[id] = ids {
            return Ok(self.position(id, job)?.map(|_| id).into_iter().collect());
        }
        if let Self::Ids {
            ids: rows,
            source_order,
        } = self
        {
            // Scan once for a custom display order or a large selection.
            if !source_order || ids.len() > rows.len() / 4 {
                return select_explicit(ids, rows, SelectionMode::Reconcile, job);
            }
        }
        let mut selected = Vec::with_capacity(ids.len().min(self.len()));
        for chunk in ids.chunks(4096) {
            job.check_cancelled()?;
            selected.extend(
                chunk
                    .iter()
                    .copied()
                    .filter(|&id| self.source_position(id).is_some()),
            );
        }
        selected.sort_unstable();
        selected.dedup();
        Ok(selected)
    }

    pub(crate) fn select(
        &mut self,
        rows: Vec<usize>,
        mode: SelectionMode,
        job: &JobContext,
    ) -> Result<(), AppError> {
        job.check_cancelled()?;
        match self {
            Self::Range { total, excluded } => {
                let stale = || AppError::StaleResult(SELECTION_CHANGED);
                let mut rows = rows;
                rows.sort_unstable();
                rows.dedup();
                if let Some(index) = rows.last().filter(|&&id| id >= *total) {
                    if matches!(mode, SelectionMode::Include { unfiltered: true }) {
                        return Err(AppError::NotFound(format!(
                            "Row index out of range: {index}."
                        )));
                    }
                    return Err(stale());
                }
                if rows.iter().any(|id| excluded.binary_search(id).is_ok()) {
                    return Err(stale());
                }
                if matches!(mode, SelectionMode::Exclude) {
                    if !excluded.is_empty() {
                        rows.extend_from_slice(excluded);
                        rows.sort_unstable();
                    }
                    *excluded = Arc::new(rows);
                    if excluded.len() > *total / 2 {
                        *self = Self::indexed(self.iter().collect(), true);
                    }
                } else {
                    *self = Self::indexed(rows, true);
                }
            }
            Self::Ids { ids, .. } => *self = select_explicit(&rows, ids, mode, job)?.into(),
        }
        Ok(())
    }
}

pub(crate) enum SelectionMode {
    Reconcile,
    Include { unfiltered: bool },
    Exclude,
}

impl SelectionMode {
    pub fn include(spec: &super::query::QuerySpec) -> Self {
        Self::Include {
            unfiltered: super::query::is_unconditional_page(spec),
        }
    }
}

/// Refreshes may drop stale IDs. Writes must match every requested ID.
fn select_explicit(
    selected: &[usize],
    result: &[usize],
    mode: SelectionMode,
    job: &JobContext,
) -> Result<Vec<usize>, AppError> {
    let count = match mode {
        SelectionMode::Exclude => result.len().saturating_sub(selected.len()),
        _ => selected.len().min(result.len()),
    };
    let mut rows = Vec::with_capacity(count);
    let exclude = matches!(mode, SelectionMode::Exclude);
    let mut unchecked: std::collections::HashSet<_> = selected.iter().copied().collect();
    for (position, &id) in result.iter().enumerate() {
        if !exclude && unchecked.is_empty() {
            break;
        }
        if position.is_multiple_of(4096) {
            job.check_cancelled()?;
        }
        if unchecked.remove(&id) != exclude {
            rows.push(id);
        }
    }
    if !unchecked.is_empty() && !matches!(mode, SelectionMode::Reconcile) {
        return Err(AppError::StaleResult(SELECTION_CHANGED));
    }
    Ok(rows)
}

/// A compact membership bitmap, independent of the result's display order.
/// No bitmap is allocated when the result includes every source row.
#[derive(Debug)]
pub(crate) struct SelectedRows {
    words: Option<Vec<u64>>,
    total: usize,
}

impl SelectedRows {
    pub(super) fn heap_bytes(&self) -> usize {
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

    pub(super) fn prefer_bitmap(total: usize, count: usize) -> bool {
        count >= total.div_ceil(64)
    }

    /// First through last hit in each nonempty word, clipped to the requested rows.
    pub(super) fn spans(
        &self,
        rows: Range<usize>,
    ) -> impl DoubleEndedIterator<Item = Range<usize>> + '_ {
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
    pub(super) fn ordered_ids(
        total: usize,
        ids: &[usize],
        complement: bool,
        job: &JobContext,
    ) -> Result<Vec<usize>, AppError> {
        // Keep the smaller sort buffer for sparse results.
        if !complement && !Self::prefer_bitmap(total, ids.len()) {
            return super::query::source_order(ids, job);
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
    pub(super) fn bitmap_ids(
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

#[test]
fn bitmap_spans_skip_empty_words_and_clip_both_edges() {
    let rows =
        SelectedRows::from_ids(201, &[0, 3, 63, 128, 191, 195, 200], &JobContext::none()).unwrap();
    assert!(rows.spans(1..200).eq([3..64, 128..192, 195..196]));
    assert!(rows.spans(64..128).next().is_none());
    assert!(rows.spans(63..63).next().is_none());
    assert_eq!(rows.spans(129..usize::MAX).next_back(), Some(195..201));
}

#[test]
fn restored_order_preserves_display_order_and_selection_across_bitmap_boundaries() {
    let job = JobContext::none();
    let total = 8193;
    for count in [2, 128, 129, 4096, 4097, 8192, total] {
        let ids: Vec<_> = (0..count).map(|i| i * (total - 1) / (count - 1)).collect();
        let displayed = RowSet::matches(ids.iter().rev().copied().collect(), total, &job).unwrap();
        let source = displayed.in_source_order(total, &job).unwrap();
        assert!(source.iter().eq(ids.iter().copied()));
        assert!(displayed.iter().eq(ids.iter().rev().copied()));
        for (rows, first, last) in [(&source, 0, total - 1), (&displayed, total - 1, 0)] {
            assert_eq!(rows.position(last, &job).unwrap(), Some(count - 1));
            assert_eq!(rows.reconcile(&[last], &job).unwrap(), [last]);
            assert!(rows.reconcile(&[total], &job).unwrap().is_empty());
            assert_eq!(
                rows.reconcile(&[last, total, first, last], &job).unwrap(),
                [first, last]
            );
        }
    }
}
