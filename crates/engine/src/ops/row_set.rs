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
    Ids(Arc<Vec<usize>>),
}

impl From<Vec<usize>> for RowSet {
    fn from(mut ids: Vec<usize>) -> Self {
        ids.shrink_to_fit();
        Self::Ids(Arc::new(ids))
    }
}

impl RowSet {
    pub fn all(total: usize) -> Self {
        Self::Range {
            total,
            excluded: Arc::default(),
        }
    }

    pub fn matches(ids: Vec<usize>, total: usize, job: &JobContext) -> Result<Self, AppError> {
        if ids.len() <= total / 2 || !ids.is_sorted() {
            return Ok(ids.into());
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
        Ok(Self::Range {
            total,
            excluded: Arc::new(excluded),
        })
    }

    /// Keep the cached display order intact when an aggregate only needs membership.
    pub fn in_source_order(&self, total: usize, job: &JobContext) -> Result<Self, AppError> {
        let Self::Ids(ids) = self else {
            return Ok(self.clone());
        };
        if ids.len() == total {
            return Ok(Self::all(total));
        }
        if ids.is_sorted() {
            return Ok(self.clone());
        }
        if ids.len() <= total / 2 {
            return Ok(super::query::source_order(ids, job)?.into());
        }
        let selected = SelectedRows::new(total, self, job)?;
        let mut excluded = Vec::with_capacity(total - ids.len());
        for id in 0..total {
            if id.is_multiple_of(4096) {
                job.check_cancelled()?;
            }
            if !selected.contains(id) {
                excluded.push(id);
            }
        }
        Ok(Self::Range {
            total,
            excluded: Arc::new(excluded),
        })
    }

    pub fn heap_bytes(&self) -> usize {
        let buffer = match self {
            Self::Range { excluded, .. } => excluded,
            Self::Ids(ids) => ids,
        };
        buffer.capacity() * size_of::<usize>()
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Range { total, excluded } => total - excluded.len(),
            Self::Ids(ids) => ids.len(),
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
            Self::Ids(ids) => ids[index],
        })
    }

    pub fn at(&self, position: usize) -> usize {
        self.slice(position..position + 1).next().unwrap()
    }

    pub fn page(&self, range: Range<usize>) -> Cow<'_, [usize]> {
        match self {
            Self::Range { .. } => Cow::Owned(self.slice(range).collect()),
            Self::Ids(ids) => Cow::Borrowed(&ids[range]),
        }
    }

    pub fn source_position(&self, id: usize) -> Option<usize> {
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
            Self::Ids(ids) => ids.binary_search(&id).ok(),
        }
    }

    pub fn explicit(&self) -> Option<&[usize]> {
        match self {
            Self::Range { .. } => None,
            Self::Ids(ids) => Some(ids),
        }
    }

    pub fn into_ids(self) -> Arc<Vec<usize>> {
        match self {
            Self::Ids(ids) => ids,
            Self::Range { .. } => Arc::new(self.iter().collect()),
        }
    }

    pub fn reconcile(&self, ids: &[usize], job: &JobContext) -> Result<Vec<usize>, AppError> {
        if let Self::Ids(rows) = self {
            return select_explicit(ids, rows, SelectionMode::Reconcile, job);
        }
        let mut selected: Vec<_> = ids
            .iter()
            .copied()
            .filter(|&id| self.source_position(id).is_some())
            .collect();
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
                        *self = Self::Ids(Arc::new(self.iter().collect()));
                    }
                } else {
                    *self = Self::Ids(Arc::new(rows));
                }
            }
            Self::Ids(ids) => *ids = Arc::new(select_explicit(&rows, ids, mode, job)?),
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
pub(crate) struct SelectedRows {
    words: Option<Vec<u64>>,
    total: usize,
}

impl SelectedRows {
    pub fn new(total: usize, rows: &RowSet, job: &JobContext) -> Result<Self, AppError> {
        match rows {
            RowSet::Range { excluded, .. } => Self::build(total, excluded, true, job),
            RowSet::Ids(ids) => Self::from_ids(total, ids, job),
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
        Ok(Self {
            words: Some(words),
            total,
        })
    }

    pub fn contains(&self, id: usize) -> bool {
        id < self.total
            && self
                .words
                .as_ref()
                .is_none_or(|words| words[id / 64] & (1 << (id % 64)) != 0)
    }
}
