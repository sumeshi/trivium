use std::{borrow::Cow, ops::Range, sync::Arc};

use sha2::{Digest, Sha256};

mod membership;
pub(crate) use membership::RowIndex;
pub(super) use membership::SelectedRows;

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
        // A scan may have opened a replacement file after the project metadata was read.
        let last = if source_order {
            ids.last()
        } else {
            ids.iter().max()
        };
        if ids.len() > total || last.is_some_and(|&id| id >= total) {
            return Err(AppError::StaleResult(SELECTION_CHANGED));
        }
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
            Self::Ids { ids, source_order } if !source_order => Some(ids),
            _ => None,
        }
    }

    pub fn interleaved(&self) -> Option<&[usize]> {
        self.reordered()
            .filter(|ids| !ids.is_sorted_by(|a, b| a > b))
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

    /// Bind membership and display order without expanding a dense result.
    pub(super) fn token(&self, mut hash: Sha256, job: &JobContext) -> Result<String, AppError> {
        let ids = match self {
            Self::Range { total, excluded } => {
                hash.update(b"all");
                hash.update((*total as u64).to_le_bytes());
                excluded
            }
            Self::Ids { ids, .. } => ids,
        };
        for chunk in ids.chunks(4096) {
            job.check_cancelled()?;
            for &id in chunk {
                hash.update((id as u64).to_le_bytes());
            }
        }
        Ok(format!("{:x}", hash.finalize()))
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
        self.matching_ids(ids, SelectionMode::Reconcile, job)
    }

    /// Refreshes may drop stale IDs. Writes must match every requested ID.
    fn matching_ids(
        &self,
        ids: &[usize],
        mode: SelectionMode,
        job: &JobContext,
    ) -> Result<Vec<usize>, AppError> {
        job.check_cancelled()?;
        let exclude = matches!(mode, SelectionMode::Exclude);
        let count = if exclude {
            self.len().saturating_sub(ids.len())
        } else {
            self.len().min(ids.len())
        };
        let mut selected = Vec::with_capacity(count);
        // A few position lookups cost less than hashing each displayed row.
        const POSITION_LIMIT: usize = 8;
        let order = self.reordered();
        let scan = exclude
            || ids.len() > POSITION_LIMIT && (order.is_some() || ids.len() > self.len() / 4);
        let stale = if let Some(rows) = self.explicit().filter(|_| scan) {
            let mut unchecked: std::collections::HashSet<_> = ids.iter().copied().collect();
            for (position, &id) in rows.iter().enumerate() {
                if !exclude && unchecked.is_empty() {
                    break;
                }
                if position.is_multiple_of(4096) {
                    job.check_cancelled()?;
                }
                if unchecked.remove(&id) != exclude {
                    selected.push(id);
                }
            }
            !unchecked.is_empty()
        } else {
            for chunk in ids.chunks(4096) {
                job.check_cancelled()?;
                for &id in chunk {
                    if let Some(position) = self.position(id, job)? {
                        selected.push(if order.is_some() { position } else { id });
                    }
                }
            }
            let missing = selected.len() != ids.len();
            selected.sort_unstable();
            selected.dedup();
            if let Some(order) = order {
                for rank in &mut selected {
                    *rank = order[*rank];
                }
            }
            missing
        };
        if stale && !matches!(mode, SelectionMode::Reconcile) {
            return Err(AppError::StaleResult(SELECTION_CHANGED));
        }
        Ok(selected)
    }

    pub(crate) fn select(
        &mut self,
        mut rows: Vec<usize>,
        mode: SelectionMode,
        job: &JobContext,
    ) -> Result<(), AppError> {
        match self {
            Self::Range { total, excluded } => {
                job.check_cancelled()?;
                let stale = || AppError::StaleResult(SELECTION_CHANGED);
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
            Self::Ids { .. } => *self = self.matching_ids(&rows, mode, job)?.into(),
        }
        Ok(())
    }
}

pub(crate) enum SelectionMode {
    Reconcile,
    Include { unfiltered: bool },
    Exclude,
}

#[cfg(test)]
mod tests;
