use std::sync::Arc;

use crate::{
    error::AppError,
    jobs::JobContext,
    ops::query::{self, SelectionMode},
};

/// Source-order ranges stay implicit, including Select all with a few exceptions.
pub(crate) enum RowSet {
    Range { total: usize, excluded: Vec<usize> },
    Ids(Arc<Vec<usize>>),
}

impl RowSet {
    pub fn len(&self) -> usize {
        match self {
            Self::Range { total, excluded } => total - excluded.len(),
            Self::Ids(ids) => ids.len(),
        }
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        let mut skipped = 0;
        (0..self.len()).map(move |index| match self {
            Self::Range { excluded, .. } => {
                while excluded.get(skipped) == Some(&(index + skipped)) {
                    skipped += 1;
                }
                index + skipped
            }
            Self::Ids(ids) => ids[index],
        })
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

    pub(super) fn select(
        &mut self,
        rows: Vec<usize>,
        mode: SelectionMode,
        job: &JobContext,
    ) -> Result<(), AppError> {
        job.check_cancelled()?;
        match self {
            Self::Range { total, excluded } => {
                debug_assert!(excluded.is_empty());
                if matches!(mode, SelectionMode::Exclude) {
                    *excluded = query::source_rows(rows, *total).map_err(|_| {
                        AppError::StaleResult(crate::error::messages::SELECTION_CHANGED)
                    })?;
                    // Sparse survivors should still skip irrelevant Parquet batches.
                    if excluded.len() > *total / 2 {
                        *self = Self::Ids(Arc::new(self.iter().collect()));
                    }
                } else {
                    *self = Self::Ids(Arc::new(query::source_rows(rows, *total)?));
                }
            }
            Self::Ids(ids) => *ids = Arc::new(query::select_result_rows(&rows, ids, mode, job)?),
        }
        Ok(())
    }
}
