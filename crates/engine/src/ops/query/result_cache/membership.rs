use std::sync::Arc;

use super::CachedResult;
use crate::{
    condition::eval::TagPredicate,
    error::AppError,
    jobs::JobContext,
    models::AnnotationChange,
    ops::{
        query::{source_order, sparse_limit, target::AnnotationFilter},
        row_set::SelectedRows,
    },
    storage::{self, AnnotationVersion, CommittedAnnotation},
};

#[derive(Debug, Clone)]
pub(super) struct Membership {
    filter: AnnotationFilter,
    tags: Option<Arc<TagPredicate>>,
}

#[derive(Debug)]
pub(super) enum Index {
    Bitmap(SelectedRows),
    Sparse(Vec<usize>),
}

impl Membership {
    pub(super) fn heap_bytes(&self) -> usize {
        self.tags.as_ref().map_or(0, |tags| {
            2 * size_of::<usize>() + size_of::<TagPredicate>() + tags.heap_bytes()
        })
    }
}

impl Index {
    pub(super) fn heap_bytes(&self) -> usize {
        2 * size_of::<usize>()
            + size_of::<Self>()
            + match self {
                Self::Bitmap(rows) => rows.heap_bytes(),
                Self::Sparse(ids) => ids.capacity() * size_of::<usize>(),
            }
    }

    fn contains(&self, row: usize) -> bool {
        match self {
            Self::Bitmap(rows) => rows.contains(row),
            Self::Sparse(ids) => ids.binary_search(&row).is_ok(),
        }
    }
}

impl CachedResult {
    pub(in crate::ops::query) fn track_membership(
        &mut self,
        filter: AnnotationFilter,
        tags: Option<Arc<TagPredicate>>,
        total: usize,
        job: &JobContext,
    ) -> Result<(), AppError> {
        if self.ids.heap_bytes() > super::MAX_RESULT_BYTES {
            return Ok(());
        }
        // Only mixed predicates can need the old match to decide a tag edit.
        if tags.as_ref().is_some_and(|tag| tag.reads_source()) {
            self.index_reordered(total, job)?;
        }
        self.membership = Some(Membership { filter, tags });
        Ok(())
    }

    pub(super) fn index_reordered(
        &mut self,
        total: usize,
        job: &JobContext,
    ) -> Result<(), AppError> {
        if let Some(ids) = self.ids.reordered().filter(|_| self.index.is_none()) {
            self.index = Some(Arc::new(if SelectedRows::prefer_bitmap(total, ids.len()) {
                Index::Bitmap(SelectedRows::from_ids(total, ids, job)?)
            } else {
                Index::Sparse(source_order(ids, job)?)
            }));
        }
        Ok(())
    }

    pub(in crate::ops::query) fn recount_flags(
        &mut self,
        read: &storage::AnnotationRead<'_>,
        total: usize,
        job: &JobContext,
    ) -> anyhow::Result<usize> {
        let flags = read.state.flagged_count;
        let count = if let Some(ids) = self
            .ids
            .explicit()
            .filter(|ids| ids.len() <= sparse_limit(flags))
        {
            storage::count_flags_at(&read.tx, ids, job)?
        } else {
            self.index_reordered(total, job)?;
            if let Some(index) = &self.index {
                storage::count_matching_flags_on(&read.tx, |id| index.contains(id), job)?
            } else if flags <= sparse_limit(self.ids.len()) {
                storage::count_matching_flags_on(&read.tx, |id| self.ids.contains(id), job)?
            } else {
                let rows = SelectedRows::new(total, &self.ids, job)?;
                storage::count_matching_flags_on(&read.tx, |id| rows.contains(id), job)?
            }
        };
        read.snapshot.verify()?;
        Ok(count)
    }

    /// Never scan display-ordered IDs under the shared result-cache lock.
    fn indexed_match(&self, row: usize) -> Option<bool> {
        if self.ids.reordered().is_none() {
            return Some(self.ids.contains(row));
        }
        Some(self.index.as_ref()?.contains(row))
    }

    pub(super) fn membership_changed(
        &self,
        edit: &CommittedAnnotation,
        change: &AnnotationChange,
        row_index: usize,
    ) -> bool {
        let Some(membership) = &self.membership else {
            return true;
        };
        let before = membership.filter.matches(
            &change.previous_flag,
            change.bookmarked ^ change.bookmark_changed,
        );
        let after = membership.filter.matches(&change.flag, change.bookmarked);
        before != after
            || (after
                && change.tags_changed
                && membership.tags.as_ref().is_some_and(|tag| {
                    tag.affected(&edit.previous_tags, edit.tags(), || {
                        self.indexed_match(row_index)
                    })
                }))
    }

    pub(super) fn apply_flag_delta(
        &mut self,
        previous: AnnotationVersion,
        current: AnnotationVersion,
        row: usize,
        delta: i64,
    ) {
        if self.annotation_version != Some(previous) {
            return;
        }
        if delta != 0 {
            // Without an index the next reader refreshes the count outside the lock.
            let Some(matched) = self.indexed_match(row) else {
                return;
            };
            if matched {
                let Some(count) = self.annotated_filtered.checked_add_signed(delta as isize) else {
                    return;
                };
                self.annotated_filtered = count;
            }
        }
        self.annotation_version = Some(current);
    }
}
