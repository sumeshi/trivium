use std::sync::Arc;

use super::CachedResult;
use crate::{
    condition::eval::TagPredicate,
    error::AppError,
    jobs::JobContext,
    models::AnnotationChange,
    ops::{
        query::{source_order, target::AnnotationFilter},
        row_set::SelectedRows,
    },
    storage::{AnnotationVersion, CommittedAnnotation},
};

#[derive(Debug, Clone)]
pub(super) struct Membership {
    filter: AnnotationFilter,
    tags: Option<Arc<TagPredicate>>,
    index: Option<Arc<Index>>,
}

#[derive(Debug)]
enum Index {
    Bitmap(SelectedRows),
    Sparse(Vec<usize>),
}

impl Membership {
    pub(super) fn heap_bytes(&self) -> usize {
        let tags = self.tags.as_ref().map_or(0, |tags| {
            2 * size_of::<usize>() + size_of::<TagPredicate>() + tags.heap_bytes()
        });
        tags + self.index.as_deref().map_or(0, |index| {
            2 * size_of::<usize>()
                + size_of::<Index>()
                + match index {
                    Index::Bitmap(rows) => rows.heap_bytes(),
                    Index::Sparse(ids) => ids.capacity() * size_of::<usize>(),
                }
        })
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
        let index = match self.ids.reordered() {
            Some(ids) if tags.as_ref().is_some_and(|tag| tag.reads_source()) => {
                Some(Arc::new(if SelectedRows::prefer_bitmap(total, ids.len()) {
                    Index::Bitmap(SelectedRows::from_ids(total, ids, job)?)
                } else {
                    Index::Sparse(source_order(ids, job)?)
                }))
            }
            _ => None,
        };
        self.membership = Some(Membership {
            filter,
            tags,
            index,
        });
        Ok(())
    }

    /// Never scan display-ordered IDs under the shared result-cache lock.
    fn indexed_match(&self, row: usize) -> Option<bool> {
        if self.ids.reordered().is_none() {
            return Some(self.ids.contains(row));
        }
        Some(match self.membership.as_ref()?.index.as_deref()? {
            Index::Bitmap(rows) => rows.contains(row),
            Index::Sparse(ids) => ids.binary_search(&row).is_ok(),
        })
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
