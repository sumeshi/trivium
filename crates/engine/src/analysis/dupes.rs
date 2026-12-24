use std::{collections::HashMap, mem::size_of};

use super::key_table::{reserve_entry, table_bytes, ALLOCATION_OVERHEAD};
use super::AGGREGATION_LIMITS;
use crate::{error::AppError, jobs::JobContext, value_utils::CellColumns};

fn limit_error() -> AppError {
    AppError::InvalidInput(format!("Exact duplicate index exceeds {} MiB. Choose fewer or shorter key columns or use a smaller source.", AGGREGATION_LIMITS.bytes >> 20))
}

/// Keep one source ID per distinct key. The bitmap marks every occurrence, including the first.
pub(crate) struct DuplicateIndex {
    first: HashMap<Box<[u8]>, usize>,
    repeated: Vec<u64>,
    rows: usize,
    remaining: usize,
    longest: usize,
}

impl DuplicateIndex {
    pub(crate) fn new(rows: usize) -> Result<Self, AppError> {
        Self::with_budget(rows, AGGREGATION_LIMITS.bytes)
    }

    fn with_budget(rows: usize, bytes: usize) -> Result<Self, AppError> {
        let words = rows.div_ceil(64);
        let remaining = bytes
            .checked_sub(words * size_of::<u64>() + size_of::<Self>() + 3 * ALLOCATION_OVERHEAD)
            .ok_or_else(limit_error)?;
        Ok(Self {
            first: HashMap::new(),
            repeated: vec![0; words],
            rows,
            remaining,
            longest: 0,
        })
    }

    pub(crate) fn push_batch(
        &mut self,
        columns: &CellColumns,
        height: usize,
        offset: usize,
        job: &JobContext,
    ) -> Result<(), AppError> {
        let mut key = Vec::new();
        for idx in 0..height {
            if idx.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            let available = self.remaining.saturating_sub(table_bytes(&self.first));
            columns.row_key(idx, &mut key, available / 2, limit_error, None)?;
            let row = offset + idx;
            if let Some(&first) = self.first.get(key.as_slice()) {
                for id in [first, row] {
                    self.repeated[id / 64] |= 1 << (id % 64);
                }
                continue;
            }

            // Leave room to rebuild even the longest key and format a typed cell.
            self.longest = self.longest.max(key.len());
            self.remaining = self
                .remaining
                .checked_sub(key.len() + ALLOCATION_OVERHEAD)
                .ok_or_else(limit_error)?;
            let table_budget = self.remaining.saturating_sub(2 * self.longest);
            reserve_entry(&mut self.first, table_budget).map_err(|_| limit_error())?;
            self.first.insert(key.as_slice().into(), row);
        }
        Ok(())
    }

    pub(crate) fn finish(
        self,
        duplicates: bool,
        job: &JobContext,
    ) -> Result<(usize, impl Iterator<Item = usize> + '_), AppError> {
        let Self {
            repeated: repeated_bits,
            rows,
            ..
        } = self;
        let mut repeated = 0usize;
        for (position, word) in repeated_bits.iter().enumerate() {
            if position.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            repeated += word.count_ones() as usize;
        }
        job.check_cancelled()?;
        let total = if duplicates {
            repeated
        } else {
            rows - repeated
        };
        let selected = (0..rows)
            .take_while(move |id| !id.is_multiple_of(1024) || !job.is_cancelled())
            .filter(move |&id| (repeated_bits[id / 64] & (1 << (id % 64)) != 0) == duplicates);
        Ok((total, selected))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use polars::prelude::{DataFrame, NamedFrom, Series};

    impl DuplicateIndex {
        fn push(
            &mut self,
            columns: &[&Series],
            offset: usize,
            job: &JobContext,
        ) -> Result<(), AppError> {
            let names = columns
                .iter()
                .map(|c| c.name().to_string())
                .collect::<Vec<_>>();
            let meta = crate::import::columns::identify(&names, false);
            let frame = DataFrame::new(
                columns[0].len(),
                columns
                    .iter()
                    .zip(&meta)
                    .map(|(series, column)| {
                        (*series).clone().with_name(column.id.clone().into()).into()
                    })
                    .collect(),
            )
            .unwrap();
            self.push_batch(
                &CellColumns::new(&frame, &meta),
                frame.height(),
                offset,
                job,
            )
        }
    }

    #[test]
    fn oversized_single_key_is_rejected_before_copying_its_payload() {
        let meta = crate::import::columns::identify(&["key".into()], false);
        let series = Series::new(meta[0].id.clone().into(), ["x".repeat(10_000)]);
        let frame = DataFrame::new(1, vec![series.into()]).unwrap();
        let columns = CellColumns::new(&frame, &meta);
        let mut key = Vec::new();
        assert!(columns
            .row_key(0, &mut key, 1024, limit_error, None)
            .is_err());
        assert_eq!(key.capacity(), 0);
    }

    #[test]
    fn compound_keys_preserve_nulls_separators_and_source_order_across_words() {
        let mut left = (0..130).map(|i| Some(i.to_string())).collect::<Vec<_>>();
        let mut right = vec![""; left.len()];
        left[0] = None;
        left[1] = Some(String::new());
        left[2] = Some("a\u{1e}b".into());
        right[2] = "c";
        left[3] = Some("a".into());
        right[3] = "b\u{1e}c";
        for (first, later) in [(0, 64), (2, 127), (64, 129)] {
            left[later] = left[first].clone();
            right[later] = right[first];
        }
        let left = Series::new("left".into(), left);
        let right = Series::new("right".into(), right);
        for duplicates in [false, true] {
            let mut index = DuplicateIndex::new(left.len()).unwrap();
            for offset in (0..left.len()).step_by(31) {
                index
                    .push(
                        &[
                            &left.slice(offset as i64, 31),
                            &right.slice(offset as i64, 31),
                        ],
                        offset,
                        &JobContext::none(),
                    )
                    .unwrap();
            }
            let job = JobContext::none();
            let (total, rows) = index.finish(duplicates, &job).unwrap();
            let expected = (0..130)
                .filter(|id| [0, 2, 64, 127, 129].contains(id) == duplicates)
                .collect::<Vec<_>>();
            assert_eq!(total, expected.len());
            assert_eq!(rows.collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn index_budget_charges_distinct_keys_and_reuses_long_keys() {
        let job = JobContext::none();
        let key = "a".repeat(1024);
        let repeated = Series::new("key".into(), vec![key.as_str(); 200]);
        let mut index = DuplicateIndex::with_budget(200, 4096).unwrap();
        index.push(&[&repeated], 0, &job).unwrap();
        let (total, rows) = index.finish(true, &job).unwrap();
        assert_eq!(total, 200);
        assert_eq!(rows.skip(198).collect::<Vec<_>>(), [198, 199]);

        let distinct = Series::new("key".into(), [key.as_str(), &"b".repeat(1024)]);
        let mut index = DuplicateIndex::with_budget(2, 4096).unwrap();
        let error = index.push(&[&distinct], 0, &job).unwrap_err();
        assert!(error.to_string().contains("duplicate index"));
        assert!(DuplicateIndex::new(usize::MAX).is_err());
    }

    #[test]
    fn finish_observes_cancellation() {
        let guard = crate::jobs::queue_job(crate::jobs::JobKind::Analysis, None).unwrap();
        crate::jobs::request_cancel(guard.id());
        let job = JobContext::with_job(guard, None);
        let index = DuplicateIndex::with_budget(64, 4096).unwrap();
        let error = index.finish(true, &job).err().expect("cancelled finish");
        assert_eq!(error.to_string(), "Cancelled.");
    }

    #[test]
    fn crossing_a_growth_boundary_has_the_same_budget_in_either_key_order() {
        let job = JobContext::none();
        let ids = Series::new(
            "id".into(),
            (0..226).map(|i| format!("{i:06}")).collect::<Vec<_>>(),
        );
        let repeat = ids.slice(0, 1);
        let scan = |long: &Series, first: bool| {
            let (a, b) = if first { (long, &ids) } else { (&ids, long) };
            let mut index = DuplicateIndex::with_budget(ids.len() + 2, 32 * 1024)?;
            index.push(&[a], 0, &job)?;
            index.push(&[b], a.len(), &job)?;
            index.push(&[&repeat], ids.len() + 1, &job)?;
            let (total, rows) = index.finish(true, &job).unwrap();
            assert_eq!(total, 2);
            assert_eq!(
                rows.collect::<Vec<_>>(),
                [usize::from(first), ids.len() + 1]
            );
            Ok::<_, AppError>(())
        };
        for size in [0, 1024, 2048, 4096, 8192] {
            let long = Series::new("id".into(), ["x".repeat(size)]);
            let first = scan(&long, true);
            let last = scan(&long, false);
            assert_eq!(first.is_ok(), last.is_ok(), "key length {size}");
            if size <= 1024 {
                first.unwrap();
            } else if size == 8192 {
                assert!(first.unwrap_err().to_string().contains("duplicate index"));
            }
        }
    }
}
