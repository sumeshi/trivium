//! Keep one decoded batch, matching source IDs and any required sort keys.
use std::path::Path;

use polars::prelude::{DataFrame, DataType, Series};

use crate::{
    error::AppError,
    jobs::JobContext,
    ops::row_set::{RowSet, SelectedRows},
    project_io::{ProjectBatchReader, INTERNAL_ROW_ID, PROJECT_BATCH_ROWS},
};

use super::{sort::BatchSort, target::RowMatcher};

pub(super) fn resolve_batches(
    path: &Path,
    total_rows: usize,
    columns: &[String],
    matcher: RowMatcher<'_>,
    cached_order: Option<&RowSet>,
    mut sort: Option<(BatchSort<'_>, Option<&str>)>,
    job: &JobContext,
) -> Result<(Vec<usize>, usize), AppError> {
    #[cfg(feature = "test-support")]
    super::test_support::record_resolution();
    if cached_order.is_some_and(|rows| rows.len() == 0) {
        return Ok((Vec::new(), 0));
    }
    let evaluated = |done: usize| {
        job.report_progress(
            done as u64,
            Some(total_rows as u64),
            Some("Evaluating query rows".into()),
        );
        job.check_cancelled()
    };
    // Partitioning a batch needs source order, even for a sorted refinement.
    let mut source = cached_order
        .map(|rows| rows.in_source_order(total_rows, job))
        .transpose()?;
    if source.is_none() {
        let direct = columns.is_empty() && !matcher.prepared.has_predicate();
        let limit = if direct {
            total_rows / 2
        } else {
            super::sparse_limit(total_rows)
        };
        if let Some((ids, flagged)) = matcher.sparse_annotations(total_rows, limit, job)? {
            if direct || ids.is_empty() {
                evaluated(total_rows)?;
                return Ok((ids, flagged));
            }
            source = Some(RowSet::from(ids));
        }
    }
    let excluded = match &source {
        Some(RowSet::Range { excluded, .. }) if !excluded.is_empty() => Some(excluded.as_slice()),
        _ => None,
    };
    let candidates = source.as_ref().and_then(RowSet::explicit);
    let cached_order = cached_order.and_then(RowSet::reordered);
    let mut filtered = Vec::new();
    let mut annotated_filtered = 0;
    if columns.is_empty() {
        // Tag/flag/bookmark-only membership needs no Parquet data. Bound the
        // synthetic row-count anchor for empty projections too.
        for offset in (0..total_rows).step_by(PROJECT_BATCH_ROWS) {
            job.check_cancelled()?;
            let height = PROJECT_BATCH_ROWS.min(total_rows - offset);
            let selected = batch_candidates(candidates, offset, height);
            if !selected.is_some_and(<[usize]>::is_empty) {
                let eligible = candidate_mask(selected, excluded, offset, height);
                let frame = DataFrame::new_infer_height(vec![Series::full_null(
                    INTERNAL_ROW_ID.into(),
                    height,
                    &DataType::Null,
                )
                .into()])
                .map_err(|error| AppError::from(anyhow::Error::from(error)))?;
                annotated_filtered += matcher.append_matching_rows(
                    &frame,
                    offset,
                    eligible.as_deref(),
                    &mut filtered,
                    job,
                )?;
            }
            evaluated(offset + height)?;
        }
    } else {
        let mut reader = match candidates {
            Some(rows) => ProjectBatchReader::for_sorted_rows(path, columns, rows),
            None => ProjectBatchReader::excluding(path, columns, excluded.unwrap_or_default()),
        }
        .map_err(AppError::from)?;
        let mut pending = candidates;
        loop {
            let (batch, selected) = if let Some(rows) = pending.as_mut() {
                let Some((batch, ids)) = reader.next_selected(rows, job)? else {
                    break;
                };
                (batch, Some(ids))
            } else {
                let Some(batch) = reader.next_with_job(job) else {
                    break;
                };
                (batch?, None)
            };
            let eligible = candidate_mask(selected, excluded, batch.offset, batch.frame.height());
            let start = filtered.len();
            annotated_filtered += matcher.append_matching_rows(
                &batch.frame,
                batch.offset,
                eligible.as_deref(),
                &mut filtered,
                job,
            )?;
            if let Some((sort, _)) = &mut sort {
                sort.append(&batch.frame, batch.offset, &filtered[start..], job)?;
            }
            evaluated(batch.offset + batch.frame.height())?;
            // `batch` (and its mask/borrowed cells) is released here, before
            // the reader decodes the next batch. No vstack materialization.
        }
    }
    if let Some((sort, direction)) = sort {
        filtered = sort.finish(filtered, direction, job)?;
    } else if let Some(order) = cached_order.filter(|_| filtered.len() > 1) {
        // Refinement preserves the certified order, including source-order ties.
        let matching = SelectedRows::from_ids(total_rows, &filtered, job)?;
        filtered.clear();
        for (position, &id) in order.iter().enumerate() {
            if position.is_multiple_of(4096) {
                job.check_cancelled()?;
            }
            if matching.contains(id) {
                filtered.push(id);
            }
        }
    }
    job.check_cancelled()?;
    Ok((filtered, annotated_filtered))
}

/// Source-order cached IDs are sorted. Select a batch without scanning the
/// cached population again, and skip batches with no eligible source rows.
fn batch_candidates(
    candidates: Option<&[usize]>,
    offset: usize,
    height: usize,
) -> Option<&[usize]> {
    candidates.map(|rows| {
        let start = rows.partition_point(|row| *row < offset);
        let end = start + rows[start..].partition_point(|row| *row < offset + height);
        &rows[start..end]
    })
}

fn candidate_mask(
    selected: Option<&[usize]>,
    excluded: Option<&[usize]>,
    offset: usize,
    height: usize,
) -> Option<Vec<bool>> {
    let (rows, include) = match selected {
        Some(rows) => (rows, true),
        None => (
            batch_candidates(excluded, offset, height).filter(|ids| !ids.is_empty())?,
            false,
        ),
    };
    let mut eligible = vec![!include; height];
    for &row in rows {
        eligible[row - offset] = include;
    }
    Some(eligible)
}
