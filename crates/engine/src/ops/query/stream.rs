//! Keep one decoded batch, matching source IDs and any required sort keys.
use std::{collections::HashMap, path::Path};

use polars::prelude::{DataFrame, DataType, Series};

use crate::{
    error::AppError,
    jobs::JobContext,
    models::FlagEntry,
    ops::row_set::RowSet,
    project_io::{ProjectBatchReader, INTERNAL_ROW_ID, PROJECT_BATCH_ROWS},
};

use super::{
    search::PreparedQuery,
    sort::{source_order, BatchSort},
    target::{append_matching_rows, QuerySpec},
};

#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_batches(
    path: &Path,
    total_rows: usize,
    columns: &[String],
    spec: &QuerySpec,
    prepared: &PreparedQuery,
    flags: &HashMap<usize, FlagEntry>,
    cached_order: Option<&RowSet>,
    mut sort: Option<BatchSort<'_>>,
    job: &JobContext,
) -> Result<(Vec<usize>, usize), AppError> {
    #[cfg(feature = "test-support")]
    super::test_support::record_resolution();
    if cached_order.is_some_and(|rows| rows.len() == 0) {
        return Ok((Vec::new(), 0));
    }
    // Partitioning a batch needs source order, even for a sorted refinement.
    let excluded = match cached_order {
        Some(RowSet::Range { excluded, .. }) if !excluded.is_empty() => Some(excluded.as_slice()),
        _ => None,
    };
    let cached_order = cached_order.and_then(RowSet::explicit);
    let source_ids;
    let candidates = match cached_order {
        Some(rows) if rows.len() == total_rows => None,
        Some(rows) if !rows.is_sorted() => {
            source_ids = source_order(rows, job)?;
            Some(source_ids.as_slice())
        }
        rows => rows,
    };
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
                annotated_filtered += append_matching_rows(
                    &frame,
                    offset,
                    spec,
                    prepared,
                    flags,
                    eligible.as_deref(),
                    &mut filtered,
                    job,
                )?;
            }
            job.report_progress(
                (offset + height) as u64,
                Some(total_rows as u64),
                Some("Evaluating query rows".into()),
            );
        }
    } else {
        let mut reader = match candidates {
            Some(rows) => ProjectBatchReader::for_rows(path, columns, rows),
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
            annotated_filtered += append_matching_rows(
                &batch.frame,
                batch.offset,
                spec,
                prepared,
                flags,
                eligible.as_deref(),
                &mut filtered,
                job,
            )?;
            if let Some(sort) = &mut sort {
                sort.append(&batch.frame, batch.offset, &filtered[start..], job)?;
            }
            job.report_progress(
                (batch.offset + batch.frame.height()) as u64,
                Some(total_rows as u64),
                Some("Evaluating query rows".into()),
            );
            // `batch` (and its mask/borrowed cells) is released here, before
            // the reader decodes the next batch. No vstack materialization.
        }
    }
    if let Some(sort) = sort {
        filtered = sort.finish(filtered, spec.sort_direction.as_deref(), job)?;
    } else if let Some(order) =
        cached_order.filter(|order| filtered.len() > 1 && !order.is_sorted())
    {
        // Refinement preserves the certified order, including source-order ties.
        let mut matching = vec![false; total_rows];
        for (position, &id) in filtered.iter().enumerate() {
            if position.is_multiple_of(4096) {
                job.check_cancelled()?;
            }
            matching[id] = true;
        }
        filtered.clear();
        for (position, &id) in order.iter().enumerate() {
            if position.is_multiple_of(4096) {
                job.check_cancelled()?;
            }
            if matching[id] {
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
