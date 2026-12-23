use std::{borrow::Cow, path::Path};

use anyhow::{anyhow, Result};
use polars::prelude::{DataFrame, IntoSeries, NewChunkedArray, StringChunked, UInt32Chunked};

use crate::jobs::JobContext;

use super::ProjectBatchReader;

/// Taking StringView rows shares the source buffers. Retain only selected text
/// before accumulating page batches, so sparse pages release unrelated values.
fn compact_page_strings(frame: DataFrame) -> Result<DataFrame> {
    let columns = frame.apply_columns(|column| {
        if let Ok(strings) = column.str() {
            StringChunked::from_chunk_iter(
                column.name().clone(),
                strings.downcast_iter().map(|array| array.clone().gc()),
            )
            .into_series()
            .into()
        } else {
            column.clone()
        }
    });
    Ok(DataFrame::new(frame.height(), columns)?)
}

/// Read only intersecting row groups and projected columns, not the file prefix.
pub fn read_page_dataframe(
    path: &Path,
    columns: &[String],
    offset: usize,
    limit: usize,
) -> Result<DataFrame> {
    read_page_dataframe_with_job(path, columns, offset, limit, &JobContext::none())
}

pub fn read_page_dataframe_with_job(
    path: &Path,
    columns: &[String],
    offset: usize,
    limit: usize,
    job: &JobContext,
) -> Result<DataFrame> {
    job.check_cancelled()?;
    if limit == 0 {
        return Ok(DataFrame::empty());
    }
    #[cfg(feature = "test-support")]
    super::read_stats::record_page_read(columns);
    let mut reader =
        ProjectBatchReader::for_range(path, columns, offset, offset.saturating_add(limit))?;
    let mut output = reader.empty_frame()?;
    while let Some(batch) = reader.next_with_job(job) {
        output.vstack_mut(&batch?.frame)?;
    }
    job.check_cancelled()?;
    Ok(output)
}

/// Gather original IDs in caller order, preserving duplicates, while decoding
/// bounded batches only from groups containing at least one requested ID.
pub fn read_page_rows_dataframe(
    path: &Path,
    columns: &[String],
    rows: &[usize],
) -> Result<DataFrame> {
    read_page_rows_dataframe_with_job(path, columns, rows, &JobContext::none())
}

pub fn read_page_rows_dataframe_with_job(
    path: &Path,
    columns: &[String],
    rows: &[usize],
    job: &JobContext,
) -> Result<DataFrame> {
    job.check_cancelled()?;
    if rows.is_empty() {
        return Ok(DataFrame::empty());
    }
    #[cfg(feature = "test-support")]
    super::read_stats::record_page_read(columns);
    let (mut reader, sorted) = ProjectBatchReader::plan_rows(path, columns, rows)?;
    if sorted.last().is_some_and(|&row| row >= reader.total_rows()) {
        return Err(anyhow!("Requested row is outside the Parquet file"));
    }
    let mut output = reader.empty_frame()?;
    if columns.is_empty() {
        return Ok(output);
    }
    let mut pending = sorted.as_ref();
    while let Some((batch, selected)) = reader.next_selected(&mut pending, job)? {
        if selected.len() == batch.frame.height() {
            output.vstack_mut(&batch.frame)?;
        } else {
            let indices = UInt32Chunked::from_iter_values(
                "take".into(),
                selected.iter().map(|row| (row - batch.offset) as u32),
            );
            output.vstack_mut(&compact_page_strings(batch.frame.take(&indices)?)?)?;
        }
    }
    if matches!(sorted, Cow::Borrowed(_)) {
        job.check_cancelled()?;
        return Ok(output);
    }
    let order = UInt32Chunked::from_iter_values(
        "take".into(),
        rows.iter().map(|row| {
            sorted
                .binary_search(row)
                .expect("requested ID was collected") as u32
        }),
    );
    job.check_cancelled()?;
    Ok(output.take(&order)?)
}
