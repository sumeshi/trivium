use std::path::Path;

use anyhow::Result;

use crate::{
    jobs::JobContext, models::FlagEntry, ops::row_set::RowSet, project_io::PROJECT_BATCH_ROWS,
};

use super::{
    advance_revision, annotation_write, commit_project_write, connection, write_entry,
    AnnotationPages, SCAN_RATIO,
};

/// Copy annotations into an empty result in display order. Missing entries
/// still occupy an output row, including in reordered time windows.
pub(crate) fn copy_annotations(
    source: &rusqlite::Transaction<'_>,
    rows: &RowSet,
    destination: &Path,
    job: &JobContext,
) -> Result<()> {
    job.check_cancelled()?;
    if !source.prepare("SELECT 1 FROM annotations")?.exists([])? {
        return Ok(());
    }
    let index_limit = rows.interleaved().map(|ids| ids.len() / SCAN_RATIO);
    let pages = AnnotationPages::new(source, index_limit, job)?;
    let mut db = connection(destination)?;
    let (tx, _) = annotation_write(&mut db)?;
    let mut position = 0usize;
    let mut copied = false;
    let mut flagged = 0;
    let progress = |done| {
        job.report_progress(
            done as u64,
            Some(rows.len() as u64),
            Some("Copying annotations".into()),
        );
    };
    let mut copy = |_, entry: Option<FlagEntry>| -> Result<bool> {
        if position > 0 && position.is_multiple_of(256) {
            progress(position);
        }
        job.check_cancelled()?;
        if let Some(entry) = entry {
            write_entry(&tx, position, Some(&entry))?;
            flagged += i64::from(entry.is_flagged());
            copied = true;
        }
        position += 1;
        Ok(true)
    };
    for start in (0..rows.len()).step_by(PROJECT_BATCH_ROWS) {
        let page = rows.page(start..(start + PROJECT_BATCH_ROWS).min(rows.len()));
        pages.visit(&page, &mut copy)?;
    }
    if copied {
        advance_revision(&tx, flagged)?;
    }
    job.check_cancelled()?;
    commit_project_write(tx)?;
    drop(db);
    progress(position);
    Ok(())
}
