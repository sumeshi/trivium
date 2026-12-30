use std::path::Path;

use anyhow::Result;

use crate::{jobs::JobContext, models::FlagEntry, project_io::PROJECT_BATCH_ROWS};

use super::{
    advance_revision, annotation_write, commit_project_write, connection, read_entry,
    visit_page_flags_on, write_entry, AnnotationFields, SCAN_RATIO,
};

/// Copy annotations into an empty result in display order. Missing entries
/// still occupy an output row, including in reordered time windows.
pub(crate) fn copy_annotations(
    source: &rusqlite::Transaction<'_>,
    rows: &[usize],
    destination: &Path,
    job: &JobContext,
) -> Result<()> {
    job.check_cancelled()?;
    if !source.prepare("SELECT 1 FROM annotations")?.exists([])? {
        return Ok(());
    }
    let sparse = sparse_ids(source, rows)?;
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
    if let Some(ids) = sparse {
        for &id in rows {
            let entry = if ids.binary_search(&id).is_ok() {
                read_entry(source, id)?
            } else {
                None
            };
            copy(id, entry)?;
        }
    } else {
        for page in rows.chunks(PROJECT_BATCH_ROWS) {
            visit_page_flags_on(source, page, AnnotationFields::Full, &mut copy)?;
        }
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

// Interleaved events otherwise require one query per row, even for absent notes.
fn sparse_ids(source: &rusqlite::Transaction<'_>, rows: &[usize]) -> Result<Option<Vec<usize>>> {
    if rows.is_sorted() || rows.is_sorted_by(|a, b| a > b) {
        return Ok(None);
    }
    let limit = (rows.len() / SCAN_RATIO).min(PROJECT_BATCH_ROWS);
    let ids = source
        .prepare("SELECT row_id FROM annotations ORDER BY row_id")?
        .query_map([], |row| row.get::<_, i64>(0))?
        .take(limit + 1)
        .map(|id| Ok(usize::try_from(id?)?))
        .collect::<Result<Vec<_>>>()?;
    Ok((ids.len() <= limit).then_some(ids))
}
