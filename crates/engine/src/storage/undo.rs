use std::path::Path;

use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension};

use crate::{
    annotation::{apply_annotation_patch, AnnotationPatch},
    error::{messages, AppError, BulkUndoRejection},
    jobs::JobContext,
    models::BulkApplied,
    source_identity::DataRevision,
};

use super::{
    annotations::{
        connection, flagged_count_delta, read_entry, read_stored_entry, write_stored_entry,
        StoredEntry,
    },
    sqlite::{advance_revision, annotation_write, commit_annotation_write, AnnotationVersion},
};

/// Maximum retained serialized undo payload per project (one operation).
pub const MAX_BULK_UNDO_BYTES: usize = 2 * 1024 * 1024 * 1024;

fn checkpoint(job: &JobContext, index: usize) -> Result<()> {
    if index.is_multiple_of(256) {
        job.check_cancelled().map_err(anyhow::Error::new)?;
    }
    Ok(())
}

/// Previous/applied entries live on disk. Neither undo nor its validation
/// retains a vector proportional to the number of changed annotations.
pub(crate) fn apply_bulk_patch(
    path: &Path,
    rows: impl IntoIterator<Item = usize, IntoIter: ExactSizeIterator>,
    patch: &AnnotationPatch,
    expected_version: AnnotationVersion,
    job: &JobContext,
    source: &DataRevision,
) -> Result<BulkApplied> {
    let limit = super::settings::load_setting(
        path.parent()
            .ok_or_else(|| anyhow::anyhow!("Project directory missing"))?,
        "bulk_undo_limit_bytes",
    )?
    .map(|value| {
        value
            .as_u64()
            .and_then(|value| usize::try_from(value).ok())
            .filter(|limit| *limit > 0)
            .ok_or_else(|| anyhow::anyhow!("Invalid bulk undo byte budget"))
    })
    .transpose()?
    .unwrap_or(MAX_BULK_UNDO_BYTES);
    apply_bulk_patch_with_limit(path, rows, patch, expected_version, job, limit, source)
}

pub(super) fn apply_bulk_patch_with_limit(
    path: &Path,
    rows: impl IntoIterator<Item = usize, IntoIter: ExactSizeIterator>,
    patch: &AnnotationPatch,
    expected_version: AnnotationVersion,
    job: &JobContext,
    max_bytes: usize,
    source: &DataRevision,
) -> Result<BulkApplied> {
    job.check_cancelled().map_err(anyhow::Error::new)?;
    let rows = rows.into_iter();
    let total = rows.len();
    if total == 0 {
        return Ok(BulkApplied {
            updated: 0,
            revision: expected_version.revision,
            generation: expected_version.generation,
        });
    }
    let mut db = connection(path)?;
    let (tx, state) = annotation_write(&mut db)?;
    if state.version != expected_version {
        return Err(AppError::StalePreview(messages::PREVIEW_ANNOTATIONS_CHANGED).into());
    }
    let mut add_undo =
        tx.prepare("INSERT INTO bulk_undo(row_id,previous_entry,applied_entry) VALUES(?1,?2,?3)")?;
    let mut changed = 0usize;
    let mut undo_bytes = 0usize;
    let mut delta = 0i64;
    for (position, index) in rows.enumerate() {
        if position > 0 && position.is_multiple_of(256) {
            job.report_progress(
                position as u64,
                Some(total as u64),
                Some("Saving annotations".into()),
            );
        }
        checkpoint(job, position)?;
        let stored = read_stored_entry(&tx, index)?;
        let previous = stored.as_ref().map(|entry| &entry.value);
        let next = apply_annotation_patch(previous, patch);
        if previous == next.as_ref() {
            continue;
        }
        // Keep the previous operation until a real change replaces it.
        // Budget/cancellation failures still roll this transaction back.
        if changed == 0 {
            tx.execute("DELETE FROM bulk_undo", [])?;
            tx.execute("DELETE FROM bulk_undo_state", [])?;
        }
        delta += flagged_count_delta(previous, next.as_ref());
        let applied = next.map(StoredEntry::encode).transpose()?;
        let previous_json = stored.as_ref().map(|entry| &entry.json);
        let applied_json = applied.as_ref().map(|entry| &entry.json);
        undo_bytes = undo_bytes
            .saturating_add(previous_json.map_or(0, String::len))
            .saturating_add(applied_json.map_or(0, String::len));
        if undo_bytes > max_bytes {
            return Err(AppError::InvalidInput(format!(
                "Bulk annotation exceeds the configured undo budget ({max_bytes} bytes); select fewer rows or increase bulk_undo_limit_bytes."
            )).into());
        }
        add_undo.execute(params![i64::try_from(index)?, previous_json, applied_json])?;
        write_stored_entry(&tx, index, applied.as_ref())?;
        changed += 1;
    }
    drop(add_undo);
    let version = if changed > 0 {
        let version = advance_revision(&tx, delta)?.version;
        tx.execute(
            "INSERT INTO bulk_undo_state(singleton,revision) VALUES(1,?1)",
            [i64::try_from(version.revision)?],
        )?;
        version
    } else {
        expected_version
    };
    job.check_cancelled().map_err(anyhow::Error::new)?;
    commit_annotation_write(tx, source)?;
    Ok(BulkApplied {
        updated: changed,
        revision: version.revision,
        generation: version.generation,
    })
}

pub(crate) fn undo_bulk_patch(
    db: &mut Connection,
    source: &DataRevision,
    expected: Option<AnnotationVersion>,
    job: &JobContext,
) -> Result<BulkApplied> {
    job.check_cancelled().map_err(anyhow::Error::new)?;
    let (tx, state) = annotation_write(db)?;
    if expected.is_some_and(|version| version != state.version) {
        return Err(AppError::BulkUndoRejected(BulkUndoRejection::ReviewChanged).into());
    }
    let exists = tx
        .query_row(
            "SELECT revision FROM bulk_undo_state WHERE singleton=1",
            [],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    if exists.is_none() {
        return Err(AppError::BulkUndoRejected(BulkUndoRejection::NoOperation).into());
    }
    let mut statement =
        tx.prepare("SELECT row_id,previous_entry,applied_entry FROM bulk_undo ORDER BY row_id")?;
    let mut entries = statement.query([])?;
    let mut delta = 0;
    let mut count = 0;
    while let Some(row) = entries.next()? {
        checkpoint(job, count)?;
        let index = usize::try_from(row.get::<_, i64>(0)?)?;
        let previous = row
            .get::<_, Option<String>>(1)?
            .map(StoredEntry::decode)
            .transpose()?;
        let applied = row
            .get_ref(2)?
            .as_str_or_null()?
            .map(serde_json::from_str)
            .transpose()?;
        if read_entry(&tx, index)? != applied {
            return Err(AppError::BulkUndoRejected(BulkUndoRejection::AnnotationChanged).into());
        }
        delta += flagged_count_delta(
            applied.as_ref(),
            previous.as_ref().map(|entry| &entry.value),
        );
        write_stored_entry(&tx, index, previous.as_ref())?;
        count += 1;
    }
    drop(entries);
    drop(statement);
    let version = advance_revision(&tx, delta)?.version;
    tx.execute("DELETE FROM bulk_undo", [])?;
    tx.execute("DELETE FROM bulk_undo_state", [])?;
    job.check_cancelled().map_err(anyhow::Error::new)?;
    commit_annotation_write(tx, source)?;
    Ok(BulkApplied {
        updated: count,
        revision: version.revision,
        generation: version.generation,
    })
}
