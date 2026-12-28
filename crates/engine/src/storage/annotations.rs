use std::{collections::HashMap, path::Path};

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension};

use crate::{
    annotation::{apply_annotation_patch, AnnotationPatch},
    error::AppError,
    jobs::JobContext,
    models::{AnnotationChange, FlagEntry, UpdateFlagResponse},
    source_identity::DataRevision,
};

use super::sqlite::{
    advance_revision, annotation_state, annotation_write, commit_annotation_write,
    commit_project_write, connect_existing, read_existing, AnnotationVersion, PROJECT_DATABASE,
};

pub(crate) fn connection(path: &Path) -> Result<super::sqlite::ProjectDatabase> {
    connect_existing(project_dir(path)?)
}

fn project_dir(path: &Path) -> Result<&Path> {
    if path.file_name().is_none_or(|name| name != PROJECT_DATABASE) {
        bail!("Unsupported annotation storage path {path:?}: project.sqlite is required.");
    }
    path.parent()
        .context("Annotation path has no project directory")
}

pub(super) fn flagged_count_delta(before: Option<&FlagEntry>, after: Option<&FlagEntry>) -> i64 {
    i64::from(after.is_some_and(FlagEntry::is_flagged))
        - i64::from(before.is_some_and(FlagEntry::is_flagged))
}

pub(super) struct StoredEntry {
    pub(super) value: FlagEntry,
    pub(super) json: String,
}

impl StoredEntry {
    pub(super) fn decode(json: String) -> Result<Self> {
        let value = serde_json::from_str(&json).context("invalid SQLite annotation entry")?;
        Ok(Self { value, json })
    }

    pub(super) fn encode(value: FlagEntry) -> Result<Self> {
        let json = serde_json::to_string(&value)?;
        Ok(Self { value, json })
    }
}

pub(super) fn read_stored_entry(db: &Connection, index: usize) -> Result<Option<StoredEntry>> {
    db.prepare_cached("SELECT entry FROM annotations WHERE row_id=?1")?
        .query_row([i64::try_from(index)?], |row| row.get(0))
        .optional()?
        .map(StoredEntry::decode)
        .transpose()
}

pub(super) fn read_entry(db: &Connection, index: usize) -> Result<Option<FlagEntry>> {
    Ok(read_stored_entry(db, index)?.map(|e| e.value))
}

pub(super) fn write_entry(db: &Connection, index: usize, entry: Option<&FlagEntry>) -> Result<()> {
    let json = entry.map(serde_json::to_string).transpose()?;
    write_json(db, index, entry.zip(json.as_deref()))
}

pub(super) fn write_stored_entry(
    db: &Connection,
    index: usize,
    entry: Option<&StoredEntry>,
) -> Result<()> {
    write_json(db, index, entry.map(|e| (&e.value, e.json.as_str())))
}

fn write_json(db: &Connection, index: usize, entry: Option<(&FlagEntry, &str)>) -> Result<()> {
    if let Some((entry, json)) = entry {
        db.prepare_cached(
            "INSERT INTO annotations(row_id,entry,flagged) VALUES(?1,?2,?3)
             ON CONFLICT(row_id) DO UPDATE SET entry=excluded.entry,flagged=excluded.flagged",
        )?
        .execute(params![i64::try_from(index)?, json, entry.is_flagged()])?;
    } else {
        db.prepare_cached("DELETE FROM annotations WHERE row_id=?1")?
            .execute([i64::try_from(index)?])?;
    }
    Ok(())
}

pub fn load_flag_snapshot(path: &Path) -> Result<(HashMap<usize, FlagEntry>, AnnotationVersion)> {
    read_existing(project_dir(path)?, |db| {
        let tx = db.transaction()?;
        let version = annotation_state(&tx)?.version;
        let snapshot = (
            load_matching_flags_on(&tx, AnnotationFields::Full, |_| Ok(true))?,
            version,
        );
        tx.commit()?;
        Ok(snapshot)
    })
}

/// Filter membership and histogram counts never need notes. Keep only rows
/// carrying a requested field, even when most rows have unrelated annotations.
#[derive(Clone, Copy)]
pub(crate) enum AnnotationFields {
    Full,
    Filter { tags: bool, bookmarks: bool },
}

impl AnnotationFields {
    pub(crate) fn flags_only(self) -> bool {
        matches!(
            self,
            Self::Filter {
                tags: false,
                bookmarks: false
            }
        )
    }

    fn read(self, text: &str) -> Result<Option<FlagEntry>> {
        let Self::Filter { tags, bookmarks } = self else {
            return Ok(Some(serde_json::from_str(text)?));
        };
        #[derive(serde::Deserialize)]
        struct FilterEntry<'a> {
            flag: String,
            bookmarked: bool,
            #[serde(borrow)]
            tags: &'a serde_json::value::RawValue,
        }
        let entry: FilterEntry = serde_json::from_str(text)?;
        let projected = FlagEntry {
            flag: entry.flag,
            memo: None,
            tags: if tags {
                serde_json::from_str(entry.tags.get())?
            } else {
                Vec::new()
            },
            bookmarked: bookmarks && entry.bookmarked,
        };
        Ok(projected.is_annotated().then_some(projected))
    }
}

/// Prefer indexed lookups when a scan would examine this many entries per hit.
pub(crate) const SCAN_RATIO: usize = 4;

pub(crate) fn annotation_count_up_to(
    tx: &rusqlite::Transaction<'_>,
    range: std::ops::RangeInclusive<usize>,
    limit: usize,
) -> Result<usize> {
    let mut statement = tx.prepare_cached(
        "SELECT count(*) FROM (SELECT 1 FROM annotations WHERE row_id BETWEEN ?1 AND ?2 LIMIT ?3)",
    )?;
    let count: i64 = statement.query_row(
        [
            i64::try_from(*range.start())?,
            i64::try_from(*range.end())?,
            i64::try_from(limit)?,
        ],
        |row| row.get(0),
    )?;
    Ok(usize::try_from(count)?)
}

pub(crate) fn load_matching_flags_on(
    tx: &rusqlite::Transaction<'_>,
    fields: AnnotationFields,
    mut include: impl FnMut(usize) -> Result<bool>,
) -> Result<HashMap<usize, FlagEntry>> {
    let sql = if fields.flags_only() {
        "SELECT row_id,entry FROM annotations WHERE flagged=1 ORDER BY row_id"
    } else {
        "SELECT row_id,entry FROM annotations ORDER BY row_id"
    };
    let mut statement = tx.prepare(sql)?;
    let mut rows = statement.query([])?;
    let mut flags = HashMap::new();
    while let Some(row) = rows.next()? {
        let id = usize::try_from(row.get::<_, i64>(0)?)?;
        if !include(id)? {
            continue;
        }
        if let Some(entry) = fields.read(row.get_ref(1)?.as_str()?)? {
            flags.insert(id, entry);
        }
    }
    Ok(flags)
}

pub(crate) fn count_flags_at(
    tx: &rusqlite::Transaction<'_>,
    ids: &[usize],
    job: &JobContext,
) -> Result<usize> {
    let mut statement =
        tx.prepare_cached("SELECT 1 FROM annotations WHERE row_id=?1 AND flagged=1")?;
    let mut count = 0;
    for chunk in ids.chunks(1024) {
        job.check_cancelled()?;
        for &id in chunk {
            count += usize::from(statement.exists([i64::try_from(id)?])?);
        }
    }
    Ok(count)
}

pub(crate) fn count_matching_flags_on(
    tx: &rusqlite::Transaction<'_>,
    matches: impl Fn(usize) -> bool,
    job: &JobContext,
) -> Result<usize> {
    let mut statement = tx.prepare("SELECT row_id FROM annotations WHERE flagged=1")?;
    let ids = statement.query_map([], |row| row.get::<_, i64>(0))?;
    let mut count = 0;
    for (position, id) in ids.enumerate() {
        if position.is_multiple_of(4096) {
            job.check_cancelled()?;
        }
        count += usize::from(matches(usize::try_from(id?)?));
    }
    Ok(count)
}

pub fn load_flags(path: &Path) -> Result<HashMap<usize, FlagEntry>> {
    Ok(load_flag_snapshot(path)?.0)
}

pub fn load_page_flag_snapshot(
    path: &Path,
    rows: &[usize],
) -> Result<(HashMap<usize, FlagEntry>, usize, u64)> {
    read_existing(project_dir(path)?, |db| {
        let tx = db.transaction()?;
        let state = annotation_state(&tx)?;
        let flags = load_page_flags_on(&tx, rows, AnnotationFields::Full, |_| Ok(()))?;
        Ok((flags, state.flagged_count, state.version.revision))
    })
}

pub(crate) fn load_page_flags_on(
    tx: &rusqlite::Transaction<'_>,
    rows: &[usize],
    fields: AnnotationFields,
    mut check_row: impl FnMut(usize) -> Result<()>,
) -> Result<HashMap<usize, FlagEntry>> {
    let mut flags = HashMap::new();
    visit_page_flags_on(tx, rows, fields, |index, entry| {
        check_row(index)?;
        if let Some(entry) = entry {
            flags.insert(index, entry);
        }
        Ok(true)
    })?;
    Ok(flags)
}

pub(crate) fn visit_page_flags_on(
    tx: &rusqlite::Transaction<'_>,
    rows: &[usize],
    fields: AnnotationFields,
    mut visit: impl FnMut(usize, Option<FlagEntry>) -> Result<bool>,
) -> Result<()> {
    let Some((&first, &last)) = rows.first().zip(rows.last()) else {
        return Ok(());
    };
    // Merge in caller order. Only strictly monotone pages can use a single range.
    let descending = first > last;
    let before = |a: &usize, b: &usize| if descending { a > b } else { a < b };
    let (low, high) = (first.min(last), first.max(last));
    let limit = rows.len().saturating_mul(SCAN_RATIO);
    let scan = rows.is_sorted_by(before)
        && (high - low < limit || annotation_count_up_to(tx, low..=high, limit)? < limit);
    let filter = if fields.flags_only() {
        " AND flagged=1"
    } else {
        ""
    };
    let order = if descending { "DESC" } else { "ASC" };
    let mut statement = tx.prepare_cached(&format!(
        "SELECT row_id,entry FROM annotations WHERE row_id BETWEEN ?1 AND ?2{filter} ORDER BY row_id {order}"
    ))?;
    for span in rows.chunks(if scan { rows.len() } else { 1 }) {
        let mut pending = span.iter().copied().peekable();
        let (start, end) = if scan {
            (low, high)
        } else {
            (span[0], span[0])
        };
        let mut found = statement.query([i64::try_from(start)?, i64::try_from(end)?])?;
        while let Some(row) = found.next()? {
            let id = usize::try_from(row.get::<_, i64>(0)?)?;
            while let Some(missing) = pending.next_if(|index| before(index, &id)) {
                if !visit(missing, None)? {
                    return Ok(());
                }
            }
            if pending.next_if_eq(&id).is_some()
                && !visit(id, fields.read(row.get_ref(1)?.as_str()?)?)?
            {
                return Ok(());
            }
        }
        for missing in pending {
            if !visit(missing, None)? {
                return Ok(());
            }
        }
    }
    Ok(())
}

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
    for page in rows.chunks(crate::project_io::PROJECT_BATCH_ROWS) {
        visit_page_flags_on(source, page, AnnotationFields::Full, |_, entry| {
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
        })?;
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

/// The staging directory is private until registration and publication.
pub(crate) fn stage_annotations(
    directory: &Path,
    entries: &[(usize, FlagEntry)],
    job: &JobContext,
) -> Result<usize, AppError> {
    if entries.is_empty() {
        return Ok(0);
    }
    let mut db = super::sqlite::open_for_registration(directory)?;
    let (tx, state) = annotation_write(&mut db)?;
    if state.version.revision == 0 {
        advance_revision(&tx, 0)?;
    }
    let mut count = 0;
    for (index, entry) in entries {
        job.check_cancelled()?;
        write_entry(&tx, *index, Some(entry))?;
        count += usize::from(entry.is_flagged());
    }
    commit_project_write(tx)?;
    Ok(count)
}

#[cfg(any(test, feature = "test-support"))]
pub fn save_flags(path: &Path, flags: &HashMap<usize, FlagEntry>) -> Result<()> {
    let mut db = connection(path)?;
    let (tx, _) = annotation_write(&mut db)?;
    tx.execute("DELETE FROM annotations", [])?;
    let mut count = 0;
    for (index, entry) in flags {
        write_entry(&tx, *index, Some(entry))?;
        count += usize::from(entry.is_flagged());
    }
    tx.execute(
        "UPDATE project_state SET flagged_count=?1 WHERE singleton=1",
        [i64::try_from(count)?],
    )?;
    tx.execute("DELETE FROM bulk_undo", [])?;
    tx.execute("DELETE FROM bulk_undo_state", [])?;
    advance_revision(&tx, 0)?;
    commit_project_write(tx)
}

#[cfg(any(test, feature = "test-support"))]
pub fn upsert_flag(path: &Path, index: usize, entry: &FlagEntry) -> Result<()> {
    let mut db = connection(path)?;
    let (tx, _) = annotation_write(&mut db)?;
    let old = read_entry(&tx, index)?;
    write_entry(&tx, index, Some(entry))?;
    advance_revision(&tx, flagged_count_delta(old.as_ref(), Some(entry)))?;
    commit_project_write(tx)
}

pub(crate) struct CommittedAnnotation {
    pub previous: AnnotationVersion,
    pub current: AnnotationVersion,
    pub previous_tags: Vec<String>,
    pub flag_count_delta: i64,
    pub response: UpdateFlagResponse,
}

impl CommittedAnnotation {
    pub fn tags(&self) -> &[String] {
        self.response
            .entry
            .as_ref()
            .map_or(&[], |entry| &entry.tags)
    }
}

pub(crate) fn patch_flag_if_current(
    db: &mut Connection,
    source: &DataRevision,
    index: usize,
    patch: &AnnotationPatch,
    expected_memo: Option<&str>,
) -> Result<CommittedAnnotation, AppError> {
    let (tx, state) = annotation_write(db)?;
    let previous = read_entry(&tx, index)?;
    if patch.memo.is_some() {
        let saved = previous.as_ref().and_then(|entry| entry.memo.as_deref());
        if expected_memo.is_some_and(|expected| expected != saved.unwrap_or_default()) {
            return Err(AppError::MemoConflict);
        }
    }
    let entry = apply_annotation_patch(previous.as_ref(), patch);
    let before_tags = previous.as_ref().map_or(&[][..], |v| v.tags.as_slice());
    let after_tags = entry.as_ref().map_or(&[][..], |v| v.tags.as_slice());
    let change = (entry != previous).then(|| {
        let before = previous.as_ref();
        let after = entry.as_ref();
        let bookmarked = after.is_some_and(|value| value.bookmarked);
        AnnotationChange {
            previous_flag: before.map_or("", |value| value.flag.as_str()).to_owned(),
            flag: after.map_or("", |value| value.flag.as_str()).to_owned(),
            bookmarked,
            bookmark_changed: bookmarked != before.is_some_and(|value| value.bookmarked),
            tags_changed: before_tags != after_tags,
        }
    });
    let previous_version = state.version;
    let delta = flagged_count_delta(previous.as_ref(), entry.as_ref());
    let current = if change.is_some() {
        write_entry(&tx, index, entry.as_ref())?;
        advance_revision(&tx, delta)?
    } else {
        state
    };
    commit_annotation_write(tx, source)?;
    Ok(CommittedAnnotation {
        previous: previous_version,
        flag_count_delta: delta,
        current: current.version,
        previous_tags: previous.map(|entry| entry.tags).unwrap_or_default(),
        response: UpdateFlagResponse {
            tag_match_changed: None,
            entry,
            revision: current.version.revision,
            generation: current.version.generation,
            previous_generation: previous_version.generation,
            flagged_records: current.flagged_count,
            change,
        },
    })
}
