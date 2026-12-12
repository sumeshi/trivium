use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{bail, Context, Result};
use rusqlite::{Connection, ErrorCode, OpenFlags};
use sha2::{Digest, Sha256};

pub const PROJECT_DATABASE: &str = "project.sqlite";

pub fn project_database_path(project_dir: &Path) -> PathBuf {
    project_dir.join(PROJECT_DATABASE)
}

/// Connections belong to one operation, never to an inactive project. SQLite's
/// page cache is bounded to 2 MiB and the WAL provides transactional recovery.
pub(super) fn open_for_registration(project_dir: &Path) -> Result<Connection> {
    let path = project_database_path(project_dir);
    if !path.try_exists()? {
        for name in [
            "flags.json",
            "flags.db",
            "colors.json",
            "iocs.json",
            "view_state.json",
            "column_max_chars.json",
            "column_profile.json",
        ] {
            if project_dir.join(name).exists() {
                bail!("Unsupported project storage at {project_dir:?}: project.sqlite is required; files were preserved.");
            }
        }
    }
    fs::create_dir_all(project_dir)
        .with_context(|| format!("failed to create project directory {project_dir:?}"))?;
    let db = Connection::open(&path)
        .with_context(|| format!("failed to open project database {path:?}"))?;
    configure(db, true)
}

/// Case operations can race deletion after a metadata lookup. Only explicit
/// registration may create the directory, database or schema.
pub(crate) fn connect_existing(project_dir: &Path) -> Result<Connection> {
    let path = project_database_path(project_dir);
    let flags = OpenFlags::default() & !OpenFlags::SQLITE_OPEN_CREATE;
    let db = Connection::open_with_flags(&path, flags)
        .with_context(|| format!("failed to open existing project database {path:?}"))?;
    configure(db, false)
}

fn configure(mut db: Connection, allow_initialization: bool) -> Result<Connection> {
    db.busy_timeout(Duration::from_secs(5))?;
    db.pragma_update(None, "cache_size", -2048)?;
    db.pragma_update(None, "foreign_keys", true)?;
    let version: u32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > 1 {
        bail!("Project database uses a newer schema ({version}); not modifying it.");
    }
    if version == 0 {
        let can_initialize = allow_initialization
            && db.query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*')",
                [],
                |row| row.get::<_, bool>(0),
            )?;
        if !can_initialize {
            bail!(
                "Project database has an unrecognized schema; preserving it without modification."
            );
        }
        db.pragma_update(None, "journal_mode", "WAL")?;
        let tx = db.transaction()?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS project_state (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                metadata TEXT, flagged_count INTEGER NOT NULL DEFAULT 0,
                revision INTEGER NOT NULL DEFAULT 0, deleted INTEGER NOT NULL DEFAULT 0
             );
             INSERT OR IGNORE INTO project_state(singleton) VALUES(1);
             CREATE TABLE IF NOT EXISTS annotations (
                row_id INTEGER PRIMARY KEY CHECK(row_id>=0),
                entry TEXT NOT NULL, flagged INTEGER NOT NULL CHECK(flagged IN (0,1))
             );
             CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value BLOB NOT NULL);
             CREATE TABLE IF NOT EXISTS bulk_undo (
                row_id INTEGER PRIMARY KEY, previous_entry TEXT, applied_entry TEXT
             );
             CREATE TABLE IF NOT EXISTS bulk_undo_state (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), revision INTEGER NOT NULL
             );
             PRAGMA user_version=1;",
        )?;
        tx.commit()?;
    }
    Ok(db)
}

pub(crate) fn revision(db: &Connection) -> Result<u64> {
    let value: i64 = db.query_row(
        "SELECT revision FROM project_state WHERE singleton=1",
        [],
        |row| row.get(0),
    )?;
    Ok(u64::try_from(value)?)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct AnnotationVersion {
    pub revision: u64,
    generation: [u8; 16],
}

impl AnnotationVersion {
    pub(crate) fn to_bytes(self) -> [u8; 24] {
        let mut bytes = [0; 24];
        bytes[..8].copy_from_slice(&self.revision.to_le_bytes());
        bytes[8..].copy_from_slice(&self.generation);
        bytes
    }
}

pub fn annotation_version(project_dir: &Path) -> Result<AnnotationVersion> {
    let mut db = connect_existing(project_dir)?;
    let tx = db.transaction()?;
    let version = annotation_version_on(&tx)?;
    tx.commit()?;
    Ok(version)
}

pub(crate) fn annotation_version_on(db: &rusqlite::Transaction<'_>) -> Result<AnnotationVersion> {
    let revision = revision(db)?;
    if revision == 0 {
        return Ok(AnnotationVersion::default());
    }
    if let Some(bytes) = super::settings::load_setting_bytes_on(db, "annotation_version")? {
        if bytes.len() == 24 && bytes[..8] == revision.to_le_bytes() {
            return Ok(AnnotationVersion {
                revision,
                generation: bytes[8..].try_into()?,
            });
        }
    }
    // Older writers only advanced the counter. Initialize once in this snapshot,
    // falling back to its content when we cannot take the write lock.
    match store_generation(db, revision) {
        Ok(version) => return Ok(version),
        Err(error)
            if matches!(
                error.sqlite_error_code(),
                Some(ErrorCode::ReadOnly | ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
            ) => {}
        Err(error) => return Err(error.into()),
    }
    legacy_fingerprint(db, revision)
}

fn legacy_fingerprint(db: &Connection, revision: u64) -> Result<AnnotationVersion> {
    let mut hash = Sha256::new();
    let mut stmt = db.prepare("SELECT row_id,entry FROM annotations ORDER BY row_id")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let entry = row.get_ref(1)?.as_str()?;
        hash.update(row.get::<_, i64>(0)?.to_le_bytes());
        hash.update((entry.len() as u64).to_le_bytes());
        hash.update(entry);
    }
    Ok(AnnotationVersion {
        revision,
        generation: hash.finalize()[..16].try_into()?,
    })
}

pub(crate) fn advance_revision(db: &Connection, delta: i64) -> Result<(u64, usize)> {
    db.execute(
        "UPDATE project_state SET flagged_count=MAX(0,flagged_count+?1), revision=revision+1 WHERE singleton=1",
        [delta],
    )?;
    let state = revision_and_flagged_count(db)?;
    store_generation(db, state.0)?;
    Ok(state)
}

fn store_generation(db: &Connection, revision: u64) -> rusqlite::Result<AnnotationVersion> {
    let version = AnnotationVersion {
        revision,
        generation: *uuid::Uuid::new_v4().as_bytes(),
    };
    db.execute(
        "INSERT OR REPLACE INTO settings(key,value) VALUES('annotation_version', ?1)",
        [version.to_bytes()],
    )?;
    Ok(version)
}

pub(crate) fn revision_and_flagged_count(db: &Connection) -> Result<(u64, usize)> {
    let (version, count): (i64, i64) = db.query_row(
        "SELECT revision,flagged_count FROM project_state WHERE singleton=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    Ok((u64::try_from(version)?, usize::try_from(count)?))
}
