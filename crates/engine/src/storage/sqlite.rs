use std::{
    fmt::Write,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{bail, Context, Result};
use rusqlite::{
    ffi::{SQLITE_READONLY, SQLITE_READONLY_DIRECTORY},
    Connection, OpenFlags,
};
use uuid::Uuid;

use crate::{
    error::AppError,
    source_identity::{revision, DataRevision},
};

pub const PROJECT_DATABASE: &str = "project.sqlite";

pub fn project_database_path(project_dir: &Path) -> PathBuf {
    project_dir.join(PROJECT_DATABASE)
}

// Annotation and settings writes can open a case without a metadata lookup.
fn checked_database_path(project_dir: &Path) -> Result<PathBuf> {
    if let Some(root) = project_dir.parent() {
        crate::store::ordinary_directory_exists(root)?;
    }
    crate::store::ordinary_directory_exists(project_dir)?;
    let path = project_database_path(project_dir);
    match path.symlink_metadata() {
        Ok(metadata) if !metadata.is_file() => {
            bail!("Expected a regular project database: {path:?}")
        }
        Err(error) if error.kind() != ErrorKind::NotFound => Err(error.into()),
        _ => Ok(path),
    }
}

/// Connections belong to one operation, never to an inactive project. SQLite's
/// page cache is bounded to 2 MiB and the WAL provides transactional recovery.
pub(super) fn open_for_registration(project_dir: &Path) -> Result<Connection> {
    let path = checked_database_path(project_dir)?;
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
    crate::store::ensure_ordinary_directory(project_dir)
        .with_context(|| format!("failed to create project directory {project_dir:?}"))?;
    let db = Connection::open(&path)
        .with_context(|| format!("failed to open project database {path:?}"))?;
    db.busy_timeout(Duration::from_secs(5))?;
    configure(db, true)
}

pub(crate) struct ProjectDatabase {
    connection: Connection,
    pub snapshot: DatabaseSnapshot,
}

impl std::ops::Deref for ProjectDatabase {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.connection
    }
}

impl std::ops::DerefMut for ProjectDatabase {
    fn deref_mut(&mut self) -> &mut Connection {
        &mut self.connection
    }
}

#[derive(Clone, Default)]
pub(crate) struct DatabaseSnapshot(Option<(PathBuf, [u8; 32])>);

impl DatabaseSnapshot {
    pub(crate) fn verify(&self) -> Result<()> {
        if let Some((path, before)) = &self.0 {
            if standalone_revision(path)? != *before {
                return Err(AppError::Conflict(
                    "Project changed during a read-only operation. Reopen it and try again.".into(),
                )
                .into());
            }
        }
        Ok(())
    }
}

pub(crate) struct AnnotationRead<'a> {
    pub tx: rusqlite::Transaction<'a>,
    pub state: AnnotationState,
    pub snapshot: &'a DatabaseSnapshot,
}

impl ProjectDatabase {
    pub(crate) fn read_annotations(&mut self) -> Result<AnnotationRead<'_>> {
        let tx = self.connection.transaction()?;
        let state = annotation_state(&tx)?;
        self.snapshot.verify()?;
        Ok(AnnotationRead {
            tx,
            state,
            snapshot: &self.snapshot,
        })
    }

    pub(crate) fn finish_read(self) -> Result<()> {
        self.snapshot.verify()
    }

    fn read<T>(mut self, read: impl FnOnce(&mut Connection) -> Result<T>) -> Result<T> {
        let result = read(&mut self.connection)?;
        self.finish_read()?;
        Ok(result)
    }
}

/// Case operations may race deletion. Only registration may create a database.
pub(crate) fn connect_existing(project_dir: &Path) -> Result<ProjectDatabase> {
    open_existing(project_dir, OpenFlags::SQLITE_OPEN_READ_WRITE)
}

pub(super) fn read_existing<T>(
    project_dir: &Path,
    read: impl FnOnce(&mut Connection) -> Result<T>,
) -> Result<T> {
    connect_existing(project_dir)?.read(read)
}

/// Original file protection must also work with unknown schema versions.
pub(super) fn read_raw<T>(
    project_dir: &Path,
    read: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> Result<T> {
    open_existing(project_dir, OpenFlags::SQLITE_OPEN_READ_ONLY)?.read(|db| Ok(read(db)?))
}

fn open_existing(project_dir: &Path, mode: OpenFlags) -> Result<ProjectDatabase> {
    let path = checked_database_path(project_dir)?;
    let open = |filename: &Path, flags| {
        let db = Connection::open_with_flags(filename, flags | OpenFlags::SQLITE_OPEN_NO_MUTEX)
            .with_context(|| format!("failed to open existing project database {path:?}"))?;
        db.busy_timeout(Duration::from_secs(5))?;
        if mode == OpenFlags::SQLITE_OPEN_READ_ONLY {
            db.pragma_query_value(None, "user_version", |_| Ok(()))?;
            Ok(db)
        } else {
            configure(db, false)
        }
    };
    match open(&path, mode) {
        Ok(connection) => {
            return Ok(ProjectDatabase {
                connection,
                snapshot: DatabaseSnapshot::default(),
            })
        }
        Err(e)
            if e.downcast_ref::<rusqlite::Error>()
                .and_then(rusqlite::Error::sqlite_extended_error_code)
                == Some(SQLITE_READONLY_DIRECTORY) => {}
        Err(e) => return Err(e),
    }

    // A clean WAL database still needs writable space for SQLite to create its sidecars.
    // Immutable reads skip locking and recovery. Reject a journal or changed file at either end.
    let before = standalone_revision(&path)?;
    let mut uri = String::from("file:");
    for byte in path.as_os_str().as_encoded_bytes() {
        write!(uri, "%{byte:02X}")?;
    }
    uri.push_str("?immutable=1");
    let connection = open(
        Path::new(&uri),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    Ok(ProjectDatabase {
        connection,
        snapshot: DatabaseSnapshot(Some((path, before))),
    })
}

fn standalone_revision(path: &Path) -> Result<[u8; 32]> {
    for suffix in ["-wal", "-shm", "-journal"] {
        match path.with_file_name(format!("{PROJECT_DATABASE}{suffix}")).symlink_metadata() {
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
            Ok(_) => {
                return Err(AppError::Conflict(
                    "Cannot verify a read-only project with journal files. Open it in a writable folder.".into(),
                ).into())
            }
        }
    }
    Ok(revision(path)?)
}

fn configure(mut db: Connection, allow_initialization: bool) -> Result<Connection> {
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
        commit_project_write(tx)?;
    }
    Ok(db)
}

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    ts_rs::TS,
)]
pub struct AnnotationVersion {
    #[ts(type = "number")]
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Uuid::is_nil")]
    #[ts(as = "Option<Uuid>", optional)]
    pub(crate) generation: Uuid,
}

impl AnnotationVersion {
    pub(crate) fn to_bytes(self) -> [u8; 24] {
        let mut bytes = [0; 24];
        bytes[..8].copy_from_slice(&self.revision.to_le_bytes());
        bytes[8..].copy_from_slice(self.generation.as_bytes());
        bytes
    }
}

pub fn annotation_version(project_dir: &Path) -> Result<AnnotationVersion> {
    read_existing(project_dir, |db| Ok(annotation_state(db)?.version))
}

pub(crate) struct AnnotationState {
    pub version: AnnotationVersion,
    pub flagged_count: usize,
}

pub(crate) fn annotation_state(db: &Connection) -> Result<AnnotationState> {
    let (revision, flagged_count, bytes): (i64, i64, Option<Vec<u8>>) = db.query_row(
        "SELECT revision, flagged_count, (SELECT value FROM settings WHERE key='annotation_version')
         FROM project_state WHERE singleton=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    let revision = u64::try_from(revision)?;
    let flagged_count = usize::try_from(flagged_count)?;
    let version = match bytes {
        None if revision == 0 => AnnotationVersion::default(),
        None => {
            bail!("Missing annotation version. Open this project with the version that created it.")
        }
        Some(bytes) if bytes.len() == 24 && bytes[..8] == revision.to_le_bytes() => {
            AnnotationVersion {
                revision,
                generation: Uuid::from_slice(&bytes[8..])?,
            }
        }
        Some(_) => bail!("Annotation version does not match the saved revision."),
    };
    Ok(AnnotationState {
        version,
        flagged_count,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProjectAccess {
    ReadOnly,
    Writable,
}

impl ProjectAccess {
    pub(crate) fn check(db: &Connection, source: &DataRevision) -> Result<Self> {
        // A cached profile needs no write lock. Inspect WAL permissions without
        // opening another handle that could interfere with SQLite's locks.
        let sidecar_read_only = |suffix: &str| {
            source
                .path
                .with_file_name(format!("{PROJECT_DATABASE}{suffix}"))
                .symlink_metadata()
                .is_ok_and(|meta| meta.is_file() && meta.permissions().readonly())
        };
        let read_only = db.is_readonly(rusqlite::MAIN_DB)?
            || sidecar_read_only("-shm")
            || sidecar_read_only("-wal");
        Ok(if read_only {
            Self::ReadOnly
        } else {
            Self::Writable
        })
    }
}

// SQLite can discover a read-only WAL only when it tries to start a write.
pub(super) fn try_project_write(db: &mut Connection) -> Result<Option<rusqlite::Transaction<'_>>> {
    if db.is_readonly(rusqlite::MAIN_DB)? {
        return Ok(None);
    }
    match db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate) {
        Ok(tx) => Ok(Some(tx)),
        Err(error) if error.sqlite_extended_error_code() == Some(SQLITE_READONLY) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn begin_project_write(db: &mut Connection) -> Result<rusqlite::Transaction<'_>> {
    try_project_write(db)?.ok_or_else(|| {
        crate::error::AppError::Conflict(
            "This project is read-only. Changes were not saved.".into(),
        )
        .into()
    })
}

pub(super) fn annotation_write(
    db: &mut Connection,
) -> Result<(rusqlite::Transaction<'_>, AnnotationState)> {
    let tx = begin_project_write(db)?;
    let state = annotation_state(&tx)?;
    Ok((tx, state))
}

/// Unix permits replacing an open database. Ask SQLite to check its own handle:
/// opening and closing the path separately would release this process's locks.
/// The Windows SQLite VFS opens the database without FILE_SHARE_DELETE.
pub(super) fn verify_project_database(db: &Connection) -> Result<()> {
    #[cfg(unix)]
    {
        let mut moved = 0;
        db.file_control(
            rusqlite::DEFAULT_NAME,
            rusqlite::FileControl::HasMoved(&mut moved),
        )?;
        if moved != 0 {
            return Err(crate::error::AppError::Conflict(
                "The project database moved or was replaced. Reopen the project and try again."
                    .into(),
            )
            .into());
        }
    }
    #[cfg(not(unix))]
    let _ = db;
    Ok(())
}

pub(super) fn commit_project_write(tx: rusqlite::Transaction<'_>) -> Result<()> {
    verify_project_database(&tx)?;
    tx.commit()?;
    Ok(())
}

/// Recheck the data while row edits, the revision and undo are still reversible.
pub(super) fn commit_annotation_write(
    tx: rusqlite::Transaction<'_>,
    source: &DataRevision,
) -> Result<()> {
    source.verify()?;
    commit_project_write(tx)
}

pub(super) fn advance_revision(
    db: &rusqlite::Transaction<'_>,
    delta: i64,
) -> Result<AnnotationState> {
    let (revision, count): (i64, i64) = db.query_row(
        "UPDATE project_state SET flagged_count=MAX(0,flagged_count+?1), revision=revision+1
         WHERE singleton=1 RETURNING revision, flagged_count",
        [delta],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let version = AnnotationVersion {
        revision: u64::try_from(revision)?,
        generation: Uuid::new_v4(),
    };
    db.execute(
        "INSERT OR REPLACE INTO settings(key,value) VALUES('annotation_version', ?1)",
        [version.to_bytes()],
    )?;
    Ok(AnnotationState {
        version,
        flagged_count: usize::try_from(count)?,
    })
}
