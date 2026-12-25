use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{ffi::SQLITE_READONLY, params, Connection, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::sqlite::{commit_project_write, connect_existing, verify_project_database};
use crate::source_identity::DataRevision;

pub(crate) fn setting_revision(bytes: Option<&[u8]>) -> String {
    bytes.map_or_else(
        || "missing".into(),
        |data| format!("{:x}", Sha256::digest(data)),
    )
}

pub fn load_setting_bytes(project_dir: &Path, key: &str) -> Result<Option<Vec<u8>>> {
    load_setting_bytes_on(&connect_existing(project_dir)?, key)
}

pub(crate) fn load_setting_bytes_on(db: &Connection, key: &str) -> Result<Option<Vec<u8>>> {
    Ok(db
        .query_row("SELECT value FROM settings WHERE key=?1", [key], |row| {
            row.get(0)
        })
        .optional()?)
}

pub fn save_setting_bytes(project_dir: &Path, key: &str, bytes: &[u8]) -> Result<()> {
    let mut db = connect_existing(project_dir)?;
    let tx = setting_write(&mut db)?;
    write_setting(&tx, key, bytes)?;
    commit_project_write(tx)
}

// SQLite can discover a read-only WAL only when it tries to start a write.
fn try_setting_write(db: &mut Connection) -> Result<Option<rusqlite::Transaction<'_>>> {
    if ProjectAccess::check(db)? == ProjectAccess::ReadOnly {
        return Ok(None);
    }
    match db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate) {
        Ok(tx) => Ok(Some(tx)),
        Err(error) if error.sqlite_extended_error_code() == Some(SQLITE_READONLY) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn setting_write(db: &mut Connection) -> Result<rusqlite::Transaction<'_>> {
    try_setting_write(db)?.ok_or_else(|| {
        crate::error::AppError::Conflict(
            "This project is read-only. Changes were not saved.".into(),
        )
        .into()
    })
}

fn write_setting(tx: &rusqlite::Transaction<'_>, key: &str, bytes: &[u8]) -> rusqlite::Result<()> {
    tx.execute("INSERT INTO settings(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, bytes])?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProjectAccess {
    ReadOnly,
    Writable,
}

impl ProjectAccess {
    pub(crate) fn check(db: &Connection) -> Result<Self> {
        Ok(if db.is_readonly(rusqlite::MAIN_DB)? {
            Self::ReadOnly
        } else {
            Self::Writable
        })
    }
}

/// Only derived data can be used without persisting it on a read-only case.
pub(crate) fn cache_setting(
    db: &mut Connection,
    key: &str,
    value: &impl serde::Serialize,
    source: &DataRevision,
) -> Result<ProjectAccess> {
    let bytes = serde_json::to_vec(value)?;
    if let Some(tx) = try_setting_write(db)? {
        write_setting(&tx, key, &bytes)?;
        source.verify()?;
        commit_project_write(tx)?;
        return Ok(ProjectAccess::Writable);
    }
    source.verify()?;
    verify_project_database(db)?;
    Ok(ProjectAccess::ReadOnly)
}

pub fn load_setting(project_dir: &Path, key: &str) -> Result<Option<Value>> {
    load_setting_bytes(project_dir, key)?
        .map(|bytes| {
            serde_json::from_slice(&bytes).with_context(|| format!("invalid project setting {key}"))
        })
        .transpose()
}

pub fn save_setting(project_dir: &Path, key: &str, value: &Value) -> Result<()> {
    save_setting_bytes(project_dir, key, &serde_json::to_vec(value)?)
}

pub fn remove_setting(project_dir: &Path, key: &str) -> Result<()> {
    let mut db = connect_existing(project_dir)?;
    let tx = setting_write(&mut db)?;
    tx.execute("DELETE FROM settings WHERE key=?1", [key])?;
    commit_project_write(tx)
}

/// Validate and replace a setting under one write transaction. A newer or
/// unreadable view cannot race a save and be silently overwritten.
pub fn save_setting_bytes_checked(
    project_dir: &Path,
    key: &str,
    bytes: &[u8],
    can_replace: impl FnOnce(Option<&[u8]>) -> Result<bool>,
) -> Result<bool> {
    let mut db = connect_existing(project_dir)?;
    let tx = setting_write(&mut db)?;
    let previous = load_setting_bytes_on(&tx, key)?;
    if !can_replace(previous.as_deref())? {
        return Ok(false);
    }
    if previous.as_deref() != Some(bytes) {
        write_setting(&tx, key, bytes)?;
    }
    commit_project_write(tx)?;
    Ok(true)
}
