use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::sqlite::connect_existing;

pub(crate) fn setting_revision(bytes: Option<&[u8]>) -> String {
    bytes.map_or_else(
        || "missing".into(),
        |data| format!("{:x}", Sha256::digest(data)),
    )
}

pub fn load_setting_bytes(project_dir: &Path, key: &str) -> Result<Option<Vec<u8>>> {
    load_setting_bytes_on(&connect_existing(project_dir)?, key)
}

pub(super) fn load_setting_bytes_on(db: &Connection, key: &str) -> Result<Option<Vec<u8>>> {
    Ok(db
        .query_row("SELECT value FROM settings WHERE key=?1", [key], |row| {
            row.get(0)
        })
        .optional()?)
}

pub fn save_setting_bytes(project_dir: &Path, key: &str, bytes: &[u8]) -> Result<()> {
    let mut db = connect_existing(project_dir)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute("INSERT INTO settings(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, bytes])?;
    tx.commit()?;
    Ok(())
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
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute("DELETE FROM settings WHERE key=?1", [key])?;
    tx.commit()?;
    Ok(())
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
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let previous = load_setting_bytes_on(&tx, key)?;
    if !can_replace(previous.as_deref())? {
        return Ok(false);
    }
    if previous.as_deref() == Some(bytes) {
        return Ok(true);
    }
    tx.execute("INSERT INTO settings(key,value) VALUES(?1,?2) ON CONFLICT(key) DO UPDATE SET value=excluded.value", params![key, bytes])?;
    tx.commit()?;
    Ok(true)
}
