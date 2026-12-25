use std::path::Path;

use anyhow::{bail, Result};
use rusqlite::{Connection, OptionalExtension};

use crate::error::AppError;
use crate::models::ProjectMeta;

use super::sqlite::{
    annotation_version, commit_project_write, connect_existing, connect_read_only,
    open_for_registration, project_database_path,
};

pub fn read_project_meta(project_dir: &Path) -> Result<Option<ProjectMeta>> {
    Ok(open_project_meta(project_dir)?.map(|(meta, _)| meta))
}

pub(crate) fn open_project_meta(project_dir: &Path) -> Result<Option<(ProjectMeta, Connection)>> {
    if !project_database_path(project_dir).try_exists()? {
        return Ok(None);
    }
    let db = connect_existing(project_dir)?;
    Ok(read_metadata(&db)?.map(|meta| (meta, db)))
}

/// Export guards must work even when the saved schema or project ID is unreadable.
pub(crate) fn read_project_source(project_dir: &Path) -> Result<Option<(String, Option<String>)>> {
    if !project_database_path(project_dir).try_exists()? {
        if project_dir.join("data.parquet").try_exists()? {
            bail!("Project database is missing.");
        }
        return Ok(None);
    }
    let db = connect_read_only(project_dir)?;
    let (deleted, source, identity): (i64, Option<String>, Option<String>) = db.query_row(
        "SELECT deleted, CASE WHEN deleted=0 THEN json_extract(metadata, '$.source_path') END,
            CASE WHEN deleted=0 THEN json_extract(metadata, '$.source_identity') END
         FROM project_state WHERE singleton=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    match (deleted, source) {
        (1, _) => Ok(None),
        (0, Some(source)) if Path::new(&source).is_absolute() => Ok(Some((source, identity))),
        _ => bail!("Project has no verifiable original path."),
    }
}

fn read_metadata(db: &Connection) -> Result<Option<ProjectMeta>> {
    let saved: Option<(Option<String>, i64)> = db
        .query_row(
            "SELECT metadata,flagged_count FROM project_state WHERE singleton=1 AND deleted=0",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((Some(text), count)) = saved else {
        return Ok(None);
    };
    let mut meta = crate::version::decode("project", text.as_bytes(), |m: &ProjectMeta| {
        &m.created_with_version
    })
    .map_err(anyhow::Error::msg)?;
    meta.flagged_records = usize::try_from(count)?;
    Ok(Some(meta))
}

pub fn project_was_registered(project_dir: &Path) -> Result<bool> {
    if !project_database_path(project_dir).try_exists()? {
        return Ok(false);
    }
    let db = connect_existing(project_dir)?;
    Ok(db.query_row(
        "SELECT metadata IS NOT NULL OR deleted=1 FROM project_state WHERE singleton=1",
        [],
        |row| row.get(0),
    )?)
}

pub fn insert_project_meta(project_dir: &Path, meta: &ProjectMeta) -> Result<()> {
    crate::project_io::validate_project_storage(meta)?;
    let mut db = open_for_registration(project_dir)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let registered: bool = tx.query_row(
        "SELECT metadata IS NOT NULL OR deleted=1 FROM project_state WHERE singleton=1",
        [],
        |row| row.get(0),
    )?;
    if registered {
        bail!("Project is already registered.");
    }
    let count: i64 = tx.query_row(
        "SELECT COUNT(*) FROM annotations WHERE flagged=1",
        [],
        |row| row.get(0),
    )?;
    tx.execute(
        "UPDATE project_state SET metadata=json_remove(?1,'$.flagged_records'),
         flagged_count=?2,deleted=0 WHERE singleton=1",
        rusqlite::params![serde_json::to_string(meta)?, count],
    )?;
    commit_project_write(tx)
}

fn metadata_for_edit(db: &Connection, project_id: uuid::Uuid) -> Result<ProjectMeta> {
    let Some(meta) = read_metadata(db)? else {
        return Err(anyhow::Error::new(AppError::NotFound(
            "Project not found.".into(),
        )));
    };
    if meta.id != project_id {
        bail!("Saved case metadata ID does not match project {project_id}.");
    }
    Ok(meta)
}

fn needs_update(
    field: &str,
    current: Option<&str>,
    expected: Option<&str>,
    proposed: Option<&str>,
) -> Result<bool> {
    if current == proposed {
        return Ok(false);
    }
    if current != expected {
        return Err(anyhow::Error::new(AppError::Conflict(format!(
            "The {field} changed. Reload the saved project before editing it again."
        ))));
    }
    Ok(true)
}

pub(crate) fn update_description(
    project_dir: &Path,
    project_id: uuid::Uuid,
    expected: Option<&str>,
    description: Option<&str>,
) -> Result<()> {
    let mut db = connect_existing(project_dir)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let meta = metadata_for_edit(&tx, project_id)?;
    if needs_update(
        "description",
        meta.description.as_deref(),
        expected,
        description,
    )? {
        tx.execute(
            "UPDATE project_state SET metadata=json_set(metadata,'$.description',?1) WHERE singleton=1",
            [description],
        )?;
    }
    commit_project_write(tx)
}

pub(crate) fn update_datetime_format(
    project_dir: &Path,
    project_id: uuid::Uuid,
    column: String,
    expected: Option<&str>,
    pattern: Option<String>,
) -> Result<ProjectMeta> {
    let mut db = connect_existing(project_dir)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let mut meta = metadata_for_edit(&tx, project_id)?;
    let current = meta
        .datetime_formats
        .as_ref()
        .and_then(|formats| formats.get(&column));
    if !needs_update(
        "date/time format",
        current.map(String::as_str),
        expected,
        pattern.as_deref(),
    )? {
        commit_project_write(tx)?;
        return Ok(meta);
    }
    let mut formats = meta.datetime_formats.take().unwrap_or_default();
    if let Some(pattern) = pattern {
        formats.insert(column, pattern);
    } else {
        formats.remove(&column);
    }
    meta.datetime_formats = (!formats.is_empty()).then_some(formats);
    let value = meta
        .datetime_formats
        .as_ref()
        .map(serde_json::to_string)
        .transpose()?;
    tx.execute(
        "UPDATE project_state SET metadata=CASE
             WHEN ?1 IS NULL THEN json_remove(metadata,'$.datetime_formats')
             ELSE json_set(metadata,'$.datetime_formats',json(?1))
         END WHERE singleton=1",
        [value],
    )?;
    commit_project_write(tx)?;
    Ok(meta)
}

pub fn update_project_meta(
    project_dir: &Path,
    update: impl FnOnce(&mut ProjectMeta),
) -> Result<()> {
    let mut db = connect_existing(project_dir)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let Some(mut meta) = read_metadata(&tx)? else {
        return Ok(());
    };
    update(&mut meta);
    crate::project_io::validate_project_storage(&meta)?;
    tx.execute(
        "UPDATE project_state SET metadata=json_remove(?1,'$.flagged_records') WHERE singleton=1",
        [serde_json::to_string(&meta)?],
    )?;
    commit_project_write(tx)
}

pub fn remove_project_meta(project_dir: &Path) -> Result<()> {
    let mut db = connect_existing(project_dir)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    tx.execute("UPDATE project_state SET deleted=1 WHERE singleton=1", [])?;
    commit_project_write(tx)
}

pub fn project_revision(project_dir: &Path) -> Result<u64> {
    Ok(annotation_version(project_dir)?.revision)
}
