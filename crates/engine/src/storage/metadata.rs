use std::path::Path;

use anyhow::{bail, Context, Result};
use rusqlite::{Connection, OptionalExtension};

use crate::error::AppError;
use crate::models::ProjectMeta;

use super::sqlite::{
    annotation_version, connect_existing, open_for_registration, project_database_path,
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

/// Export guards only need the original path, even when the saved schema is unreadable.
pub(crate) fn read_project_source(project_dir: &Path) -> Result<Option<(uuid::Uuid, String)>> {
    let db = connect_existing(project_dir)?;
    let source = db
        .query_row(
            "SELECT json_extract(metadata, '$.id'), json_extract(metadata, '$.source_path')
             FROM project_state WHERE singleton=1 AND deleted=0 AND metadata IS NOT NULL",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
        )
        .optional()?;
    match source {
        Some((id, Some(path))) => Ok(Some((id.parse()?, path))),
        _ => Ok(None),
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
    let mut meta: ProjectMeta = serde_json::from_str(&text).with_context(|| {
        #[derive(serde::Deserialize)]
        struct Creator {
            created_with_version: String,
        }
        match serde_json::from_str::<Creator>(&text) {
            Ok(info) => format!(
                "Invalid SQLite project metadata. Created with Trivium {}.",
                info.created_with_version
            ),
            Err(_) => "Invalid SQLite project metadata".to_owned(),
        }
    })?;
    crate::project_io::validate_project_storage(&meta)?;
    crate::import::columns::resolve_saved(&mut meta.columns);
    meta.resolve_json_parents();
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
    tx.commit()?;
    Ok(())
}

fn metadata_for_edit(db: &Connection, project_id: uuid::Uuid) -> Result<ProjectMeta> {
    let Some(meta) = read_metadata(db)? else {
        return Err(anyhow::Error::new(AppError::Conflict(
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
    if !needs_update(
        "description",
        meta.description.as_deref(),
        expected,
        description,
    )? {
        return Ok(());
    }
    tx.execute(
        "UPDATE project_state SET metadata=json_set(metadata,'$.description',?1) WHERE singleton=1",
        [description],
    )?;
    tx.commit()?;
    Ok(())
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
    tx.commit()?;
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
    tx.commit()?;
    Ok(())
}

pub fn remove_project_meta(project_dir: &Path) -> Result<()> {
    let db = connect_existing(project_dir)?;
    db.execute("UPDATE project_state SET deleted=1 WHERE singleton=1", [])?;
    Ok(())
}

pub fn project_revision(project_dir: &Path) -> Result<u64> {
    Ok(annotation_version(project_dir)?.revision)
}
