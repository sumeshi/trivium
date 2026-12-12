mod annotations;
mod metadata;
mod settings;
mod sqlite;
mod undo;

pub(crate) use annotations::connection as existing_annotation_connection;
pub use annotations::{
    apply_flag_batch, count_flagged, load_flag, load_flag_snapshot, load_flags,
    load_page_flag_snapshot, patch_flag_atomic, save_flags, upsert_flag,
};
pub(crate) use annotations::{
    count_matching_flags_on, load_flags_on, load_page_flag_snapshot_on, patch_flag_if_current,
};
pub(crate) use metadata::open_project_meta;
pub use metadata::{
    insert_project_meta, project_revision, project_was_registered, read_project_meta,
    remove_project_meta, update_project_meta,
};
pub use settings::{
    load_setting, load_setting_bytes, remove_setting, save_setting, save_setting_bytes,
    save_setting_bytes_checked,
};
pub(crate) use sqlite::annotation_version_on;
pub use sqlite::{annotation_version, project_database_path, AnnotationVersion, PROJECT_DATABASE};
pub use undo::{apply_bulk_patch, undo_bulk_patch};

use std::{collections::HashMap, fs, path::Path};

use anyhow::{Context, Result};
use polars::prelude::DataFrame;
use rusqlite::Connection;

use crate::{
    models::ColorRule,
    project_io::is_internal_column,
    value_utils::{anyvalue_to_json, value_display_length},
};

/// Evidence may be staged beside a user-selected output in a shared directory.
/// Set the permissions at creation so its contents are private from the start.
pub(crate) fn create_private_dir(path: &Path) -> std::io::Result<()> {
    let builder = &mut fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

pub fn load_color_rules(project_dir: &Path) -> Result<Option<Vec<ColorRule>>> {
    load_color_rules_on(&sqlite::connect_existing(project_dir)?)
}

pub(crate) fn load_color_rules_on(db: &Connection) -> Result<Option<Vec<ColorRule>>> {
    let Some(bytes) = settings::load_setting_bytes_on(db, "colors")? else {
        return Ok(None);
    };
    let mut rules: Vec<ColorRule> =
        serde_json::from_slice(&bytes).context("invalid color rules")?;
    // Keep source-based colors usable when a saved set contains a tag predicate.
    rules.retain(|rule| !rule.condition.reads_tags());
    Ok(Some(rules))
}

pub fn save_color_rules(project_dir: &Path, rules: &[ColorRule]) -> Result<()> {
    save_setting_bytes(project_dir, "colors", &serde_json::to_vec(rules)?)
}

/// External files (for example user-selected IOC exports) still use atomic IO.
/// Project settings use their SQLite transaction instead.
pub fn write_file_atomic(path: &Path, data: &[u8]) -> Result<()> {
    write_file_atomic_with(path, data, |temporary, bytes| fs::write(temporary, bytes))
}

fn write_file_atomic_with(
    path: &Path,
    data: &[u8],
    write: impl FnOnce(&Path, &[u8]) -> std::io::Result<()>,
) -> Result<()> {
    let temp = path.with_extension(format!(
        "tmp.{}.{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    let result = write(&temp, data)
        .with_context(|| format!("failed to write temporary file {temp:?}"))
        .and_then(|_| {
            fs::rename(&temp, path).with_context(|| format!("failed to replace {path:?}"))
        });
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

pub fn load_column_metrics(project_dir: &Path) -> Result<Option<HashMap<String, usize>>> {
    load_setting_bytes(project_dir, "column_max_chars")?
        .map(|bytes| serde_json::from_slice(&bytes).context("invalid column metrics"))
        .transpose()
}

pub fn save_column_metrics(project_dir: &Path, metrics: &HashMap<String, usize>) -> Result<()> {
    save_setting_bytes(
        project_dir,
        "column_max_chars",
        &serde_json::to_vec(metrics)?,
    )
}

pub const COLUMN_WIDTH_SAMPLE_ROWS: usize = 1_000;

pub fn compute_column_max_chars(df: &DataFrame) -> HashMap<String, usize> {
    let columns: Vec<String> = df
        .get_column_names()
        .into_iter()
        .filter(|name| !is_internal_column(name))
        .map(ToString::to_string)
        .collect();
    let mut widths: HashMap<String, usize> = columns
        .iter()
        .map(|name| (name.clone(), name.chars().count()))
        .collect();
    for column in &columns {
        if let Ok(series) = df.column(column) {
            for value in series
                .as_materialized_series()
                .iter()
                .take(COLUMN_WIDTH_SAMPLE_ROWS)
            {
                let length = value_display_length(&anyvalue_to_json(&value));
                if let Some(current) = widths.get_mut(column) {
                    *current = (*current).max(length);
                }
            }
        }
    }
    widths
}

#[cfg(test)]
mod tests;
