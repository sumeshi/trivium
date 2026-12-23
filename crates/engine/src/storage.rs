mod annotations;
mod metadata;
mod settings;
mod sqlite;
mod undo;

pub(crate) use annotations::connection as existing_annotation_connection;
pub(crate) use annotations::{
    annotation_count_up_to, count_matching_flags_on, load_flags_on, load_matching_flags_on,
    load_page_flags_on, patch_flag_if_current, stage_annotations, visit_page_flags_on,
    CommittedAnnotation,
};
pub use annotations::{
    apply_flag_batch, load_flag_snapshot, load_flags, load_page_flag_snapshot, patch_flag_atomic,
    save_flags, upsert_flag,
};
pub use metadata::{
    insert_project_meta, project_revision, project_was_registered, read_project_meta,
    remove_project_meta, update_project_meta,
};
pub(crate) use metadata::{
    open_project_meta, read_project_source, update_datetime_format, update_description,
};
pub use settings::{
    load_setting, load_setting_bytes, remove_setting, save_setting, save_setting_bytes,
    save_setting_bytes_checked,
};
pub(crate) use sqlite::annotation_state;
pub use sqlite::{annotation_version, project_database_path, AnnotationVersion, PROJECT_DATABASE};
pub use undo::{apply_bulk_patch, undo_bulk_patch};

use std::{collections::HashMap, fs, path::Path};

use anyhow::{Context, Result};
use polars::prelude::DataFrame;

use crate::{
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

/// Hold across the read, comparison and atomic replacement. A stable lock
/// file keeps concurrent processes on the same inode after a rename.
pub fn lock_catalog(directory: &Path) -> Result<fs::File> {
    let path = directory.join(".trivium.lock");
    if let Ok(metadata) = fs::symlink_metadata(&path) {
        anyhow::ensure!(metadata.is_file(), "Invalid catalog lock file.");
    }
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    file.lock()?;
    Ok(file)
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
