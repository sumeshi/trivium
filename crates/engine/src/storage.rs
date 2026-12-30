mod annotations;
mod metadata;
mod settings;
mod sqlite;
mod undo;

pub(crate) use annotations::connection as existing_annotation_connection;
pub(crate) use annotations::{
    annotation_access, copy_annotations, count_flags_at, count_matching_flags_on,
    load_matching_flags_on, load_page_flags_on, patch_flag_if_current, stage_annotations,
    visit_matching_flags_on, visit_page_flags_on, AnnotationAccess, AnnotationFields,
    AnnotationPages, CommittedAnnotation,
};
pub use annotations::{load_flag_snapshot, load_flags, load_page_flag_snapshot};
#[cfg(any(test, feature = "test-support"))]
pub use annotations::{save_flags, upsert_flag};
pub use metadata::{
    insert_project_meta, project_revision, project_was_registered, read_project_meta,
    remove_project_meta, update_project_meta,
};
pub(crate) use metadata::{
    open_project_meta, read_project_source, update_datetime_format, update_description,
};
pub(crate) use settings::{cache_setting, load_setting_bytes_on, setting_revision};
pub use settings::{
    load_setting, load_setting_bytes, remove_setting, save_setting, save_setting_bytes,
    save_setting_bytes_checked,
};
pub(crate) use sqlite::{
    annotation_state, AnnotationRead, DatabaseSnapshot, ProjectAccess, ProjectDatabase,
};
pub use sqlite::{annotation_version, project_database_path, AnnotationVersion, PROJECT_DATABASE};
pub(crate) use undo::{apply_bulk_patch, undo_bulk_patch};

use std::{
    collections::{HashMap, VecDeque},
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Mutex,
    time::{Duration, Instant, SystemTime},
};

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
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    file.lock()?;
    Ok(file)
}

const STALE_TEMPORARY_AGE: Duration = Duration::from_secs(60 * 60);

fn create_private_file(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

const TEMPORARY_MARKER: &str = ".trivium-tmp.";

fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn temporary_prefix(path: &Path) -> OsString {
    let mut name = OsString::from(".");
    name.push(path.file_name().unwrap_or_default());
    name.push(TEMPORARY_MARKER);
    name
}

fn temporary_path(path: &Path) -> PathBuf {
    let mut name = temporary_prefix(path);
    name.push(std::process::id().to_string());
    name.push(".");
    name.push(uuid::Uuid::new_v4().to_string());
    parent_directory(path).join(name)
}

fn cleanup_stale_temporary_files(path: &Path) {
    const MAX_RECENT_PATHS: usize = 64;
    static RECENT: Mutex<VecDeque<(PathBuf, Instant)>> = Mutex::new(VecDeque::new());
    if path.file_name().is_none() {
        return;
    }
    if let Ok(recent) = RECENT.lock() {
        if recent
            .iter()
            .any(|(target, at)| target == path && at.elapsed() < STALE_TEMPORARY_AGE)
        {
            return;
        }
    }
    let parent = parent_directory(path);
    let prefix = temporary_prefix(path);
    let entries = match fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            eprintln!("[storage] failed to inspect temporary files in {parent:?}: {error}");
            return;
        }
    };
    let mut failed = false;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                eprintln!(
                    "[storage] failed to inspect a temporary file entry in {parent:?}: {error}"
                );
                failed = true;
                continue;
            }
        };
        let name = entry.file_name();
        let Some(suffix) = name
            .as_encoded_bytes()
            .strip_prefix(prefix.as_encoded_bytes())
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
        else {
            continue;
        };
        let Some((pid, id)) = suffix.split_once('.') else {
            continue;
        };
        if pid.is_empty()
            || !pid.bytes().all(|byte| byte.is_ascii_digit())
            || id.contains('.')
            || uuid::Uuid::parse_str(id).is_err()
        {
            continue;
        }
        let temporary = entry.path();
        let metadata = match fs::symlink_metadata(&temporary) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                eprintln!(
                    "[storage] failed to inspect stale temporary file {temporary:?}: {error}"
                );
                failed = true;
                continue;
            }
        };
        if !metadata.file_type().is_file() {
            continue;
        }
        let Ok(modified) = metadata.modified() else {
            failed = true;
            continue;
        };
        let stale = SystemTime::now()
            .duration_since(modified)
            .is_ok_and(|elapsed| elapsed >= STALE_TEMPORARY_AGE);
        if !stale {
            continue;
        }
        if let Err(error) = fs::remove_file(&temporary) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!("[storage] failed to remove stale temporary file {temporary:?}: {error}");
                failed = true;
            }
        }
    }
    if failed {
        return;
    }
    if let Ok(mut recent) = RECENT.lock() {
        recent.retain(|(target, at)| target != path && at.elapsed() < STALE_TEMPORARY_AGE);
        if recent.len() == MAX_RECENT_PATHS {
            recent.pop_front();
        }
        recent.push_back((path.to_owned(), Instant::now()));
    }
}

#[cfg(unix)]
fn unsupported_directory_sync(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::Unsupported
        || error
            .raw_os_error()
            .is_some_and(|code| matches!(code, libc::EINVAL | libc::ENOSYS | libc::ENOTSUP))
}

fn sync_parent_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let parent = parent_directory(path);
        let directory = File::open(parent)
            .with_context(|| format!("failed to open parent directory {parent:?} for sync"))?;
        if let Err(error) = directory.sync_all() {
            if !unsupported_directory_sync(&error) {
                return Err(error)
                    .with_context(|| format!("failed to sync parent directory {parent:?}"));
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

/// External files (for example user-selected IOC exports) still use atomic IO.
/// Project settings use their SQLite transaction instead.
pub fn write_file_atomic(path: &Path, data: &[u8]) -> Result<()> {
    write_file_atomic_with(path, data, |file, bytes| file.write_all(bytes))
}

fn write_file_atomic_with(
    path: &Path,
    data: &[u8],
    write: impl FnOnce(&mut File, &[u8]) -> std::io::Result<()>,
) -> Result<()> {
    cleanup_stale_temporary_files(path);
    let temp = temporary_path(path);
    let mut file = create_private_file(&temp)
        .with_context(|| format!("failed to create temporary file {temp:?}"))?;
    let result = (|| -> Result<()> {
        write(&mut file, data)
            .with_context(|| format!("failed to write temporary file {temp:?}"))?;
        file.sync_all()
            .with_context(|| format!("failed to sync temporary file {temp:?}"))?;
        drop(file);
        fs::rename(&temp, path).with_context(|| format!("failed to replace {path:?}"))?;
        sync_parent_directory(path)
    })();
    if result.is_err() {
        if let Err(error) = fs::remove_file(&temp) {
            if error.kind() != std::io::ErrorKind::NotFound {
                eprintln!("[storage] failed to remove temporary file {temp:?}: {error}");
            }
        }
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
