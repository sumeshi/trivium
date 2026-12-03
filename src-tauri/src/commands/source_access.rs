//! Desktop import grants. A native drop grants access only to the data importer.
use parking_lot::Mutex;
use serde::Serialize;
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
};
use tauri::Manager;
use tauri_plugin_fs::FsExt;
use trivium_engine::error::AppError;

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum ImportFailure {
    Source {
        #[serde(rename = "sourceError")]
        message: String,
    },
    Other(String),
}

#[derive(Default)]
pub(crate) struct DroppedSources(Mutex<HashSet<PathBuf>>);

impl DroppedSources {
    pub(crate) fn grant(&self, paths: &[PathBuf]) {
        let files = paths
            .iter()
            .filter(|path| {
                path.extension()
                    .and_then(|s| s.to_str())
                    .is_some_and(|ext| {
                        ["csv", "json", "jsonl", "ndjson"]
                            .iter()
                            .any(|allowed| ext.eq_ignore_ascii_case(allowed))
                    })
            })
            .filter_map(|path| path.canonicalize().ok())
            .filter(|path| path.is_file());
        self.0.lock().extend(files);
    }
}

fn selected_input(path: &str, allowed: impl FnOnce(&Path) -> bool) -> Result<PathBuf, AppError> {
    let path = super::bounded_file::authorized_path(Path::new(path), allowed)
        .map_err(AppError::Message)?;
    if !path.is_file() {
        return Err(AppError::Message("Choose a regular file.".into()));
    }
    Ok(path)
}

pub(super) fn data_path(app: &tauri::AppHandle, path: &str) -> Result<PathBuf, AppError> {
    selected_input(path, |file| {
        app.fs_scope().is_allowed(file) || app.state::<DroppedSources>().0.lock().contains(file)
    })
}

pub(super) fn picker_path(app: &tauri::AppHandle, path: &str) -> Result<String, AppError> {
    selected_input(path, |file| app.fs_scope().is_allowed(file))?
        .into_os_string()
        .into_string()
        .map_err(|_| AppError::Message("The selected path cannot be represented as text.".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drops_grant_only_individual_regular_data_files() {
        let root = std::env::temp_dir().join(format!("trivium-drop-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let file = root.join("events.CSV");
        let sibling = root.join("sibling.csv");
        let ignored = root.join("other.txt");
        let directory = root.join("folder.csv");
        for path in [&file, &sibling, &ignored] {
            std::fs::write(path, "id\n1\n").unwrap();
        }
        std::fs::create_dir(&directory).unwrap();
        let drops = DroppedSources::default();
        drops.grant(&[file.clone(), directory.clone(), ignored.clone()]);
        for (path, allowed) in [
            (&file, true),
            (&sibling, false),
            (&directory, false),
            (&ignored, false),
        ] {
            assert_eq!(
                selected_input(path.to_str().unwrap(), |p| drops.0.lock().contains(p)).is_ok(),
                allowed
            );
        }
        assert!(selected_input(directory.to_str().unwrap(), |_| true).is_err());
        std::fs::remove_dir_all(root).unwrap();
    }
}
