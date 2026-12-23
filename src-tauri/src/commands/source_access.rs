//! Desktop import grants. A native drop grants access only to the data importer.
use parking_lot::Mutex;
use serde::Serialize;
use std::{
    collections::{HashSet, VecDeque},
    path::{Path, PathBuf},
};
use tauri::{DragDropEvent, Emitter, Manager, Window};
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

const MAX_DROPPED_SOURCES: usize = 256;

#[derive(Default)]
struct DroppedSourceGrants {
    paths: HashSet<PathBuf>,
    order: VecDeque<PathBuf>,
}

impl DroppedSourceGrants {
    fn grant(&mut self, paths: impl IntoIterator<Item = PathBuf>) {
        for path in paths {
            if self.paths.insert(path.clone()) {
                self.order.push_back(path);
                while self.paths.len() > MAX_DROPPED_SOURCES {
                    let Some(oldest) = self.order.pop_front() else {
                        break;
                    };
                    self.paths.remove(&oldest);
                }
            }
        }
    }

    fn contains(&self, path: &Path) -> bool {
        self.paths.contains(path)
    }

    fn consume(&mut self, path: &Path) {
        if self.paths.remove(path) {
            self.order.retain(|granted| granted != path);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.paths.len()
    }
}

#[derive(Default)]
pub(crate) struct DroppedSources(Mutex<DroppedSourceGrants>);

impl DroppedSources {
    fn allows(&self, path: &Path) -> bool {
        self.0.lock().contains(path)
    }

    fn consume(&self, path: &Path) {
        self.0.lock().consume(path);
    }
}

#[derive(Clone, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum FileDropEvent {
    Enter { supported: usize, ignored: usize },
    Over,
    Drop { paths: Vec<String>, ignored: usize },
    Leave,
}

fn eligible_drop_file(path: &Path) -> Option<(String, PathBuf)> {
    let extension = path.extension()?.to_str()?;
    if !["csv", "json", "jsonl", "ndjson"]
        .iter()
        .any(|allowed| extension.eq_ignore_ascii_case(allowed))
    {
        return None;
    }
    let original = path.to_str()?;
    let canonical = path.canonicalize().ok()?;
    canonical
        .is_file()
        .then(|| (original.to_owned(), canonical))
}

fn classify_dragged_files(paths: &[PathBuf]) -> (Vec<(String, PathBuf)>, usize) {
    let mut seen = HashSet::new();
    let mut files = Vec::new();
    let mut ignored = 0;
    for path in paths {
        if !seen.insert(path.as_os_str()) {
            continue;
        }
        if files.len() >= MAX_DROPPED_SOURCES {
            ignored += 1;
            continue;
        }
        match eligible_drop_file(path) {
            Some(file) => files.push(file),
            None => ignored += 1,
        }
    }
    (files, ignored)
}

impl DroppedSources {
    fn event(&self, event: &DragDropEvent) -> Option<FileDropEvent> {
        Some(match event {
            DragDropEvent::Enter { paths, .. } => {
                let (files, ignored) = classify_dragged_files(paths);
                FileDropEvent::Enter {
                    supported: files.len(),
                    ignored,
                }
            }
            DragDropEvent::Drop { paths, .. } => {
                let (files, ignored) = classify_dragged_files(paths);
                let (paths, canonical): (Vec<_>, Vec<_>) = files.into_iter().unzip();
                self.0.lock().grant(canonical);
                FileDropEvent::Drop { paths, ignored }
            }
            DragDropEvent::Over { .. } => FileDropEvent::Over,
            DragDropEvent::Leave => FileDropEvent::Leave,
            _ => return None,
        })
    }
}

pub(crate) fn dispatch_file_drop(window: &Window, event: &DragDropEvent) {
    if let Some(payload) = window.state::<DroppedSources>().event(event) {
        let _ = window.emit_to(window.label(), "trivium:file-drop", payload);
    }
}

fn selected_input(path: &str, allowed: impl FnOnce(&Path) -> bool) -> Result<PathBuf, String> {
    let path = super::bounded_file::authorized_path(Path::new(path), allowed)?;
    if !path.is_file() {
        return Err("Choose a regular file.".into());
    }
    Ok(path)
}

pub(super) fn data_path(app: &tauri::AppHandle, path: &str) -> Result<PathBuf, AppError> {
    selected_input(path, |file| {
        app.fs_scope().is_allowed(file) || app.state::<DroppedSources>().allows(file)
    })
    .map_err(AppError::InvalidImportSource)
}

pub(super) fn consume_drop(app: &tauri::AppHandle, path: &Path) {
    app.state::<DroppedSources>().consume(path);
}

pub(super) fn picker_path(app: &tauri::AppHandle, path: &str) -> Result<String, AppError> {
    selected_input(path, |file| app.fs_scope().is_allowed(file))
        .map_err(AppError::Message)?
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
        let dotfile = root.join(".csv");
        let removed = root.join("removed.csv");
        for path in [&file, &sibling, &ignored, &dotfile, &removed] {
            std::fs::write(path, "id\n1\n").unwrap();
        }
        std::fs::create_dir(&directory).unwrap();
        let drops = DroppedSources::default();
        let paths = vec![
            file.clone(),
            directory.clone(),
            ignored.clone(),
            dotfile.clone(),
            removed.clone(),
            file.clone(),
        ];
        let position = tauri::PhysicalPosition::new(0., 0.);
        let hover = drops.event(&DragDropEvent::Enter {
            paths: paths.clone(),
            position,
        });
        assert_eq!(
            serde_json::to_value(hover).unwrap(),
            serde_json::json!({ "type": "enter", "supported": 2, "ignored": 3 })
        );
        assert!(
            drops.0.lock().paths.is_empty(),
            "Hover must not grant access"
        );
        std::fs::remove_file(&removed).unwrap();
        let drop = drops.event(&DragDropEvent::Drop { paths, position });
        assert_eq!(
            serde_json::to_value(drop).unwrap(),
            serde_json::json!({ "type": "drop", "paths": [file], "ignored": 4 })
        );
        for (path, allowed) in [
            (&file, true),
            (&sibling, false),
            (&directory, false),
            (&ignored, false),
            (&dotfile, false),
        ] {
            assert_eq!(
                selected_input(path.to_str().unwrap(), |p| drops.allows(p)).is_ok(),
                allowed
            );
        }
        assert!(selected_input(directory.to_str().unwrap(), |_| true).is_err());
        let canonical = file.canonicalize().unwrap();
        drops.consume(&canonical);
        assert!(!drops.allows(&canonical));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn grants_are_bounded_and_consumed_after_success() {
        let mut grants = DroppedSourceGrants::default();
        let paths: Vec<_> = (0..=MAX_DROPPED_SOURCES + 1)
            .map(|index| PathBuf::from(format!("/synthetic/{index}.csv")))
            .collect();
        grants.grant(paths.clone());
        assert_eq!(grants.len(), MAX_DROPPED_SOURCES);
        assert!(!grants.contains(&paths[0]));
        assert!(!grants.contains(&paths[1]));
        assert!(grants.contains(&paths[2]));
        assert!(grants.contains(paths.last().unwrap()));
        grants.consume(paths.last().unwrap());
        assert!(!grants.contains(paths.last().unwrap()));
        assert_eq!(grants.len(), MAX_DROPPED_SOURCES - 1);
    }
}
