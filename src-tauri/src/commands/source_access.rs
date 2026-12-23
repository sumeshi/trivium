//! Desktop import grants. A native drop grants access only to the data importer.
use parking_lot::Mutex;
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};
use tauri::{DragDropEvent, Emitter, Manager, Window};
use tauri_plugin_fs::FsExt;
use trivium_engine::error::AppError;
use uuid::Uuid;

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum ImportFailure {
    Source {
        #[serde(rename = "sourceError")]
        message: String,
    },
    Other(String),
}

struct DropBatch {
    id: Uuid,
    files: HashMap<String, PathBuf>,
}

#[derive(Default)]
struct DropGrants {
    offered: Option<DropBatch>,
    selected: Option<DropBatch>,
    previous: Option<DropBatch>,
}

#[derive(Default)]
pub(crate) struct DroppedSources(Mutex<DropGrants>);

impl DroppedSources {
    // A blocked drop must not revoke an import that may still be retried.
    fn decide(&self, batch: Uuid, accept: bool, retain: Option<Uuid>) -> bool {
        let mut grants = self.0.lock();
        let is_draft = |draft: &DropBatch| Some(draft.id) == retain;
        if let Some(offer) = grants.offered.take_if(|offer| offer.id == batch) {
            if accept {
                // Only the visible draft can be restored if the UI withdraws its approval.
                grants.previous = grants
                    .selected
                    .replace(offer)
                    .filter(is_draft)
                    .or_else(|| grants.previous.take().filter(is_draft));
                return true;
            }
        } else if !accept {
            if grants
                .selected
                .take_if(|selected| selected.id == batch)
                .is_some()
            {
                grants.selected = grants.previous.take().filter(is_draft);
            } else {
                grants.previous.take_if(|prior| prior.id == batch);
            }
        }
        false
    }

    fn allows(&self, original: &str, canonical: &Path) -> bool {
        self.0
            .lock()
            .selected
            .as_ref()
            .and_then(|batch| batch.files.get(original))
            .is_some_and(|path| path == canonical)
    }

    fn consume(&self, original: &str) {
        let mut grants = self.0.lock();
        grants.selected.take_if(|batch| {
            batch.files.remove(original);
            batch.files.is_empty()
        });
    }
}

#[tauri::command]
pub fn resolve_file_drop(
    drops: tauri::State<'_, DroppedSources>,
    batch: Uuid,
    accept: bool,
    retain: Option<Uuid>,
) -> bool {
    drops.decide(batch, accept, retain)
}

#[derive(Clone, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum FileDropEvent {
    Enter {
        supported: usize,
        ignored: usize,
    },
    Over,
    Drop {
        batch: Uuid,
        paths: Vec<String>,
        ignored: usize,
    },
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
    let files: Vec<_> = paths
        .iter()
        .filter(|path| seen.insert(path.as_os_str()))
        .filter_map(|path| eligible_drop_file(path))
        .collect();
    let ignored = seen.len() - files.len();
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
                let paths = files.iter().map(|(path, _)| path.clone()).collect();
                let batch = Uuid::new_v4();
                if !files.is_empty() {
                    self.0.lock().offered = Some(DropBatch {
                        id: batch,
                        files: files.into_iter().collect(),
                    });
                }
                FileDropEvent::Drop {
                    batch,
                    paths,
                    ignored,
                }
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
        app.fs_scope().is_allowed(file) || app.state::<DroppedSources>().allows(path, file)
    })
    .map_err(AppError::InvalidImportSource)
}

pub(super) fn consume_drop(app: &tauri::AppHandle, path: &str) {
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
            drops.0.lock().offered.is_none(),
            "Hover must not grant access"
        );
        std::fs::remove_file(&removed).unwrap();
        let drop = drops.event(&DragDropEvent::Drop { paths, position });
        let Some(FileDropEvent::Drop { batch, .. }) = drop else {
            panic!("missing drop");
        };
        assert_eq!(
            serde_json::to_value(drop).unwrap(),
            serde_json::json!({ "type": "drop", "batch":batch, "paths": [file], "ignored": 4 })
        );
        let canonical = file.canonicalize().unwrap();
        let original = file.to_str().unwrap();
        assert!(!drops.allows(original, &canonical));
        assert!(drops.decide(batch, true, None));
        for (path, allowed) in [
            (&file, true),
            (&sibling, false),
            (&directory, false),
            (&ignored, false),
            (&dotfile, false),
        ] {
            assert_eq!(
                selected_input(path.to_str().unwrap(), |p| drops
                    .allows(path.to_str().unwrap(), p))
                .is_ok(),
                allowed
            );
        }
        assert!(selected_input(directory.to_str().unwrap(), |_| true).is_err());
        let target = sibling.canonicalize().unwrap();
        let other = sibling.to_str().unwrap();
        assert!(!drops.allows(original, &target));

        let offer = |paths| {
            let Some(FileDropEvent::Drop { batch, .. }) =
                drops.event(&DragDropEvent::Drop { paths, position })
            else {
                panic!("missing drop");
            };
            batch
        };
        drops.decide(offer(vec![sibling.clone()]), false, None);
        assert!(
            drops.allows(original, &canonical),
            "blocked drops preserve retries"
        );
        assert!(!drops.allows(other, &target));
        let interrupted = offer(vec![sibling.clone()]);
        assert!(drops.decide(interrupted, true, Some(batch)));
        assert!(!drops.allows(original, &canonical));
        drops.decide(interrupted, false, Some(batch));
        assert!(drops.allows(original, &canonical));
        assert!(!drops.allows(other, &target));
        let stale = offer(vec![file.clone()]);
        let replacement = offer(vec![sibling.clone()]);
        assert!(!drops.decide(stale, true, Some(batch)));
        assert!(drops.decide(replacement, true, Some(batch)));
        assert!(!drops.allows(original, &canonical));
        drops.decide(batch, false, None);
        assert!(
            drops.allows(other, &target),
            "a stale release cannot revoke a newer drop"
        );
        drops.decide(replacement, false, None);
        assert!(
            !drops.allows(other, &target),
            "file picker replaces the drop"
        );

        drops.decide(offer(vec![file.clone(), sibling.clone()]), true, None);
        drops.consume(original);
        assert!(!drops.allows(original, &canonical));
        assert!(
            drops.allows(other, &target),
            "unprocessed files stay available for retry"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}
