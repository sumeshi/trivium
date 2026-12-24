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
}

#[derive(Default)]
pub(crate) struct DroppedSources(Mutex<DropGrants>);

impl DroppedSources {
    // A blocked drop must not revoke an import that may still be retried.
    fn decide(&self, batch: Uuid, accept: bool) -> bool {
        let mut grants = self.0.lock();
        if let Some(offer) = grants.offered.take_if(|offer| offer.id == batch) {
            if accept {
                grants.selected = Some(offer);
                return true;
            }
        } else if !accept {
            grants.selected.take_if(|selected| selected.id == batch);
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
) -> bool {
    drops.decide(batch, accept)
}

#[derive(Clone, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum FileDropEvent {
    Enter {
        supported: usize,
        ignored: usize,
        #[serde(rename = "nonUtf8")]
        non_utf8: usize,
    },
    Over,
    Drop {
        batch: Uuid,
        paths: Vec<String>,
        ignored: usize,
        #[serde(rename = "nonUtf8")]
        non_utf8: usize,
    },
    Leave,
}

enum DropCandidate {
    Eligible(String, PathBuf),
    Ignored,
    UnsupportedEncoding,
}

struct ClassifiedDrop {
    files: Vec<(String, PathBuf)>,
    ignored: usize,
    non_utf8: usize,
}

fn classify_drop_file(path: &Path) -> DropCandidate {
    let Some(original) = path.to_str() else {
        return DropCandidate::UnsupportedEncoding;
    };
    let Some(extension) = path.extension().and_then(|extension| extension.to_str()) else {
        return DropCandidate::Ignored;
    };
    if !["csv", "json", "jsonl", "ndjson"]
        .iter()
        .any(|allowed| extension.eq_ignore_ascii_case(allowed))
    {
        return DropCandidate::Ignored;
    }
    let Some(canonical) = path.canonicalize().ok() else {
        return DropCandidate::Ignored;
    };
    if !canonical.is_file() {
        return DropCandidate::Ignored;
    }
    DropCandidate::Eligible(original.to_owned(), canonical)
}

fn classify_dragged_files(paths: &[PathBuf]) -> ClassifiedDrop {
    let mut seen = HashSet::new();
    let mut result = ClassifiedDrop {
        files: Vec::new(),
        ignored: 0,
        non_utf8: 0,
    };
    for path in paths {
        if !seen.insert(path.as_os_str()) {
            continue;
        }
        match classify_drop_file(path) {
            DropCandidate::Eligible(original, canonical) => {
                result.files.push((original, canonical))
            }
            DropCandidate::Ignored => result.ignored += 1,
            DropCandidate::UnsupportedEncoding => result.non_utf8 += 1,
        }
    }
    result
}

impl DroppedSources {
    fn event(&self, event: &DragDropEvent) -> Option<FileDropEvent> {
        Some(match event {
            DragDropEvent::Enter { paths, .. } => {
                let ClassifiedDrop {
                    files,
                    ignored,
                    non_utf8,
                } = classify_dragged_files(paths);
                FileDropEvent::Enter {
                    supported: files.len(),
                    ignored,
                    non_utf8,
                }
            }
            DragDropEvent::Drop { paths, .. } => {
                let ClassifiedDrop {
                    files,
                    ignored,
                    non_utf8,
                } = classify_dragged_files(paths);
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
                    non_utf8,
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
            serde_json::json!({ "type": "enter", "supported": 2, "ignored": 3, "nonUtf8": 0 })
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
            serde_json::json!({ "type": "drop", "batch": batch, "paths": [file], "ignored": 4, "nonUtf8": 0 })
        );
        let canonical = file.canonicalize().unwrap();
        let original = file.to_str().unwrap();
        assert!(!drops.allows(original, &canonical));
        assert!(drops.decide(batch, true));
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
        drops.decide(offer(vec![sibling.clone()]), false);
        assert!(
            drops.allows(original, &canonical),
            "blocked drops preserve retries"
        );
        assert!(!drops.allows(other, &target));
        let stale = offer(vec![file.clone()]);
        let replacement = offer(vec![sibling.clone()]);
        assert!(!drops.decide(stale, true));
        assert!(drops.decide(replacement, true));
        assert!(!drops.allows(original, &canonical));
        drops.decide(batch, false);
        assert!(
            drops.allows(other, &target),
            "a stale release cannot revoke a newer drop"
        );
        drops.decide(replacement, false);
        assert!(
            !drops.allows(other, &target),
            "file picker replaces the drop"
        );

        drops.decide(offer(vec![file.clone(), sibling.clone()]), true);
        drops.consume(original);
        assert!(!drops.allows(original, &canonical));
        assert!(
            drops.allows(other, &target),
            "unprocessed files stay available for retry"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_dropped_paths_are_reported_instead_of_counted_as_unsupported() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let root =
            std::env::temp_dir().join(format!("trivium-drop-encoding-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let valid = root.join("valid.csv");
        std::fs::write(&valid, "id\n1\n").unwrap();
        let invalid = root.join(OsString::from_vec(b"bad-\xff.csv".to_vec()));
        std::fs::write(&invalid, "id\n2\n").unwrap();
        let drops = DroppedSources::default();
        let position = tauri::PhysicalPosition::new(0., 0.);
        let hover = drops.event(&DragDropEvent::Enter {
            paths: vec![valid.clone(), invalid.clone()],
            position,
        });
        assert_eq!(
            serde_json::to_value(hover).unwrap(),
            serde_json::json!({
                "type": "enter",
                "supported": 1,
                "ignored": 0,
                "nonUtf8": 1
            })
        );
        let drop = drops.event(&DragDropEvent::Drop {
            paths: vec![valid.clone(), invalid],
            position,
        });
        let Some(FileDropEvent::Drop {
            batch,
            paths,
            ignored,
            non_utf8,
        }) = drop
        else {
            panic!("missing drop");
        };
        assert_eq!(paths, vec![valid.to_str().unwrap().to_owned()]);
        assert_eq!((ignored, non_utf8), (0, 1));
        assert!(drops
            .0
            .lock()
            .offered
            .as_ref()
            .is_some_and(|offer| { offer.id == batch && offer.files.len() == 1 }));
        std::fs::remove_dir_all(root).unwrap();
    }
}
