//! Desktop import grants. Drops and file pickers grant access only to their purpose.
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tauri::{DragDropEvent, Emitter, Manager, Window};
use tauri_plugin_dialog::DialogExt;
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

const PICK_GRANT_TTL: Duration = Duration::from_secs(30 * 60);
const MAX_PICK_GRANTS: usize = 512;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub(crate) enum PickerKind {
    Data,
    Theme,
    Pattern,
    Preset,
    Iocs,
    Wallpaper,
}

impl PickerKind {
    fn dialog(self) -> (&'static str, &'static str, &'static [&'static str], bool) {
        match self {
            Self::Data => (
                "Choose data files",
                "Data files (CSV / JSON / JSONL / NDJSON)",
                &["csv", "json", "jsonl", "ndjson"],
                true,
            ),
            Self::Theme => ("Choose theme file", "Trivium theme JSON", &["json"], false),
            Self::Pattern => ("Choose pattern file", "Trivium pattern", &["json"], false),
            Self::Preset => ("Load preset file", "Trivium preset", &["json"], false),
            Self::Iocs => ("Import IOC rules", "IOC rules", &["csv"], false),
            Self::Wallpaper => (
                "Choose background image",
                "Background image",
                &["png", "jpg", "jpeg", "webp"],
                false,
            ),
        }
    }
}

fn case_variants(extension: &str) -> Vec<String> {
    let mut variants = vec![String::new()];
    for letter in extension.to_ascii_lowercase().chars() {
        if letter.is_ascii_alphabetic() {
            let upper = letter.to_ascii_uppercase();
            variants = variants
                .into_iter()
                .flat_map(|prefix| {
                    let mut lower = prefix.clone();
                    lower.push(letter);
                    let mut upper_text = prefix;
                    upper_text.push(upper);
                    [lower, upper_text]
                })
                .collect();
        } else {
            for variant in &mut variants {
                variant.push(letter);
            }
        }
    }
    variants
}

struct PickGrant {
    original: String,
    created_at: Instant,
}

/// Grants are keyed by canonical path and operation purpose. Single-use kinds
/// are consumed on their first import attempt; data selections stay available
/// for preview and retry until a successful import, explicit forget, or expiry.
#[derive(Default)]
pub(crate) struct PickerGrants(Mutex<HashMap<(PickerKind, PathBuf), PickGrant>>);

impl PickerGrants {
    fn prune(grants: &mut HashMap<(PickerKind, PathBuf), PickGrant>, now: Instant) {
        grants.retain(|_, grant| now.saturating_duration_since(grant.created_at) < PICK_GRANT_TTL);
    }

    fn replace(
        &self,
        kind: PickerKind,
        entries: impl IntoIterator<Item = (String, PathBuf)>,
        now: Instant,
    ) {
        let mut grants = self.0.lock();
        Self::prune(&mut grants, now);
        // A multi-file data selection is accumulated by the native dialog; later
        // operations replace their earlier single-path selection. Expiry and
        // explicit forget still bound abandoned data grants.
        if kind != PickerKind::Data {
            grants.retain(|(existing, _), _| *existing != kind);
        }
        for (original, canonical) in entries {
            while grants.len() >= MAX_PICK_GRANTS {
                let Some(oldest) = grants
                    .iter()
                    .min_by_key(|(_, grant)| grant.created_at)
                    .map(|(key, _)| key.clone())
                else {
                    break;
                };
                grants.remove(&oldest);
            }
            grants.insert(
                (kind, canonical),
                PickGrant {
                    original,
                    created_at: now,
                },
            );
        }
    }

    fn allows(&self, kind: PickerKind, canonical: &Path, now: Instant) -> bool {
        let mut grants = self.0.lock();
        Self::prune(&mut grants, now);
        grants.contains_key(&(kind, canonical.to_owned()))
    }

    fn take(&self, kind: PickerKind, canonical: &Path, now: Instant) -> bool {
        let mut grants = self.0.lock();
        Self::prune(&mut grants, now);
        grants.remove(&(kind, canonical.to_owned())).is_some()
    }

    fn forget(&self, kind: PickerKind, original: &str, now: Instant) {
        let mut grants = self.0.lock();
        Self::prune(&mut grants, now);
        grants.retain(|(existing, _), grant| *existing != kind || grant.original != original);
    }
}

fn allows_picked_file(app: &tauri::AppHandle, kind: PickerKind, canonical: &Path) -> bool {
    app.state::<PickerGrants>()
        .allows(kind, canonical, Instant::now())
}

pub(super) fn take_picked_file(app: &tauri::AppHandle, kind: PickerKind, canonical: &Path) -> bool {
    app.state::<PickerGrants>()
        .take(kind, canonical, Instant::now())
}

#[tauri::command]
pub async fn choose_import_files(
    window: Window,
    grants: tauri::State<'_, PickerGrants>,
    kind: PickerKind,
) -> Result<Option<Vec<String>>, String> {
    let (title, filter, extensions, multiple) = kind.dialog();
    let extensions: Vec<String> = extensions
        .iter()
        .flat_map(|extension| case_variants(extension))
        .collect();
    let extension_refs: Vec<&str> = extensions.iter().map(String::as_str).collect();
    let dialog = window
        .dialog()
        .file()
        .set_parent(&window)
        .set_title(title)
        .add_filter(filter, &extension_refs);
    let (send, mut receive) = tauri::async_runtime::channel(1);
    if multiple {
        dialog.pick_files(move |paths| {
            let _ = send.try_send(paths);
        });
    } else {
        dialog.pick_file(move |path| {
            let _ = send.try_send(path.map(|path| vec![path]));
        });
    }
    let Some(selected) = receive
        .recv()
        .await
        .ok_or_else(|| "The file picker closed unexpectedly.".to_owned())?
    else {
        return Ok(None);
    };
    let mut entries = Vec::with_capacity(selected.len());
    let mut paths = Vec::with_capacity(selected.len());
    for selected_path in selected {
        let path = selected_path
            .simplified()
            .into_path()
            .map_err(|_| "Choose a local file.".to_owned())?;
        let canonical = path
            .canonicalize()
            .map_err(|_| "Choose an existing file.".to_owned())?;
        if !canonical.is_file() {
            return Err("Choose a regular file.".into());
        }
        let original = path
            .to_str()
            .map(str::to_owned)
            .ok_or_else(|| "Choose a UTF-8 file path.".to_owned())?;
        entries.push((original.clone(), canonical));
        paths.push(original);
    }
    if paths.is_empty() {
        return Ok(None);
    }
    grants.replace(kind, entries, Instant::now());
    Ok(Some(paths))
}

#[tauri::command]
pub fn forget_import_file(
    grants: tauri::State<'_, PickerGrants>,
    kind: PickerKind,
    path: String,
) -> Result<(), String> {
    grants.forget(kind, &path, Instant::now());
    Ok(())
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
        allows_picked_file(app, PickerKind::Data, file)
            || app.state::<DroppedSources>().allows(path, file)
    })
    .map_err(AppError::InvalidImportSource)
}

pub(super) fn consume_data(app: &tauri::AppHandle, original: &str, canonical: &Path) {
    app.state::<DroppedSources>().consume(original);
    app.state::<PickerGrants>()
        .take(PickerKind::Data, canonical, Instant::now());
}

pub(super) fn picker_path(
    app: &tauri::AppHandle,
    path: &str,
    kind: PickerKind,
) -> Result<String, AppError> {
    selected_input(path, |file| take_picked_file(app, kind, file))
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

    #[test]
    fn picker_grants_are_purpose_scoped_consumed_replaced_and_expiring() {
        let root = std::env::temp_dir().join(format!("trivium-picker-{}", Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let first = root.join("first.json");
        let second = root.join("second.csv");
        std::fs::write(&first, "{}").unwrap();
        std::fs::write(&second, "a\n1\n").unwrap();
        let first_canonical = first.canonicalize().unwrap();
        let second_canonical = second.canonicalize().unwrap();
        let first_text = first.to_str().unwrap().to_owned();
        let second_text = second.to_str().unwrap().to_owned();
        let grants = PickerGrants::default();
        let now = Instant::now();

        grants.replace(
            PickerKind::Theme,
            [(first_text.clone(), first_canonical.clone())],
            now,
        );
        assert!(grants.allows(PickerKind::Theme, &first_canonical, now));
        assert!(!grants.allows(PickerKind::Pattern, &first_canonical, now));
        assert!(!grants.allows(PickerKind::Wallpaper, &first_canonical, now));
        assert!(!grants.allows(PickerKind::Data, &first_canonical, now));
        assert!(grants.take(PickerKind::Theme, &first_canonical, now));
        assert!(!grants.allows(PickerKind::Theme, &first_canonical, now));

        grants.replace(
            PickerKind::Theme,
            [(first_text.clone(), first_canonical.clone())],
            now,
        );
        grants.replace(
            PickerKind::Theme,
            [(second_text.clone(), second_canonical.clone())],
            now,
        );
        assert!(!grants.allows(PickerKind::Theme, &first_canonical, now));
        assert!(grants.allows(PickerKind::Theme, &second_canonical, now));
        grants.forget(PickerKind::Theme, &second_text, now);
        assert!(!grants.allows(PickerKind::Theme, &second_canonical, now));

        grants.replace(
            PickerKind::Data,
            [(first_text.clone(), first_canonical.clone())],
            now,
        );
        grants.replace(
            PickerKind::Data,
            [(second_text.clone(), second_canonical.clone())],
            now,
        );
        assert!(grants.allows(PickerKind::Data, &first_canonical, now));
        assert!(grants.allows(PickerKind::Data, &second_canonical, now));
        assert!(grants.take(PickerKind::Data, &first_canonical, now));
        assert!(!grants.allows(PickerKind::Data, &first_canonical, now));
        assert!(grants.allows(PickerKind::Data, &second_canonical, now));

        grants.replace(
            PickerKind::Preset,
            [(second_text.clone(), second_canonical.clone())],
            now,
        );
        assert!(grants.allows(
            PickerKind::Preset,
            &second_canonical,
            now + PICK_GRANT_TTL - Duration::from_millis(1)
        ));
        assert!(!grants.allows(PickerKind::Preset, &second_canonical, now + PICK_GRANT_TTL));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn picker_filters_cover_mixed_case_spellings() {
        let variants = case_variants("json");
        assert_eq!(variants.len(), 16);
        assert!(variants.contains(&"JSON".to_owned()));
        assert!(variants.contains(&"JsOn".to_owned()));
        assert!(variants
            .iter()
            .all(|variant| variant.eq_ignore_ascii_case("json")));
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
