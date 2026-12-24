//! Desktop import grants. Drops and file pickers grant access only to their purpose.
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet, VecDeque},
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
    Rejected {
        #[serde(rename = "rejection")]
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
const MAX_DATA_SELECTIONS: usize = 8;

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

const DATA_EXTENSIONS: &[&str] = &["csv", "json", "jsonl", "ndjson"];

impl PickerKind {
    fn extensions(self) -> &'static [&'static str] {
        match self {
            Self::Data => DATA_EXTENSIONS,
            Self::Theme | Self::Pattern | Self::Preset => &["json"],
            Self::Iocs => &["csv"],
            Self::Wallpaper => &["png", "jpg", "jpeg", "webp"],
        }
    }

    fn accepts(self, path: &Path) -> bool {
        path.extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| {
                self.extensions()
                    .iter()
                    .any(|allowed| extension.eq_ignore_ascii_case(allowed))
            })
    }

    fn dialog(self) -> (&'static str, &'static str, bool) {
        match self {
            Self::Data => (
                "Choose data files",
                "Data files (CSV / JSON / JSONL / NDJSON)",
                true,
            ),
            Self::Theme => ("Choose theme file", "Trivium theme JSON", false),
            Self::Pattern => ("Choose pattern file", "Trivium pattern", false),
            Self::Preset => ("Load preset file", "Trivium preset", false),
            Self::Iocs => ("Import IOC rules", "IOC rules", false),
            Self::Wallpaper => ("Choose background image", "Background image", false),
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

struct PickerSelection {
    kind: PickerKind,
    created_at: Instant,
    files: HashMap<String, PathBuf>,
}

impl PickerSelection {
    fn matches(&self, kind: PickerKind, original: &str, canonical: &Path) -> bool {
        self.kind == kind
            && self
                .files
                .get(original)
                .is_some_and(|path| path == canonical)
    }
}

/// Bound abandoned selections, never the number of files a user can import
/// from one dialog. Data grants survive previews and failed import attempts.
#[derive(Default)]
pub(crate) struct PickerGrants(Mutex<VecDeque<PickerSelection>>);

impl PickerGrants {
    fn prune(grants: &mut VecDeque<PickerSelection>, now: Instant) {
        grants.retain(|grant| {
            !grant.files.is_empty()
                && (grant.kind == PickerKind::Data
                    || now.saturating_duration_since(grant.created_at) < PICK_GRANT_TTL)
        });
    }

    fn replace(
        &self,
        kind: PickerKind,
        entries: impl IntoIterator<Item = (String, PathBuf)>,
        now: Instant,
    ) {
        let files: HashMap<_, _> = entries.into_iter().collect();
        let mut grants = self.0.lock();
        grants.retain_mut(|grant| {
            if grant.kind != kind {
                return true;
            }
            if kind != PickerKind::Data {
                return false;
            }
            grant.files.retain(|path, _| !files.contains_key(path));
            !grant.files.is_empty()
        });
        Self::prune(&mut grants, now);
        if kind == PickerKind::Data
            && grants.iter().filter(|grant| grant.kind == kind).count() >= MAX_DATA_SELECTIONS
        {
            if let Some(index) = grants.iter().position(|grant| grant.kind == kind) {
                grants.remove(index);
            }
        }
        grants.push_back(PickerSelection {
            kind,
            created_at: now,
            files,
        });
    }

    fn allows(&self, kind: PickerKind, original: &str, canonical: &Path, now: Instant) -> bool {
        let mut grants = self.0.lock();
        Self::prune(&mut grants, now);
        grants
            .iter()
            .any(|grant| grant.matches(kind, original, canonical))
    }

    fn take(&self, kind: PickerKind, original: &str, canonical: &Path, now: Instant) -> bool {
        let mut grants = self.0.lock();
        Self::prune(&mut grants, now);
        grants.iter_mut().any(|grant| {
            grant.matches(kind, original, canonical) && grant.files.remove(original).is_some()
        })
    }

    fn forget(&self, kind: PickerKind, original: &str, now: Instant) {
        let mut grants = self.0.lock();
        for grant in grants.iter_mut().filter(|grant| grant.kind == kind) {
            grant.files.remove(original);
        }
        Self::prune(&mut grants, now);
    }
}

pub(super) fn take_picked_file(
    app: &tauri::AppHandle,
    kind: PickerKind,
    original: &str,
    canonical: &Path,
) -> bool {
    app.state::<PickerGrants>()
        .take(kind, original, canonical, Instant::now())
}

#[tauri::command]
pub async fn choose_import_files(
    window: Window,
    grants: tauri::State<'_, PickerGrants>,
    kind: PickerKind,
) -> Result<Option<Vec<String>>, String> {
    let (title, filter, multiple) = kind.dialog();
    let extensions: Vec<String> = kind
        .extensions()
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
        if !kind.accepts(&path) {
            return Err("Choose a supported file type.".into());
        }
        let canonical = path
            .canonicalize()
            .map_err(|_| "Choose an existing file.".to_owned())?;
        if !canonical.is_file() || !kind.accepts(&canonical) {
            return Err("Choose a regular file of the supported type.".into());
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
    if !DATA_EXTENSIONS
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
        app.state::<PickerGrants>()
            .allows(PickerKind::Data, path, file, Instant::now())
            || app.state::<DroppedSources>().allows(path, file)
    })
    .map_err(AppError::InvalidImportSource)
}

pub(super) fn consume_data(app: &tauri::AppHandle, original: &str, canonical: &Path) {
    app.state::<DroppedSources>().consume(original);
    app.state::<PickerGrants>()
        .take(PickerKind::Data, original, canonical, Instant::now());
}

pub(super) fn picker_path(
    app: &tauri::AppHandle,
    path: &str,
    kind: PickerKind,
) -> Result<String, AppError> {
    selected_input(path, |file| take_picked_file(app, kind, path, file))
        .map_err(AppError::Message)?
        .into_os_string()
        .into_string()
        .map_err(|_| AppError::Message("The selected path cannot be represented as text.".into()))
}

#[cfg(test)]
mod tests;
