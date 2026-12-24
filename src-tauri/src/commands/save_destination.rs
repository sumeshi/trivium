//! A picker or drop grant permits reading. Only a native Save selection
//! authorizes publishing one output, for the selected operation and project.
//! Parked approvals retain only path identity metadata and expire when unused.
use std::{
    collections::VecDeque,
    path::Path,
    time::{Duration, Instant},
};

use parking_lot::Mutex;
use serde::Deserialize;
use tauri::{State, Window};
use tauri_plugin_dialog::DialogExt;
use trivium_engine::{
    export::SelectedOutput,
    limits::{MAX_FORMAT_BYTES, MAX_THEME_BYTES},
};
use uuid::Uuid;

use crate::state::AppState;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum SaveKind {
    Project,
    ImportReport,
    Iocs,
    Preset,
    Theme,
    Pattern,
}

impl SaveKind {
    fn dialog(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::Project => ("Export CSV", "CSV with flags", "csv"),
            Self::ImportReport => ("Export import report", "Trivium import report", "jsonl"),
            Self::Iocs => ("Export IOC rules", "IOC rules", "csv"),
            Self::Preset => ("Save preset", "Trivium preset", "json"),
            Self::Theme => ("Export theme", "Trivium theme JSON", "json"),
            Self::Pattern => ("Export pattern", "Trivium pattern", "json"),
        }
    }
    fn is_definition(self) -> bool {
        matches!(self, Self::Theme | Self::Pattern)
    }
}

const APPROVAL_TTL: Duration = Duration::from_secs(10 * 60);
const MAX_APPROVALS: usize = 32;

struct Approval {
    kind: SaveKind,
    project: Option<Uuid>,
    path: String,
    selection: SelectedOutput,
    created_at: Instant,
}

impl Approval {
    fn matches(&self, kind: SaveKind, project: Option<Uuid>, path: &str) -> bool {
        self.kind == kind && self.project == project && self.path == path
    }
}

#[derive(Default)]
pub(crate) struct SaveDestinations {
    picker: tauri::async_runtime::Mutex<()>,
    approvals: Mutex<VecDeque<Approval>>,
}

impl SaveDestinations {
    fn prune(approvals: &mut VecDeque<Approval>, now: Instant) {
        approvals.retain(|grant| now.saturating_duration_since(grant.created_at) < APPROVAL_TTL);
    }

    fn remember(&self, approval: Approval) {
        self.remember_at(approval, Instant::now());
    }

    fn remember_at(&self, approval: Approval, now: Instant) {
        let mut approvals = self.approvals.lock();
        Self::prune(&mut approvals, now);
        // Abandoned dialogs (for example, a case closed while picking) do not
        // accumulate. A new choice for that same path supersedes its old grant.
        approvals.retain(|old| !old.matches(approval.kind, approval.project, &approval.path));
        while approvals.len() >= MAX_APPROVALS {
            approvals.pop_front();
        }
        approvals.push_back(approval);
    }

    pub(super) fn take(
        &self,
        kind: SaveKind,
        project: Option<Uuid>,
        path: &str,
    ) -> Result<SelectedOutput, String> {
        self.take_at(kind, project, path, Instant::now())
    }

    fn take_at(
        &self,
        kind: SaveKind,
        project: Option<Uuid>,
        path: &str,
        now: Instant,
    ) -> Result<SelectedOutput, String> {
        let mut approvals = self.approvals.lock();
        Self::prune(&mut approvals, now);
        let chosen = approvals
            .iter()
            .position(|grant| grant.matches(kind, project, path));
        chosen
            .and_then(|index| approvals.remove(index))
            .map(|grant| grant.selection)
            .ok_or_else(|| "Choose the output file in the Save dialog first.".to_owned())
    }

    fn forget(&self, kind: SaveKind, project: Option<Uuid>, path: &str) {
        self.forget_at(kind, project, path, Instant::now());
    }

    fn forget_at(&self, kind: SaveKind, project: Option<Uuid>, path: &str, now: Instant) {
        let mut approvals = self.approvals.lock();
        Self::prune(&mut approvals, now);
        approvals.retain(|grant| !grant.matches(kind, project, path));
    }
}

fn is_windows_reserved_name(name: &str) -> bool {
    let base = name.split('.').next().unwrap_or(name).trim_end_matches(' ');
    let upper = base.to_ascii_uppercase();
    matches!(upper.as_str(), "CON" | "PRN" | "AUX" | "NUL")
        || ["COM", "LPT"].iter().any(|prefix| {
            upper.strip_prefix(prefix).is_some_and(|suffix| {
                suffix.len() == 1 && matches!(suffix.as_bytes()[0], b'1'..=b'9')
            })
        })
}

fn default_name(name: &str, extension: &str) -> String {
    let fallback = || format!("trivium-export.{extension}");
    if name.is_empty()
        || name.len() > 255
        || matches!(name, "." | "..")
        || name
            .chars()
            .any(|character| character.is_control() || matches!(character, '/' | '\\'))
    {
        return fallback();
    }
    let sanitized: String = name
        .chars()
        .map(|character| {
            if matches!(character, '<' | '>' | ':' | '"' | '|' | '?' | '*') {
                '_'
            } else {
                character
            }
        })
        .collect();
    let trimmed = sanitized.trim_end_matches(|character| matches!(character, ' ' | '.'));
    if trimmed.is_empty() || trimmed.len() > 255 || is_windows_reserved_name(trimmed) {
        return fallback();
    }
    trimmed.to_owned()
}

fn validate_output_path(kind: SaveKind, path: &Path) -> Result<String, String> {
    if !path.is_absolute() || path.file_name().is_none() {
        return Err("Choose an absolute output file path.".into());
    }
    let destination = path
        .to_str()
        .ok_or_else(|| "Choose a UTF-8 output path.".to_owned())?;
    // Keep exported project files eligible for the native data drop grant.
    if kind == SaveKind::Project
        && !path
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| extension.eq_ignore_ascii_case("csv"))
    {
        return Err("Choose a filename with a .csv extension to export these rows.".into());
    }
    Ok(destination.to_owned())
}

#[tauri::command]
pub async fn choose_save_destination(
    window: Window,
    state: State<'_, AppState>,
    kind: SaveKind,
    suggested_name: String,
    project_id: Option<Uuid>,
) -> Result<Option<String>, String> {
    if kind.is_definition() != project_id.is_none() {
        return Err("Invalid project for this export.".into());
    }
    let _picker = state
        .save_destinations
        .picker
        .try_lock()
        .map_err(|_| "Another Save dialog is open.".to_owned())?;
    let (title, filter, extension) = kind.dialog();
    let (send, mut receive) = tauri::async_runtime::channel(1);
    window
        .dialog()
        .file()
        .set_parent(&window)
        .set_title(title)
        .set_file_name(default_name(&suggested_name, extension))
        .add_filter(filter, &[extension])
        .save_file(move |path| {
            let _ = send.try_send(path);
        });
    let Some(selected) = receive
        .recv()
        .await
        .ok_or("The Save dialog closed unexpectedly.")?
    else {
        return Ok(None);
    };
    let path = selected
        .simplified()
        .into_path()
        .map_err(|_| "Choose a local output file.")?;
    let destination = validate_output_path(kind, &path)?;
    let selection = SelectedOutput::capture(&path)
        .map_err(|error| format!("Could not inspect the selected output file: {error}"))?;
    state.save_destinations.remember(Approval {
        kind,
        project: project_id,
        path: destination.clone(),
        selection,
        created_at: Instant::now(),
    });
    Ok(Some(destination))
}

#[tauri::command]
pub fn forget_save_destination(
    state: State<'_, AppState>,
    kind: SaveKind,
    project_id: Option<Uuid>,
    destination: String,
) -> Result<(), String> {
    if kind.is_definition() != project_id.is_none() {
        return Err("Invalid project for this export.".into());
    }
    state
        .save_destinations
        .forget(kind, project_id, &destination);
    Ok(())
}

fn validate_definition_export(kind: SaveKind, contents: &str) -> Result<(), String> {
    let limit = match kind {
        SaveKind::Theme => MAX_THEME_BYTES,
        SaveKind::Pattern => MAX_FORMAT_BYTES,
        _ => return Err("Choose a theme or pattern to export.".into()),
    };
    if contents.len() > limit {
        return Err("The definition exceeds the import size limit.".into());
    }
    Ok(())
}

#[tauri::command]
pub async fn export_definition_file(
    state: State<'_, AppState>,
    kind: SaveKind,
    destination: String,
    contents: String,
) -> Result<(), super::storage_worker::StorageWriteFailure> {
    use super::storage_worker::{run_storage_write, StorageWriteFailure};

    let selection = state
        .save_destinations
        .take(kind, None, &destination)
        .map_err(StorageWriteFailure::rejected)?;
    validate_definition_export(kind, &contents).map_err(StorageWriteFailure::rejected)?;
    let store = state.projects.clone().with_selected_output(selection);
    run_storage_write(Uuid::nil(), move || {
        trivium_engine::export::write_export_file(
            &store,
            Path::new(&destination),
            true,
            contents.as_bytes(),
        )
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn save_authorization_is_exact_scoped_and_consumed_once() {
        let grants = SaveDestinations::default();
        let case = Some(Uuid::new_v4());
        let file = std::env::temp_dir().join(format!("trivium-output-{}.csv", Uuid::new_v4()));
        let path = file.to_str().unwrap();
        grants.remember(Approval {
            kind: SaveKind::Project,
            project: case,
            path: path.into(),
            selection: SelectedOutput::capture(&file).unwrap(),
            created_at: Instant::now(),
        });
        assert!(grants.take(SaveKind::Project, case, "other.csv").is_err());
        assert!(grants
            .take(SaveKind::Project, Some(Uuid::new_v4()), path)
            .is_err());
        assert!(grants.take(SaveKind::Iocs, case, path).is_err());
        assert!(grants.take(SaveKind::Project, case, path).is_ok());
        assert!(grants.take(SaveKind::Project, case, path).is_err());
    }

    #[test]
    fn save_dialog_suggests_only_a_filename() {
        for name in [
            "../file.csv",
            "c:\\files\\file.csv",
            "/tmp/file.csv",
            "bad\nname",
            "..",
        ] {
            assert_eq!(default_name(name, "csv"), "trivium-export.csv");
        }
        assert_eq!(default_name("データ.csv", "csv"), "データ.csv");
    }

    #[test]
    fn save_dialog_sanitizes_windows_invalid_reserved_and_trailing_names() {
        for (name, expected) in [
            ("report<1>.csv", "report_1_.csv"),
            ("name:with*chars?.csv", "name_with_chars_.csv"),
            ("trailing.csv... ", "trailing.csv"),
            ("trailing.csv   ", "trailing.csv"),
            ("CON.csv", "trivium-export.csv"),
            ("nul", "trivium-export.csv"),
            ("COM1.csv", "trivium-export.csv"),
            ("lpt9.txt", "trivium-export.csv"),
            ("COM10.csv", "COM10.csv"),
            ("console.csv", "console.csv"),
        ] {
            assert_eq!(default_name(name, "csv"), expected, "{name}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_output_paths_are_rejected_with_an_explicit_error() {
        use std::ffi::OsString;
        use std::os::unix::ffi::OsStringExt;

        let root = std::env::temp_dir();
        for kind in [SaveKind::Project, SaveKind::Pattern] {
            for name in [b"result-\xff.csv".to_vec(), b"result-\xff".to_vec()] {
                let path = root.join(OsString::from_vec(name));
                let error = validate_output_path(kind, &path).unwrap_err();
                assert!(error.contains("UTF-8"), "{error}");
            }
        }
    }

    #[test]
    fn definition_exports_use_the_engine_size_limits() {
        for (kind, limit) in [
            (SaveKind::Theme, MAX_THEME_BYTES),
            (SaveKind::Pattern, MAX_FORMAT_BYTES),
        ] {
            let exact = " ".repeat(limit);
            assert!(validate_definition_export(kind, &exact).is_ok());
            let error = validate_definition_export(kind, &format!("{exact} ")).unwrap_err();
            assert!(error.contains("import size limit"), "{error}");
        }
        assert!(validate_definition_export(SaveKind::Project, "").is_err());
    }

    #[test]
    fn abandoned_save_approvals_expire_are_bounded_and_can_be_forgotten() {
        let grants = SaveDestinations::default();
        let now = Instant::now();
        let folder = std::env::temp_dir().join(format!("trivium-approval-{}", Uuid::new_v4()));
        std::fs::create_dir(&folder).unwrap();
        let path_buf = folder.join("output.csv");
        let path = path_buf.to_str().unwrap();
        let selection = || SelectedOutput::capture(Path::new(path)).unwrap();
        let approval = |kind: SaveKind, project: Option<Uuid>, created_at: Instant| Approval {
            kind,
            project,
            path: path.into(),
            selection: selection(),
            created_at,
        };

        grants.remember_at(approval(SaveKind::Project, None, now), now);
        assert!(grants
            .take_at(
                SaveKind::Project,
                None,
                path,
                now + APPROVAL_TTL - Duration::from_millis(1)
            )
            .is_ok());

        grants.remember_at(approval(SaveKind::Project, None, now), now);
        assert!(grants
            .take_at(SaveKind::Project, None, path, now + APPROVAL_TTL)
            .is_err());
        assert!(grants.approvals.lock().is_empty());

        grants.remember_at(approval(SaveKind::Project, None, now), now);
        grants.remember_at(approval(SaveKind::Preset, None, now), now);
        grants.forget_at(SaveKind::Preset, None, path, now);
        assert!(grants.take_at(SaveKind::Preset, None, path, now).is_err());
        assert!(grants.take_at(SaveKind::Project, None, path, now).is_ok());

        for index in 0..MAX_APPROVALS + 2 {
            let unique_buf = folder.join(format!("output-{index}.csv"));
            let unique = unique_buf.to_str().unwrap();
            grants.remember_at(
                Approval {
                    kind: SaveKind::Project,
                    project: None,
                    path: unique.into(),
                    selection: SelectedOutput::capture(Path::new(unique)).unwrap(),
                    created_at: now,
                },
                now,
            );
        }
        let approvals = grants.approvals.lock();
        assert_eq!(approvals.len(), MAX_APPROVALS);
        assert!(!approvals
            .iter()
            .any(|grant| grant.path.ends_with("output-0.csv")));
        drop(approvals);
        std::fs::remove_dir_all(folder).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn parked_save_approvals_do_not_retain_open_descriptors() {
        let grants = SaveDestinations::default();
        let folder = std::env::temp_dir().join(format!("trivium-save-fd-{}", Uuid::new_v4()));
        std::fs::create_dir(&folder).unwrap();
        let canonical_folder = std::fs::canonicalize(&folder).unwrap();
        let now = Instant::now();
        for index in 0..MAX_APPROVALS {
            let file = folder.join(format!("output-{index}.csv"));
            std::fs::write(&file, b"output").unwrap();
            let path = file.to_str().unwrap().to_owned();
            grants.remember_at(
                Approval {
                    kind: SaveKind::Project,
                    project: None,
                    path: path.clone(),
                    selection: SelectedOutput::capture(&file).unwrap(),
                    created_at: now,
                },
                now,
            );
        }
        let retained: Vec<_> = std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| std::fs::read_link(entry.path()).ok())
            .filter(|target| target.starts_with(&canonical_folder))
            .collect();
        assert!(
            retained.is_empty(),
            "parked approvals retained open descriptors: {retained:?}"
        );
        std::fs::remove_dir_all(folder).unwrap();
    }

    #[test]
    fn project_export_requires_an_importable_csv_name_without_rewriting_it() {
        let root = std::env::temp_dir().join("trivium-output.csv");
        for name in ["result.csv", "データ.CsV"] {
            let path = root.join(name);
            assert_eq!(
                validate_output_path(SaveKind::Project, &path).unwrap(),
                path.to_str().unwrap()
            );
        }
        for name in ["result", "result.txt", "result.csv.json", ".csv"] {
            assert!(validate_output_path(SaveKind::Project, &root.join(name)).is_err());
        }
        assert!(validate_output_path(SaveKind::Pattern, &root.join("custom-name")).is_ok());
    }
}
