use std::{fs, io, path::Path};

use serde::Deserialize;
use tauri::Manager;
use trivium_engine::{error::AppError, storage::write_file_atomic};
use uuid::Uuid;

use super::{
    bounded_file::read_bounded,
    storage_worker::{run_storage_read, run_storage_write, StorageWriteFailure},
};

const MAX_PREFERENCE_BYTES: usize = 4096;

#[derive(Clone, Copy, Deserialize)]
pub enum Preference {
    #[serde(rename = "theme.json")]
    Theme,
    #[serde(rename = "appearance.json")]
    Appearance,
    #[serde(rename = "table-text-size.json")]
    TableTextSize,
}

impl Preference {
    fn filename(self) -> &'static str {
        match self {
            Self::Theme => "theme.json",
            Self::Appearance => "appearance.json",
            Self::TableTextSize => "table-text-size.json",
        }
    }
}

fn preference_error(error: io::Error) -> AppError {
    if error.kind() == io::ErrorKind::InvalidInput {
        AppError::InvalidInput("Unexpected file type in application preferences.".into())
    } else {
        AppError::Other(error.into())
    }
}

fn ordinary_file_exists(path: &Path) -> Result<bool, AppError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(preference_error(io::ErrorKind::InvalidInput.into())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(preference_error(error)),
    }
}

/// The OS app-data root may itself be a symlink used to relocate application
/// data. Child preference files and managed directories are still checked with
/// symlink_metadata.
fn preferences_root_exists(directory: &Path) -> Result<bool, AppError> {
    match fs::metadata(directory) {
        Ok(metadata) if metadata.is_dir() => Ok(true),
        Ok(_) => Err(preference_error(io::ErrorKind::InvalidInput.into())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            match fs::symlink_metadata(directory) {
                Ok(_) => Err(preference_error(io::ErrorKind::InvalidInput.into())),
                Err(metadata_error) if metadata_error.kind() == io::ErrorKind::NotFound => {
                    Ok(false)
                }
                Err(metadata_error) => Err(preference_error(metadata_error)),
            }
        }
        Err(error) => Err(preference_error(error)),
    }
}

fn ensure_preferences_root(directory: &Path) -> Result<(), AppError> {
    if preferences_root_exists(directory)? {
        return Ok(());
    }
    trivium_engine::store::ensure_ordinary_directory(directory).map_err(preference_error)
}

fn read(directory: &Path, key: Preference) -> Result<Option<String>, AppError> {
    let path = directory.join(key.filename());
    if !preferences_root_exists(directory)? || !ordinary_file_exists(&path)? {
        return Ok(None);
    }
    let bytes = read_bounded(&path, MAX_PREFERENCE_BYTES).map_err(AppError::Message)?;
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| AppError::Message("Invalid UTF-8 preference.".into()))
}

fn write(directory: &Path, key: Preference, text: &str) -> Result<(), AppError> {
    if text.len() > MAX_PREFERENCE_BYTES || serde_json::from_str::<serde_json::Value>(text).is_err()
    {
        return Err(AppError::InvalidInput(
            "Preferences must contain at most 4 KiB of valid JSON.".into(),
        ));
    }
    ensure_preferences_root(directory)?;
    let path = directory.join(key.filename());
    ordinary_file_exists(&path)?;
    write_file_atomic(&path, text.as_bytes()).map_err(AppError::Other)
}

#[tauri::command]
pub async fn read_preference(
    app: tauri::AppHandle,
    key: Preference,
) -> Result<Option<String>, String> {
    let directory = app
        .path()
        .app_local_data_dir()
        .map_err(|error| error.to_string())?;
    run_storage_read(Uuid::nil(), move || read(&directory, key)).await
}

#[tauri::command]
pub async fn write_preference(
    app: tauri::AppHandle,
    key: Preference,
    text: String,
) -> Result<(), StorageWriteFailure> {
    let directory = app
        .path()
        .app_local_data_dir()
        .map_err(|error| StorageWriteFailure::Other(error.to_string()))?;
    run_storage_write(Uuid::nil(), move || write(&directory, key, &text)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preference_files_are_bounded_and_selected_by_key() {
        let directory = std::env::temp_dir().join(format!("trivium-prefs-{}", Uuid::new_v4()));
        let key = Preference::TableTextSize;
        assert!(serde_json::from_str::<Preference>(r#""extra.json""#).is_err());
        assert!(read(&directory, key).unwrap().is_none());
        write(&directory, key, "85").unwrap();
        assert!(matches!(
            write(&directory, key, "invalid"),
            Err(AppError::InvalidInput(_))
        ));
        assert!(matches!(
            write(&directory, key, &"0".repeat(MAX_PREFERENCE_BYTES + 1)),
            Err(AppError::InvalidInput(_))
        ));
        assert_eq!(read(&directory, key).unwrap().unwrap(), "85");
        fs::write(
            directory.join(key.filename()),
            vec![b' '; MAX_PREFERENCE_BYTES + 1],
        )
        .unwrap();
        assert!(read(&directory, key).is_err());
        fs::remove_dir_all(directory).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn preference_root_symlink_is_allowed_while_child_links_still_fail() {
        use std::os::unix::fs::symlink;

        let base = std::env::temp_dir().join(format!("trivium-prefs-link-{}", Uuid::new_v4()));
        let real = base.join("data");
        let linked = base.join("linked");
        fs::create_dir_all(&real).unwrap();
        symlink(&real, &linked).unwrap();

        write(&linked, Preference::Theme, "{\"name\":\"linked\"}").unwrap();
        assert_eq!(
            read(&linked, Preference::Theme).unwrap().unwrap(),
            "{\"name\":\"linked\"}"
        );
        assert!(real.join("theme.json").is_file());

        let outside = base.join("outside.json");
        fs::write(&outside, "{\"name\":\"outside\"}").unwrap();
        symlink(&outside, real.join("appearance.json")).unwrap();
        assert!(matches!(
            read(&linked, Preference::Appearance),
            Err(AppError::InvalidInput(_))
        ));
        assert!(matches!(
            write(&linked, Preference::Appearance, "{}"),
            Err(AppError::InvalidInput(_))
        ));
        assert_eq!(
            fs::read_to_string(&outside).unwrap(),
            "{\"name\":\"outside\"}"
        );

        fs::remove_file(&linked).unwrap();
        fs::remove_dir_all(&base).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn new_preference_directories_and_files_are_private() {
        use std::os::unix::fs::PermissionsExt;

        let directory = std::env::temp_dir().join(format!("trivium-prefs-mode-{}", Uuid::new_v4()));
        write(&directory, Preference::TableTextSize, "90").unwrap();
        let directory_mode = fs::metadata(&directory).unwrap().permissions().mode() & 0o777;
        let file_mode = fs::metadata(directory.join("table-text-size.json"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(directory_mode, 0o700);
        assert_eq!(file_mode, 0o600);
        fs::remove_dir_all(directory).unwrap();
    }
}
