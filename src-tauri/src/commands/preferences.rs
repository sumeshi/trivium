use std::{fs, io, path::Path};

use serde::Deserialize;
use tauri::Manager;
use trivium_engine::{error::AppError, storage::write_file_atomic};
use uuid::Uuid;

use super::{
    bounded_file::read_bounded,
    storage_worker::{run_storage, run_storage_read},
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
        AppError::Message("Unexpected file type in application preferences.".into())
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

fn read(directory: &Path, key: Preference) -> Result<Option<String>, AppError> {
    let path = directory.join(key.filename());
    if !trivium_engine::store::ordinary_directory_exists(directory).map_err(preference_error)?
        || !ordinary_file_exists(&path)?
    {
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
        return Err(AppError::Message(
            "Preferences must contain at most 4 KiB of valid JSON.".into(),
        ));
    }
    trivium_engine::store::ensure_ordinary_directory(directory).map_err(preference_error)?;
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
) -> Result<(), String> {
    let directory = app
        .path()
        .app_local_data_dir()
        .map_err(|error| error.to_string())?;
    run_storage(Uuid::nil(), move || write(&directory, key, &text)).await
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
        assert!(write(&directory, key, "invalid").is_err());
        assert!(write(&directory, key, &"0".repeat(MAX_PREFERENCE_BYTES + 1)).is_err());
        assert_eq!(read(&directory, key).unwrap().unwrap(), "85");
        fs::write(
            directory.join(key.filename()),
            vec![b' '; MAX_PREFERENCE_BYTES + 1],
        )
        .unwrap();
        assert!(read(&directory, key).is_err());
        fs::remove_dir_all(directory).unwrap();
    }
}
