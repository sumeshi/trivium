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

fn ordinary_path_exists(path: &Path, directory: bool) -> Result<bool, AppError> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if (directory && metadata.file_type().is_dir())
                || (!directory && metadata.file_type().is_file()) =>
        {
            Ok(true)
        }
        Ok(_) => Err(AppError::Message(
            "Unexpected file type in application preferences.".into(),
        )),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(AppError::Other(error.into())),
    }
}

fn read(directory: &Path, key: Preference) -> Result<Option<String>, AppError> {
    let path = directory.join(key.filename());
    if !ordinary_path_exists(directory, true)? || !ordinary_path_exists(&path, false)? {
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
    if !ordinary_path_exists(directory, true)? {
        trivium_engine::store::ensure_ordinary_directory(directory).map_err(|error| {
            if error.kind() == io::ErrorKind::InvalidInput {
                AppError::Message("Unexpected file type in application preferences.".into())
            } else {
                AppError::Other(error.into())
            }
        })?;
    }
    let path = directory.join(key.filename());
    ordinary_path_exists(&path, false)?;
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
