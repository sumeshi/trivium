//! Theme profiles are saved only in the managed catalog, without renderer paths.
use std::{fs, path::Path};

use tauri::Manager;
use trivium_engine::{
    error::AppError,
    limits::{MAX_THEME_BYTES, MAX_USER_THEMES},
    storage::{lock_catalog, write_file_atomic},
    store::{ensure_ordinary_directory, set_private_file_permissions},
};

use super::{
    bounded_file::{read_text, ImportTextKind},
    storage_worker::{run_catalog_write, CatalogWriteFailure},
};

include!(concat!(env!("OUT_DIR"), "/builtin_themes.rs"));

const ALLOWED_THEME_COLORS: &[&str] = &[
    "bg",
    "fg",
    "muted",
    "surface",
    "surface-weak",
    "surface-soft",
    "surface-strong",
    "border",
    "border-strong",
    "accent",
    "accent-contrast",
    "accent-border",
];

fn error(message: impl Into<String>) -> AppError {
    AppError::Message(message.into())
}

fn rejected(message: impl Into<String>) -> AppError {
    AppError::CatalogRejected(message.into())
}

fn valid_theme_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    let device = matches!(id, "con" | "prn" | "aux" | "nul")
        || ["com", "lpt"].iter().any(|prefix| {
            id.strip_prefix(prefix).is_some_and(|suffix| {
                suffix.len() == 1 && matches!(suffix.as_bytes()[0], b'1'..=b'9')
            })
        });
    !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
        && !device
        && !matches!(id, "__proto__" | "constructor" | "prototype")
}

fn valid_hex_color(value: &str) -> bool {
    let bytes = value.as_bytes();
    matches!(bytes.len(), 4 | 7)
        && bytes[0] == b'#'
        && bytes[1..].iter().all(|byte| byte.is_ascii_hexdigit())
}

fn validate_profile(id: &str, text: &str) -> Result<(), AppError> {
    if !valid_theme_id(id) {
        return Err(rejected("Invalid theme ID."));
    }
    if text.len() > MAX_THEME_BYTES {
        return Err(rejected(format!(
            "Theme JSON must be {} KiB or smaller.",
            MAX_THEME_BYTES / 1024
        )));
    }
    let definition: serde_json::Value =
        serde_json::from_str(text).map_err(|_| rejected("Invalid theme JSON."))?;
    let Some(object) = definition.as_object() else {
        return Err(rejected("Expected a Trivium theme."));
    };
    let allowed_keys = ["type", "version", "id", "name", "base", "colors"];
    if object
        .keys()
        .any(|key| !allowed_keys.contains(&key.as_str()))
        || object.get("type").and_then(|value| value.as_str()) != Some("trivium-theme")
        || object.get("version").and_then(|value| value.as_f64()) != Some(1.0)
    {
        return Err(rejected("Expected a version 1 Trivium theme."));
    }
    if object.get("id").and_then(|value| value.as_str()) != Some(id) {
        return Err(rejected(
            "Expected a version 1 Trivium theme with the same ID.",
        ));
    }
    let Some(name) = object.get("name").and_then(|value| value.as_str()) else {
        return Err(rejected("Theme name must contain 1–64 characters."));
    };
    if name.trim().is_empty() || name.encode_utf16().count() > 64 {
        return Err(rejected("Theme name must contain 1–64 characters."));
    }
    let Some(base) = object.get("base").and_then(|value| value.as_str()) else {
        return Err(rejected("Choose an existing built-in theme as the base."));
    };
    if !BUILTIN_THEME_IDS.contains(&base) {
        return Err(rejected("Choose an existing built-in theme as the base."));
    }
    let Some(colors) = object.get("colors").and_then(|value| value.as_object()) else {
        return Err(rejected("Theme colors must be an object."));
    };
    for (key, color) in colors {
        if !ALLOWED_THEME_COLORS.contains(&key.as_str()) {
            return Err(rejected(format!("Unsupported theme color: {key}")));
        }
        if color.as_str().is_none_or(|value| !valid_hex_color(value)) {
            return Err(rejected(format!("Use an opaque hex color for {key}.")));
        }
    }
    Ok(())
}

fn save_profile(
    directory: &Path,
    id: &str,
    text: &str,
    expected: Option<&str>,
) -> Result<(), AppError> {
    validate_profile(id, text)?;
    ensure_ordinary_directory(directory).map_err(|failure| {
        if failure.kind() == std::io::ErrorKind::InvalidInput {
            error("The theme folder must be an ordinary directory.")
        } else {
            AppError::Other(failure.into())
        }
    })?;
    let lock_path = directory.join(".trivium.lock");
    let _lock = lock_catalog(directory)?;
    set_private_file_permissions(&lock_path).map_err(|error| AppError::Other(error.into()))?;
    let destination = directory.join(format!("{id}.json"));
    let current = match fs::symlink_metadata(&destination) {
        Ok(metadata) if metadata.file_type().is_file() => {
            Some(read_text(&destination, ImportTextKind::Theme).map_err(error)?)
        }
        Ok(_) => return Err(rejected("A theme profile must be an ordinary JSON file.")),
        Err(failure) if failure.kind() == std::io::ErrorKind::NotFound => None,
        Err(failure) => return Err(AppError::Other(failure.into())),
    };
    if current.as_deref() == Some(text) {
        return Ok(());
    }
    if current.as_deref() != expected {
        return Err(AppError::CatalogRejected(
            "This theme changed. Reopen Trivium to load the latest colors.".into(),
        ));
    }
    if current.is_none() {
        let mut count = 0;
        for entry in fs::read_dir(directory).map_err(|error| AppError::Other(error.into()))? {
            let entry = entry.map_err(|error| AppError::Other(error.into()))?;
            if entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "json")
                && entry
                    .file_type()
                    .map_err(|error| AppError::Other(error.into()))?
                    .is_file()
            {
                count += 1;
                if count >= MAX_USER_THEMES {
                    return Err(rejected(format!(
                        "The theme folder already contains {MAX_USER_THEMES} theme files. Replace an existing theme to import another."
                    )));
                }
            }
        }
    }
    // Preserve the validated JSON bytes; only publish after its temporary write succeeds.
    write_file_atomic(&destination, text.as_bytes()).map_err(AppError::Other)?;
    set_private_file_permissions(&destination).map_err(|error| AppError::Other(error.into()))
}

#[tauri::command]
pub async fn save_theme_profile(
    app: tauri::AppHandle,
    id: String,
    text: String,
    expected: Option<String>,
) -> Result<(), CatalogWriteFailure> {
    let directory = app
        .path()
        .app_local_data_dir()
        .map_err(|error| {
            CatalogWriteFailure::Other(format!("Could not locate theme storage: {error}"))
        })?
        .join("themes");
    run_catalog_write(move || save_profile(&directory, &id, &text, expected.as_deref())).await
}

#[cfg(test)]
mod tests;
