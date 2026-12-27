//! Built-in and managed user definitions share the same validated format schema.
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::OnceLock,
};

use serde::{Deserialize, Serialize};

use crate::{
    error::AppError,
    limits::MAX_FORMAT_BYTES,
    storage::{lock_catalog, write_file_atomic},
};

use super::{CompiledFormat, FormatDefinition};

include!(concat!(env!("OUT_DIR"), "/builtin_formats.rs"));

const MAX_CUSTOM_FORMATS: usize = 128;
const MAX_SKIPPED_DETAILS: usize = 8;

#[derive(Clone, Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct FormatCatalogEntry {
    pub definition: FormatDefinition,
    pub builtin: bool,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct FormatCatalog {
    pub entries: Vec<FormatCatalogEntry>,
    pub warnings: Vec<String>,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct SaveFormatPayload {
    pub definition: FormatDefinition,
    pub expected: Option<FormatDefinition>,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct DeleteFormatPayload {
    pub expected: FormatDefinition,
}

fn error(message: impl Into<String>) -> AppError {
    AppError::Message(message.into())
}

fn rejected(message: impl Into<String>) -> AppError {
    AppError::InvalidInput(message.into())
}

/// IDs are file names too; keep them portable between Linux and Windows.
pub fn validate_format_id(id: &str) -> Result<(), AppError> {
    let device = matches!(id, "con" | "prn" | "aux" | "nul")
        || ["com", "lpt"].iter().any(|prefix| {
            id.strip_prefix(prefix).is_some_and(|suffix| {
                suffix.len() == 1 && matches!(suffix.as_bytes()[0], b'1'..=b'9')
            })
        });
    if id.is_empty()
        || id.len() > 64
        || !id.as_bytes()[0].is_ascii_lowercase()
        || !id.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
        || device
    {
        return Err(rejected("Format ID must start with a lowercase letter and contain at most 64 lowercase letters, digits, '-' or '_'; device names are not allowed."));
    }
    Ok(())
}

pub(super) fn definitions() -> Result<&'static [FormatDefinition], AppError> {
    static DEFINITIONS: OnceLock<Result<Vec<FormatDefinition>, String>> = OnceLock::new();
    DEFINITIONS
        .get_or_init(|| {
            let mut ids = HashSet::new();
            BUILTIN_FORMAT_JSON
                .iter()
                .map(|(id, source)| {
                    let definition: FormatDefinition = serde_json::from_str(source)
                        .map_err(|error| format!("Invalid built-in format {id}: {error}"))?;
                    validate_format_id(&definition.id).map_err(|error| error.to_string())?;
                    if definition.id != *id || !ids.insert(definition.id.clone()) {
                        return Err(format!(
                            "Built-in format ID must match its unique file name: {id}"
                        ));
                    }
                    Ok(definition)
                })
                .collect()
        })
        .as_deref()
        .map_err(|message| error(message.clone()))
}

pub(crate) fn validate_definition(definition: &FormatDefinition) -> Result<(), AppError> {
    static VALIDATED: [OnceLock<Result<(), String>>; BUILTIN_FORMAT_JSON.len()] =
        [const { OnceLock::new() }; BUILTIN_FORMAT_JSON.len()];
    let Some(index) = definitions()?.iter().position(|item| item == definition) else {
        return CompiledFormat::new(definition).map(drop);
    };
    VALIDATED[index]
        .get_or_init(|| {
            CompiledFormat::new(definition)
                .map(drop)
                .map_err(|error| format!("Invalid built-in format {}: {error}", definition.id))
        })
        .as_ref()
        .copied()
        .map_err(|message| error(message.clone()))
}

fn builtins() -> Result<&'static [FormatDefinition], AppError> {
    let definitions = definitions()?;
    definitions.iter().try_for_each(validate_definition)?;
    Ok(definitions)
}

fn directory(root: &Path, create: bool) -> Result<bool, AppError> {
    let result = if create {
        crate::store::ensure_ordinary_directory(root).map(|()| true)
    } else {
        crate::store::ordinary_directory_exists(root)
    };
    result.map_err(|failure| {
        if failure.kind() == std::io::ErrorKind::InvalidInput {
            error("The formats directory must be an ordinary directory.")
        } else {
            AppError::Other(failure.into())
        }
    })
}

fn custom_paths(root: &Path) -> Result<impl Iterator<Item = Result<PathBuf, AppError>>, AppError> {
    let entries = directory(root, false)?
        .then(|| fs::read_dir(root))
        .transpose()
        .map_err(|error| AppError::Other(error.into()))?;
    Ok(entries.into_iter().flatten().filter_map(|entry| {
        let path = match entry {
            Ok(entry) => entry.path(),
            Err(error) => return Some(Err(AppError::Other(error.into()))),
        };
        path.extension()
            .is_some_and(|extension| extension == "json")
            .then_some(Ok(path))
    }))
}

fn check_capacity(paths: impl Iterator<Item = Result<PathBuf, AppError>>) -> Result<(), AppError> {
    let mut count = 0;
    for path in paths {
        match ordinary_file(&path?) {
            Ok(()) => count += 1,
            Err(AppError::InvalidInput(_)) => continue,
            Err(error) => return Err(error),
        }
        if count >= MAX_CUSTOM_FORMATS {
            return Err(AppError::CatalogRejected(format!(
                "Too many custom formats (limit: {MAX_CUSTOM_FORMATS})."
            )));
        }
    }
    Ok(())
}

fn file_warning(path: &Path, error: AppError) -> String {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    // JSON diagnostics may quote a field as long as the entire definition.
    format!("{name:.120}: {error}")
        .chars()
        .take(240)
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn ordinary_file(path: &Path) -> Result<(), AppError> {
    if fs::symlink_metadata(path)
        .map_err(|error| AppError::Other(error.into()))?
        .file_type()
        .is_file()
    {
        Ok(())
    } else {
        Err(rejected(
            "Custom format definitions must be ordinary JSON files.",
        ))
    }
}

fn custom_definition(path: &Path) -> Result<FormatDefinition, AppError> {
    let mut bytes = Vec::new();
    crate::source_file::open_regular(path)
        .map_err(|error| AppError::Other(error.into()))?
        .take((MAX_FORMAT_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|error| AppError::Other(error.into()))?;
    if bytes.len() > MAX_FORMAT_BYTES {
        return Err(rejected(format!(
            "Custom format definition exceeds {} KiB.",
            MAX_FORMAT_BYTES / 1024
        )));
    }
    let definition: FormatDefinition = serde_json::from_slice(&bytes)
        .map_err(|error| self::rejected(format!("Invalid custom format JSON: {error}")))?;
    validate_format_id(&definition.id)?;
    if path.file_stem().and_then(|name| name.to_str()) != Some(definition.id.as_str()) {
        return Err(rejected("Custom format ID must match its file name."));
    }
    // Keep stored definitions editable. Using or saving an expression validates
    // it against the current matcher.
    Ok(definition)
}

/// The root is the app's managed formats directory, not a user-supplied path.
pub fn list_formats(root: &Path) -> Result<FormatCatalog, AppError> {
    let mut entries: Vec<_> = builtins()?
        .iter()
        .cloned()
        .map(|definition| FormatCatalogEntry {
            definition,
            builtin: true,
        })
        .collect();
    let mut ids: HashSet<_> = entries
        .iter()
        .map(|entry| entry.definition.id.clone())
        .collect();
    let mut warnings = Vec::new();
    // read_dir order is unspecified. Retain only the first names in sorted order.
    let mut paths = BTreeSet::new();
    let mut invalid = BTreeMap::new();
    let mut skipped = 0usize;
    let mut omitted = 0usize;
    for path in custom_paths(root)? {
        let path = path?;
        match ordinary_file(&path) {
            Ok(()) => {
                paths.insert(path);
                if paths.len() > MAX_CUSTOM_FORMATS {
                    paths.pop_last();
                    skipped += 1;
                }
            }
            Err(error) => {
                invalid.insert(path, error);
                if invalid.len() > MAX_SKIPPED_DETAILS {
                    invalid.pop_last();
                    omitted += 1;
                }
            }
        }
    }
    warnings.extend(
        invalid
            .into_iter()
            .map(|(path, error)| file_warning(&path, error)),
    );
    if omitted > 0 {
        warnings.push(format!(
            "Skipped {omitted} more invalid or unreadable entries."
        ));
    }
    if skipped > 0 {
        warnings.push(format!(
            "Too many custom formats (limit: {MAX_CUSTOM_FORMATS}); skipped {skipped} files."
        ));
    }
    for path in paths {
        match custom_definition(&path) {
            Ok(definition) if ids.insert(definition.id.clone()) => {
                entries.push(FormatCatalogEntry {
                    definition,
                    builtin: false,
                });
            }
            Ok(definition) => warnings.push(format!(
                "Custom format cannot replace a built-in format: {}",
                definition.id
            )),
            Err(error) => warnings.push(file_warning(&path, error)),
        }
    }
    Ok(FormatCatalog { entries, warnings })
}

fn stored_definition(path: &Path) -> Result<Option<FormatDefinition>, AppError> {
    match fs::symlink_metadata(path) {
        Ok(_) => {
            ordinary_file(path)?;
            custom_definition(path).map(Some)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(AppError::Other(error.into())),
    }
}

fn pattern_changed() -> AppError {
    AppError::CatalogRejected(
        "This pattern changed. Reload patterns before editing it again.".into(),
    )
}

pub fn save_format(
    root: &Path,
    definition: &FormatDefinition,
    expected: Option<&FormatDefinition>,
) -> Result<FormatCatalogEntry, AppError> {
    validate_definition(definition).map_err(|error| match error {
        AppError::Message(message) | AppError::InvalidInput(message) => {
            AppError::CatalogRejected(message)
        }
        error => error,
    })?;
    if builtins()?
        .iter()
        .any(|builtin| builtin.id == definition.id)
    {
        return Err(AppError::CatalogRejected(
            "Built-in formats cannot be replaced. Save a copy with another ID.".into(),
        ));
    }
    let bytes =
        serde_json::to_vec_pretty(definition).map_err(|error| AppError::Other(error.into()))?;
    if bytes.len() > MAX_FORMAT_BYTES {
        return Err(AppError::CatalogRejected(format!(
            "Custom format definition exceeds {} KiB.",
            MAX_FORMAT_BYTES / 1024
        )));
    }
    directory(root, true)?;
    let _lock = lock_catalog(root)?;
    let path = root.join(format!("{}.json", definition.id));
    let current = stored_definition(&path)?;
    if current.as_ref() != Some(definition) {
        if current.as_ref() != expected {
            return Err(pattern_changed());
        }
        if current.is_none() {
            check_capacity(custom_paths(root)?)?;
        }
        write_file_atomic(&path, &bytes)?;
    }
    Ok(FormatCatalogEntry {
        definition: definition.clone(),
        builtin: false,
    })
}

pub fn delete_format(root: &Path, expected: &FormatDefinition) -> Result<(), AppError> {
    let id = expected.id.as_str();
    validate_format_id(id)?;
    if builtins()?.iter().any(|builtin| builtin.id == id) {
        return Err(AppError::CatalogRejected(
            "Built-in formats cannot be deleted.".into(),
        ));
    }
    if !directory(root, false)? {
        return Ok(());
    }
    let _lock = lock_catalog(root)?;
    let path = root.join(format!("{id}.json"));
    let Some(current) = stored_definition(&path)? else {
        return Ok(());
    };
    if &current != expected {
        return Err(pattern_changed());
    }
    fs::remove_file(path).map_err(|error| AppError::Other(error.into()))
}

#[cfg(test)]
mod tests;
