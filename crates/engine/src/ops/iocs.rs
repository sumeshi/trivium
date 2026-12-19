use std::path::PathBuf;

use serde::Deserialize;
use uuid::Uuid;

use super::query::{resolve_search_column, rewrite_search_scopes};
use crate::{
    error::AppError,
    export::atomic::{validate_destination, write_atomically},
    ioc::{
        load_ioc_entries, prepare_ioc_entries_checked, read_ioc_csv, save_prepared_ioc_entries,
        write_ioc_csv_to_writer,
    },
    jobs::JobContext,
    models::{ColumnMeta, IocEntry, ProjectMeta},
    search::{fold_case, is_tag_scope, search_scopes, validate_search_query, MAX_QUERY_BYTES},
    store::ProjectsStore,
};

#[derive(Debug, Deserialize)]
pub struct SaveIocsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub entries: Vec<IocEntry>,
    pub expected: Vec<IocEntry>,
}

#[derive(Debug, Deserialize)]
pub struct ImportIocsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub path: String,
    pub expected: Vec<IocEntry>,
}

#[derive(Debug, Deserialize)]
pub struct ExportIocsPayload {
    /// Unsaved editor entries; absent exports the stored definitions.
    #[serde(default)]
    pub entries: Option<Vec<IocEntry>>,
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub destination: String,
    #[serde(default, rename = "allowOverwrite")]
    pub allow_overwrite: bool,
}

/// Normalizes and persists IOC definitions.
///
/// Saving a definition never changes row annotations. The UI applies a chosen
/// rule through the ordinary bulk preview/update/undo transaction.
pub fn save_iocs(store: &ProjectsStore, payload: SaveIocsPayload) -> Result<(), AppError> {
    let Some(meta) = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
    else {
        return Err(AppError::Message("Project not found.".into()));
    };
    let project_dir = store.project_dir(&meta.id);
    let entries = prepare_project_entries(&meta, payload.entries).map_err(invalid_rules)?;
    save_prepared_ioc_entries(&project_dir, &entries, &payload.expected)
}

/// Imports IOC rules from a CSV, replacing the current saved definitions.
pub fn import_iocs(
    store: &ProjectsStore,
    payload: ImportIocsPayload,
) -> Result<Vec<IocEntry>, AppError> {
    prepare_ioc_import(store, payload)?.save()
}

/// A validated import can be committed without consulting the source again.
pub struct PreparedIocImport {
    project_dir: PathBuf,
    expected: Vec<IocEntry>,
    entries: Vec<IocEntry>,
}

impl PreparedIocImport {
    pub fn save(self) -> Result<Vec<IocEntry>, AppError> {
        save_prepared_ioc_entries(&self.project_dir, &self.entries, &self.expected)?;
        Ok(self.entries)
    }
}

pub fn prepare_ioc_import(
    store: &ProjectsStore,
    payload: ImportIocsPayload,
) -> Result<PreparedIocImport, AppError> {
    let Some(meta) = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
    else {
        return Err(AppError::Message("Project not found.".into()));
    };
    let project_dir = store.project_dir(&meta.id);
    let source = PathBuf::from(payload.path);
    if !source.exists() {
        return Err(AppError::Message("Selected file does not exist.".into()));
    }
    let entries = read_ioc_csv(&source).map_err(AppError::from)?;
    let mut entries = prepare_csv_entries(&meta, entries, CsvColumns::Import)?;
    for entry in &mut entries {
        entry.pending_apply = true;
    }
    Ok(PreparedIocImport {
        project_dir,
        expected: payload.expected,
        entries,
    })
}

/// Writes the current IOC set to a destination CSV file.
pub fn export_iocs(store: &ProjectsStore, payload: ExportIocsPayload) -> Result<(), AppError> {
    let Some(meta) = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
    else {
        return Err(AppError::Message("Project not found.".into()));
    };
    let project_dir = store.project_dir(&meta.id);
    let entries = match payload.entries {
        Some(entries) => entries,
        None => load_ioc_entries(&project_dir).map_err(AppError::from)?,
    };
    let entries = prepare_csv_entries(&meta, entries, CsvColumns::Export).map_err(invalid_rules)?;
    let destination = PathBuf::from(payload.destination);
    write_atomically(
        &destination,
        &JobContext::none(),
        || validate_destination(&destination, store, payload.allow_overwrite),
        |_, writer| write_ioc_csv_to_writer(&entries, writer).map_err(AppError::from),
    )
}

fn invalid_rules(error: AppError) -> AppError {
    AppError::InvalidIocRules(error.into())
}

/// Validate all criteria and source IDs before replacing settings or outputs.
fn prepare_project_entries(
    meta: &ProjectMeta,
    entries: Vec<IocEntry>,
) -> Result<Vec<IocEntry>, AppError> {
    let entries = prepare_ioc_entries_checked(entries, |rule, entry| {
        if let Some(cell) = &mut entry.cell {
            let column = meta.column(&cell.column).ok_or_else(|| {
                AppError::Message(format!(
                    "IOC rule {rule}: column {:?} was not found in this project.",
                    cell.column
                ))
            })?;
            cell.column.clone_from(&column.id);
        }
        for scope in search_scopes(&entry.query) {
            resolve_query_scope(scope.name, &meta.columns, rule)?;
        }
        Ok(())
    })
    .map_err(AppError::from)?;
    Ok(entries)
}

enum CsvColumns {
    Import,
    Export,
}

/// The CSV uses portable source names/pointers; saved and API rules use IDs.
fn prepare_csv_entries(
    meta: &ProjectMeta,
    entries: Vec<IocEntry>,
    direction: CsvColumns,
) -> Result<Vec<IocEntry>, AppError> {
    prepare_ioc_entries_checked(entries, |rule, entry| {
        prepare_csv_entry(entry, &meta.columns, &direction, rule)?;
        Ok(())
    })
    .map_err(AppError::from)
}

fn prepare_csv_entry(
    entry: &mut IocEntry,
    columns: &[ColumnMeta],
    direction: &CsvColumns,
    rule: usize,
) -> Result<(), AppError> {
    let Some(cell) = &mut entry.cell else {
        entry.query = prepare_csv_query(&entry.query, columns, direction, rule)?;
        return Ok(());
    };
    let source = match direction {
        CsvColumns::Import => cell.column.as_str(),
        CsvColumns::Export => columns
            .iter()
            .find(|column| column.id.eq_ignore_ascii_case(&cell.column))
            .ok_or_else(|| {
                AppError::Message(format!(
                    "IOC rule {rule}: column {:?} was not found in this project.",
                    cell.column
                ))
            })?
            .source
            .as_str(),
    };
    if source.trim().is_empty() {
        return Err(AppError::Message(format!(
            "IOC rule {rule}: an unnamed source column cannot be shared through CSV."
        )));
    }
    let mut matches = columns.iter().filter(|column| column.source == source);
    let resolved = matches.next().ok_or_else(|| {
        AppError::Message(format!(
            "IOC rule {rule}: source column {source:?} was not found in this project."
        ))
    })?;
    if resolved.source_position.is_some() || matches.next().is_some() {
        return Err(AppError::Message(format!(
            "IOC rule {rule}: source column {source:?} is ambiguous in this project."
        )));
    }
    cell.column = match direction {
        CsvColumns::Import => resolved.id.clone(),
        CsvColumns::Export => source.to_string(),
    };
    Ok(())
}

fn prepare_csv_query(
    query: &str,
    columns: &[ColumnMeta],
    direction: &CsvColumns,
    rule: usize,
) -> Result<String, AppError> {
    let mut query_size = query.len();
    let rewritten = rewrite_search_scopes(query, |scope, quoted| {
        let positional = is_positional_query_scope(scope);
        let unshareable = || {
            let reason = if positional {
                "is a project-specific ID and "
            } else {
                ""
            };
            AppError::Message(format!(
                "IOC rule {rule}: query column {scope:?} {reason}cannot be shared through CSV. Use a unique source column name."
            ))
        };
        let column = if positional {
            if matches!(direction, CsvColumns::Import) {
                return Err(unshareable());
            }
            columns
                .iter()
                .find(|column| column.id.eq_ignore_ascii_case(scope))
                .ok_or_else(unshareable)?
        } else {
            let Some(column) = resolve_query_scope(scope, columns, rule)? else {
                return Ok(None);
            };
            if column.source.trim().is_empty() {
                return Err(AppError::Message(format!(
                    "IOC rule {rule}: query column {scope:?} refers to an unnamed source column and cannot be shared through CSV."
                )));
            }
            column
        };
        if column.source_position.is_some() {
            return Err(unshareable());
        }
        if !positional {
            let is_source = fold_case(scope) == fold_case(&column.source);
            if matches!(direction, CsvColumns::Import) {
                if scope.starts_with('/') && !is_source {
                    return Err(AppError::Message(format!(
                        "IOC rule {rule}: query source column {scope:?} was not found in this project."
                    )));
                }
                return Ok(None);
            }
            if is_source {
                return Ok(None);
            }
        }
        let source = &column.source;
        if !is_portable_query_scope(source, quoted && !positional)
            || !resolve_search_column(source, columns)
                .ok()
                .flatten()
                .is_some_and(|resolved| resolved.id == column.id)
        {
            return Err(unshareable());
        }
        query_size = query_size - scope.len() + source.len();
        if query_size > MAX_QUERY_BYTES {
            return Err(AppError::Message(format!(
                "IOC rule {rule}: the portable query exceeds the 64 KiB query limit."
            )));
        }
        Ok(Some(source.as_str()))
    })?;
    validate_search_query(&rewritten)
        .map_err(|error| AppError::Message(format!("IOC rule {rule}: {error}")))?;
    Ok(rewritten)
}

fn resolve_query_scope<'a>(
    scope: &str,
    columns: &'a [ColumnMeta],
    rule: usize,
) -> Result<Option<&'a ColumnMeta>, AppError> {
    if scope.is_empty() || is_tag_scope(scope) {
        return Ok(None);
    }
    resolve_search_column(scope, columns)
        .map_err(|error| AppError::Message(format!("IOC rule {rule}: {error}")))?
        .map(Some)
        .ok_or_else(|| {
            AppError::Message(format!(
                "IOC rule {rule}: unknown query column {scope:?} in this project."
            ))
        })
}

fn is_positional_query_scope(scope: &str) -> bool {
    let [b'c' | b'C', digits @ ..] = scope.as_bytes() else {
        return false;
    };
    // IDs are one-based and padded to six digits. Other c-prefixed names
    // remain ordinary source names.
    digits.len() >= 6
        && (digits.len() == 6 || digits[0] != b'0')
        && digits.iter().all(u8::is_ascii_digit)
        && digits.iter().any(|&digit| digit != b'0')
}

fn is_portable_query_scope(scope: &str, quoted: bool) -> bool {
    !scope.is_empty()
        && !is_tag_scope(scope)
        && !is_positional_query_scope(scope)
        && !scope.contains('"')
        && (quoted
            || (!scope.starts_with('-')
                && !scope
                    .chars()
                    .any(|ch| ch.is_whitespace() || matches!(ch, ':' | '|' | '\u{feff}'))))
}
