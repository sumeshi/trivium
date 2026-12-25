use std::path::PathBuf;

use serde::Deserialize;
use uuid::Uuid;

use super::query::{rewrite_search_scopes, ColumnIndex};
use crate::{
    error::AppError,
    export::atomic::{validate_destination, write_atomically},
    import::columns::is_positional_query_scope,
    ioc::{
        load_ioc_entries, prepare_ioc_entries_checked, read_ioc_csv, save_prepared_ioc_entries,
        write_ioc_csv_to_writer,
    },
    jobs::JobContext,
    models::{ColumnMeta, ExpectedIocs, IocEntry, ProjectMeta},
    search::{fold_case, is_tag_scope, search_scopes, validate_search_query, MAX_QUERY_BYTES},
    store::ProjectsStore,
};

#[derive(Debug, Deserialize)]
pub struct SaveIocsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub entries: Vec<IocEntry>,
    pub expected: ExpectedIocs,
}

#[derive(Debug, Deserialize)]
pub struct ImportIocsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub path: String,
    pub expected: ExpectedIocs,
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
        return Err(AppError::NotFound("Project not found.".into()));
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
    expected: ExpectedIocs,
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
        return Err(AppError::NotFound("Project not found.".into()));
    };
    let project_dir = store.project_dir(&meta.id);
    let source = PathBuf::from(payload.path);
    if !source.exists() {
        return Err(AppError::NotFound("Selected file does not exist.".into()));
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
        return Err(AppError::NotFound("Project not found.".into()));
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
        |_, writer| write_ioc_csv_to_writer(&entries, writer),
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
    let index = ColumnIndex::new(&meta.columns);
    let entries = prepare_ioc_entries_checked(entries, |rule, entry| {
        if let Some(cell) = &mut entry.cell {
            let column = index.id(&cell.column).ok_or_else(|| {
                AppError::Message(format!(
                    "IOC rule {rule}: column {:?} was not found in this project.",
                    cell.column
                ))
            })?;
            cell.column.clone_from(&column.id);
        }
        for scope in search_scopes(&entry.query) {
            resolve_query_scope(scope.name, &index, rule)?;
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
    let index = ColumnIndex::new(&meta.columns);
    let entries = prepare_ioc_entries_checked(entries, |rule, entry| {
        prepare_csv_entry(entry, &index, &direction, rule)?;
        Ok(())
    })?;
    if entries.is_empty() {
        return Err(AppError::Message("IOC CSV contains no rules.".into()));
    }
    Ok(entries)
}

fn prepare_csv_entry(
    entry: &mut IocEntry,
    columns: &ColumnIndex<'_>,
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
            .id(&cell.column)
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
    let resolved = columns.source(source).ok_or_else(|| {
        AppError::Message(format!(
            "IOC rule {rule}: source column {source:?} was not found in this project."
        ))
    })?;
    if resolved.is_some_and(|c| c.origin.is_some()) {
        return Err(AppError::Message(format!(
            "IOC rule {rule}: generated column {source:?} cannot be shared through CSV."
        )));
    }
    let resolved = resolved
        .filter(|c| c.source_position.is_none())
        .ok_or_else(|| {
            AppError::Message(format!(
                "IOC rule {rule}: source column {source:?} is ambiguous in this project."
            ))
        })?;
    cell.column = match direction {
        CsvColumns::Import => resolved.id.clone(),
        CsvColumns::Export => source.to_string(),
    };
    Ok(())
}

fn prepare_csv_query(
    query: &str,
    columns: &ColumnIndex<'_>,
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
            columns.id(scope).ok_or_else(unshareable)?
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
        if column.needs_source_identity() {
            return Err(unshareable());
        }
        if !positional {
            let name = fold_case(scope);
            let source = fold_case(&column.source);
            if name == source {
                return Ok(None);
            }
            if matches!(direction, CsvColumns::Import) {
                // A JSON pointer may use its short name, never a local display alias.
                if scope.starts_with('/') || source.strip_prefix('/') != Some(name.as_ref()) {
                    return Err(AppError::Message(format!(
                        "IOC rule {rule}: query source column {scope:?} was not found in this project."
                    )));
                }
                return Ok(None);
            }
        }
        let source = &column.source;
        if !is_portable_query_scope(source, quoted && !positional)
            || !columns
                .resolve(source)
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
    columns: &ColumnIndex<'a>,
    rule: usize,
) -> Result<Option<&'a ColumnMeta>, AppError> {
    if scope.is_empty() || is_tag_scope(scope) {
        return Ok(None);
    }
    columns
        .resolve(scope)
        .map_err(|error| AppError::Message(format!("IOC rule {rule}: {error}")))?
        .map(Some)
        .ok_or_else(|| {
            AppError::Message(format!(
                "IOC rule {rule}: unknown query column {scope:?} in this project."
            ))
        })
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
