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
    search::{fold_case, is_tag_scope, validate_search_query},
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
    let entries =
        prepare_entries(&meta, payload.entries, RuleTarget::Project).map_err(invalid_rules)?;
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
    let mut entries = prepare_entries(&meta, entries, RuleTarget::Import)?;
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
    let entries = prepare_entries(&meta, entries, RuleTarget::Export).map_err(invalid_rules)?;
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

fn rule_column<'a>(
    columns: &ColumnIndex<'a>,
    id: &str,
    rule: usize,
) -> Result<&'a ColumnMeta, AppError> {
    columns.id(id).ok_or_else(|| {
        AppError::Message(format!(
            "IOC rule {rule}: column {id:?} was not found in this project."
        ))
    })
}

#[derive(Clone, Copy, PartialEq)]
enum RuleTarget {
    Project,
    Import,
    Export,
}

fn prepare_entries(
    meta: &ProjectMeta,
    entries: Vec<IocEntry>,
    target: RuleTarget,
) -> Result<Vec<IocEntry>, AppError> {
    let index = ColumnIndex::new(&meta.columns);
    let entries = prepare_ioc_entries_checked(entries, |rule, entry| {
        prepare_entry(entry, &index, target, rule)?;
        Ok(())
    })?;
    if target != RuleTarget::Project && entries.is_empty() {
        return Err(AppError::Message("IOC CSV contains no rules.".into()));
    }
    Ok(entries)
}

fn prepare_entry(
    entry: &mut IocEntry,
    columns: &ColumnIndex<'_>,
    target: RuleTarget,
    rule: usize,
) -> Result<(), AppError> {
    let Some(cell) = &mut entry.cell else {
        return prepare_query(&mut entry.query, columns, target)
            .map_err(|error| AppError::Message(format!("IOC rule {rule}: {error}")));
    };
    let source = match target {
        RuleTarget::Project => {
            let column = rule_column(columns, &cell.column, rule)?;
            cell.column.clone_from(&column.id);
            return Ok(());
        }
        RuleTarget::Import => cell.column.as_str(),
        RuleTarget::Export => rule_column(columns, &cell.column, rule)?.source.as_str(),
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
    cell.column = if target == RuleTarget::Import {
        resolved.id.clone()
    } else {
        source.to_string()
    };
    Ok(())
}

fn prepare_query(
    query: &mut String,
    columns: &ColumnIndex<'_>,
    target: RuleTarget,
) -> Result<(), AppError> {
    let target = if target == RuleTarget::Export {
        let mut portable = String::with_capacity(query.len());
        rewrite_search_scopes(query, Some(&mut portable), |name, quoted| {
            query_column(name, quoted, columns, RuleTarget::Export)
        })?;
        validate_search_query(&portable).map_err(AppError::InvalidInput)?;
        *query = portable;
        // An unsaved draft must also survive reimport before replacing a file.
        RuleTarget::Import
    } else {
        target
    };
    rewrite_search_scopes(query, None, |name, quoted| {
        query_column(name, quoted, columns, target)
    })
}

/// Validate saved and imported searches against project IDs. Only exports
/// replace the user's labels, using names that survive a change of project.
fn query_column<'a>(
    scope: &str,
    quoted: bool,
    columns: &ColumnIndex<'a>,
    target: RuleTarget,
) -> Result<Option<&'a str>, AppError> {
    let positional = is_positional_query_scope(scope);
    let unshareable = || {
        let reason = if positional {
            "is a project-specific ID and "
        } else {
            ""
        };
        AppError::Message(format!(
            "query column {scope:?} {reason}cannot be shared through CSV. Use a unique source column name."
        ))
    };
    let column = if positional && target != RuleTarget::Project {
        if target == RuleTarget::Import {
            return Err(unshareable());
        }
        columns.id(scope).ok_or_else(unshareable)?
    } else {
        columns.resolve(scope)?.ok_or_else(|| {
            AppError::Message(format!("unknown query column {scope:?} in this project."))
        })?
    };
    if target == RuleTarget::Project {
        return Ok(Some(&column.id));
    }
    if !positional && column.source.trim().is_empty() {
        return Err(AppError::Message(format!(
            "query column {scope:?} refers to an unnamed source column and cannot be shared through CSV."
        )));
    }
    if column.needs_source_identity() {
        return Err(unshareable());
    }
    if !positional {
        let name = fold_case(scope);
        let source = fold_case(&column.source);
        if target == RuleTarget::Import {
            if name != source
                && (scope.starts_with('/') || source.strip_prefix('/') != Some(name.as_ref()))
            {
                return Err(AppError::Message(format!(
                    "query source column {scope:?} was not found in this project."
                )));
            }
            return Ok(Some(&column.id));
        }
        if name == source {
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
    Ok(Some(source))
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
