use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use anyhow::Context as _;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::query::{resolve_search_column, QuerySpec};
use crate::condition::{Node, Op, PreparedNode};
use crate::error::AppError;
use crate::export::atomic::{validate_destination, write_atomically};
use crate::jobs::JobContext;
use crate::models::{ColumnMeta, ProjectMeta};
use crate::project_io::ProjectColumns;
use crate::search::{fold_case, is_tag_scope, search_scopes};
use crate::store::ProjectsStore;

mod file;

/// A filter snapshot describes every filter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PresetFilters {
    pub search: String,
    pub search_columns: Vec<String>,
    pub flag_filter: String,
    pub bookmarked_only: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PresetFile {
    pub version: u32,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub condition: Option<Node>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filters: Option<PresetFilters>,
    #[serde(default, rename = "hiddenColumns")]
    pub hidden_columns: Vec<String>,
    #[serde(default, rename = "sortKey")]
    pub sort_key: Option<String>,
    #[serde(default, rename = "sortDirection")]
    pub sort_direction: Option<String>,
    #[serde(
        default,
        rename = "columnOrder",
        skip_serializing_if = "Option::is_none"
    )]
    pub column_order: Option<Vec<String>>,
    #[serde(
        default,
        rename = "columnWidths",
        skip_serializing_if = "Option::is_none"
    )]
    pub column_widths: Option<HashMap<String, f64>>,
    /// Source identities make v2 presets portable across reordered columns.
    #[serde(default)]
    pub columns: Vec<ColumnMeta>,
}

#[derive(Debug, Deserialize)]
pub struct SavePresetPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub name: Option<String>,
    #[serde(default)]
    pub condition: Option<Node>,
    #[serde(default)]
    pub filters: Option<PresetFilters>,
    #[serde(default, rename = "hiddenColumns")]
    pub hidden_columns: Vec<String>,
    #[serde(default, rename = "sortKey")]
    pub sort_key: Option<String>,
    #[serde(default, rename = "sortDirection")]
    pub sort_direction: Option<String>,
    #[serde(default, rename = "columnOrder")]
    pub column_order: Option<Vec<String>>,
    #[serde(default, rename = "columnWidths")]
    pub column_widths: Option<HashMap<String, f64>>,
    pub destination: String,
    #[serde(default, rename = "allowOverwrite")]
    pub allow_overwrite: bool,
}

#[derive(Debug, Deserialize)]
pub struct LoadPresetPayload {
    #[serde(default, rename = "projectId")]
    pub project_id: Option<Uuid>,
    /// Path to the preset file to read.
    pub source: String,
}

#[derive(Debug, Serialize)]
pub struct PresetData {
    pub name: Option<String>,
    pub condition: Option<Node>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filters: Option<PresetFilters>,
    #[serde(rename = "hiddenColumns")]
    pub hidden_columns: Vec<String>,
    #[serde(rename = "sortKey")]
    pub sort_key: Option<String>,
    #[serde(rename = "sortDirection")]
    pub sort_direction: Option<String>,
    #[serde(rename = "columnOrder", skip_serializing_if = "Option::is_none")]
    pub column_order: Option<Vec<String>>,
    #[serde(rename = "columnWidths", skip_serializing_if = "Option::is_none")]
    pub column_widths: Option<HashMap<String, f64>>,
    /// References in rules, columns, layout or sorting that could not be
    /// resolved. Empty when no project id was supplied.
    #[serde(default)]
    pub unknown_columns: Vec<String>,
}

/// Collects explicit column references. An unscoped rule uses Search in at runtime.
pub fn extract_columns(node: &Node) -> Vec<String> {
    node.columns()
        .into_iter()
        .filter(|column| !column.is_empty())
        .map(str::to_string)
        .collect()
}

/// Writes the current view as a portable preset file.
pub fn save_preset(store: &ProjectsStore, payload: SavePresetPayload) -> Result<(), AppError> {
    let meta = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;

    let preset = PresetFile {
        version: 2,
        name: payload.name,
        condition: payload.condition,
        filters: payload.filters,
        hidden_columns: payload.hidden_columns,
        sort_key: payload.sort_key,
        sort_direction: payload.sort_direction,
        column_order: payload.column_order,
        column_widths: payload.column_widths,
        columns: project_columns(store, &meta)?,
    };
    validate_preset(&preset)?;
    let destination = PathBuf::from(&payload.destination);
    write_atomically(
        &destination,
        &JobContext::none(),
        || validate_destination(&destination, store, payload.allow_overwrite),
        |_, writer| file::write(&preset, writer),
    )
}

/// Reads a preset file and reports columns unknown to the selected project.
pub fn load_preset(
    store: &ProjectsStore,
    payload: LoadPresetPayload,
) -> Result<PresetData, AppError> {
    let path = PathBuf::from(&payload.source);
    let data = file::read(&path)?;
    let json = data.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(&data);
    let mut preset: PresetFile = serde_json::from_slice(json)
        .with_context(|| format!("failed to parse preset {}", payload.source))
        .map_err(AppError::from)?;
    if preset.version != 2 {
        return Err(AppError::Message("Unsupported preset version.".into()));
    }
    validate_preset(&preset)?;

    let unknown_columns = match payload.project_id {
        Some(id) => {
            let meta = store
                .try_find(&id)
                .map_err(AppError::from)?
                .ok_or_else(|| AppError::Message("Project not found.".into()))?;
            resolve_columns(&mut preset, &project_columns(store, &meta)?)?
        }
        None => Vec::new(),
    };

    Ok(PresetData {
        name: preset.name,
        condition: preset.condition,
        filters: preset.filters,
        hidden_columns: preset.hidden_columns,
        sort_key: preset.sort_key,
        sort_direction: preset.sort_direction,
        column_order: preset.column_order,
        column_widths: preset.column_widths,
        unknown_columns,
    })
}

fn project_columns(store: &ProjectsStore, meta: &ProjectMeta) -> Result<Vec<ColumnMeta>, AppError> {
    let parquet_path = store.project_dir(&meta.id).join("data.parquet");
    if !parquet_path.exists() {
        return Err(AppError::Message("Project data file missing.".into()));
    }
    Ok(ProjectColumns::from_meta(meta).columns().to_vec())
}

fn resolve_columns(
    preset: &mut PresetFile,
    target: &[ColumnMeta],
) -> Result<Vec<String>, AppError> {
    let same_sources = preset
        .columns
        .iter()
        .map(|column| &column.source)
        .eq(target.iter().map(|column| &column.source));
    let joined_scope = if same_sources {
        None
    } else {
        remap_implicit_join_order(preset, target)?
    };
    if let Some(filters) = &preset.filters {
        let original =
            (!same_sources && !preset.columns.is_empty()).then_some(preset.columns.as_slice());
        validate_qualified_search(&filters.search, target, original)?;
    }
    let mut references = preset
        .condition
        .as_ref()
        .map(extract_columns)
        .unwrap_or_default();
    references.extend(preset.hidden_columns.iter().cloned());
    references.extend(
        preset
            .filters
            .iter()
            .flat_map(|filters| filters.search_columns.iter())
            .cloned(),
    );
    references.extend(preset.sort_key.iter().cloned());
    references.extend(preset.column_order.iter().flatten().cloned());
    references.extend(
        preset
            .column_widths
            .iter()
            .flat_map(|widths| widths.keys())
            .cloned(),
    );
    let mut ids = HashSet::new();
    if preset
        .columns
        .iter()
        .any(|column| !ids.insert(column.id.to_lowercase()))
    {
        return Err(AppError::Message("Invalid preset column mapping.".into()));
    }
    let mut mapping = HashMap::new();
    let mut missing = Vec::new();
    for reference in references {
        let key = reference.to_lowercase();
        let resolved = if let Some(index) = preset
            .columns
            .iter()
            .position(|column| column.id.to_lowercase() == key)
        {
            let source = &preset.columns[index].source;
            if same_sources {
                Some(&target[index])
            } else {
                let mut matches = target.iter().filter(|column| &column.source == source);
                let first = matches.next();
                if first.is_none()
                    || matches.next().is_some()
                    || preset
                        .columns
                        .iter()
                        .filter(|column| &column.source == source)
                        .count()
                        != 1
                {
                    return Err(AppError::Message(format!(
                        "Preset column is missing or ambiguous: {source}"
                    )));
                }
                first
            }
        } else {
            None
        };
        if let Some(column) = resolved {
            mapping.insert(reference, column.id.clone());
        } else {
            missing.push(reference);
        }
    }
    let remap = |column: &mut String| {
        if let Some(id) = mapping.get(column.as_str()) {
            column.clone_from(id);
        }
    };
    if let Some(condition) = &mut preset.condition {
        remap_condition(condition, &remap);
    }
    for column in &mut preset.hidden_columns {
        remap(column);
    }
    if let Some(filters) = &mut preset.filters {
        if let Some(columns) = joined_scope {
            filters.search_columns = columns;
        } else {
            filters.search_columns.iter_mut().for_each(&remap);
        }
    }
    if let Some(column) = &mut preset.sort_key {
        remap(column);
    }
    if let Some(order) = &mut preset.column_order {
        order.iter_mut().for_each(&remap);
    }
    if let Some(widths) = &mut preset.column_widths {
        *widths = std::mem::take(widths)
            .into_iter()
            .map(|(mut column, width)| {
                remap(&mut column);
                (column, width)
            })
            .collect();
    }
    missing.sort();
    missing.dedup();
    Ok(missing)
}

fn remap_implicit_join_order(
    preset: &PresetFile,
    target: &[ColumnMeta],
) -> Result<Option<Vec<String>>, AppError> {
    if !preset
        .filters
        .as_ref()
        .is_some_and(|filters| filters.search_columns.is_empty())
        || !preset.condition.as_ref().is_some_and(joins_source)
    {
        return Ok(None);
    }
    let mut targets = HashMap::new();
    for column in target {
        targets
            .entry(column.source.as_str())
            .and_modify(|known| *known = None)
            .or_insert(Some(column.id.as_str()));
    }

    // An all-column scope stays all columns. Join shared fields in the saved
    // order, then any newly introduced fields in destination order.
    let mut used = HashSet::new();
    let mut ordered = Vec::with_capacity(target.len());
    for column in &preset.columns {
        let Some(id) = targets.get(column.source.as_str()) else {
            continue;
        };
        let Some(id) = id.filter(|id| used.insert(*id)) else {
            return Err(AppError::Message(format!(
                "Preset join column is ambiguous: {}",
                column.source
            )));
        };
        ordered.push(id);
    }
    ordered.extend(
        target
            .iter()
            .map(|column| column.id.as_str())
            .filter(|id| !used.contains(id)),
    );
    Ok(ordered
        .iter()
        .copied()
        .ne(target.iter().map(|column| column.id.as_str()))
        .then(|| ordered.into_iter().map(str::to_owned).collect()))
}

fn joins_source(node: &Node) -> bool {
    match node {
        Node::Condition(condition) => condition.column.is_empty() && condition.op != Op::Contains,
        Node::Group(group) => group.children.iter().any(joins_source),
        Node::Format(_) | Node::Tag(_) => false,
    }
}

fn validate_preset(preset: &PresetFile) -> Result<(), AppError> {
    if let Some(condition) = &preset.condition {
        PreparedNode::prepare(condition)?;
    }
    let unique_columns = |columns: Vec<&str>| {
        let mut seen = HashSet::new();
        columns
            .into_iter()
            .all(|column| !column.trim().is_empty() && seen.insert(column.to_lowercase()))
    };
    let filters = preset.filters.as_ref();
    QuerySpec {
        sort_direction: preset.sort_direction.clone(),
        search: filters.map(|filters| filters.search.clone()),
        flag_filter: filters.map(|filters| filters.flag_filter.clone()),
        ..QuerySpec::default()
    }
    .validate_filter()?;
    if let Some(filters) = filters {
        if !unique_columns(filters.search_columns.iter().map(String::as_str).collect()) {
            return Err(AppError::Message("Invalid preset search columns.".into()));
        }
        if !preset.columns.is_empty() {
            validate_qualified_search(&filters.search, &preset.columns, None)?;
        }
    }
    if let Some(order) = &preset.column_order {
        if !unique_columns(order.iter().map(String::as_str).collect()) {
            return Err(AppError::Message("Invalid preset column order.".into()));
        }
    }
    if let Some(widths) = &preset.column_widths {
        if !unique_columns(widths.keys().map(String::as_str).collect())
            || widths
                .values()
                .any(|width| !width.is_finite() || *width <= 0.0)
        {
            return Err(AppError::Message("Invalid preset column widths.".into()));
        }
    }
    Ok(())
}

/// Reuse the query's binding rules without changing the user's search text.
fn validate_qualified_search(
    search: &str,
    columns: &[ColumnMeta],
    original: Option<&[ColumnMeta]>,
) -> Result<(), AppError> {
    let mut checked = HashSet::new();
    for scope in search_scopes(search) {
        let column = scope.name;
        if column.is_empty() || is_tag_scope(column) || !checked.insert(column.to_owned()) {
            continue;
        }
        let actual = resolve_search_column(column, columns)?
            .ok_or_else(|| AppError::Message(format!("Unknown preset search column: {column}")))?;
        let Some(original) = original else {
            continue;
        };
        let saved = resolve_search_column(column, original)?
            .ok_or_else(|| AppError::Message(format!("Unknown preset search column: {column}")))?;
        let positional =
            actual.id.eq_ignore_ascii_case(column) || saved.id.eq_ignore_ascii_case(column);
        if actual.source != saved.source
            && (positional || !same_named_search_source(saved, actual, original, columns))
        {
            return Err(AppError::Message(format!(
                "Preset search column {column} refers to a different source. Use source column names."
            )));
        }
        if !positional && !saved.source.is_empty() {
            continue;
        }
        if [original, columns].iter().any(|schema| {
            schema
                .iter()
                .filter(|field| field.source == saved.source)
                .nth(1)
                .is_some()
        }) {
            return Err(AppError::Message(format!(
                "Preset search column {column} is ambiguous after the source columns changed."
            )));
        }
    }
    Ok(())
}

fn same_named_search_source(
    saved: &ColumnMeta,
    actual: &ColumnMeta,
    original: &[ColumnMeta],
    target: &[ColumnMeta],
) -> bool {
    let saved_source = fold_case(&saved.source);
    let actual_source = fold_case(&actual.source);
    if saved_source == actual_source {
        return true;
    }
    let label = fold_case(&saved.label);
    if label.is_empty() || label.starts_with('/') || label != fold_case(&actual.label) {
        return false;
    }
    let is_pointer_for_label = |source: &str| source.strip_prefix('/') == Some(label.as_ref());
    let csv_and_pointer = (saved_source == label && is_pointer_for_label(&actual_source))
        || (actual_source == label && is_pointer_for_label(&saved_source));
    // CSV headings and JSON pointer labels can name the same field. A schema
    // containing both representations makes that correspondence ambiguous.
    csv_and_pointer
        && !original
            .iter()
            .any(|column| fold_case(&column.source) == actual_source)
        && !target
            .iter()
            .any(|column| fold_case(&column.source) == saved_source)
}

fn remap_condition(node: &mut Node, remap: &impl Fn(&mut String)) {
    match node {
        Node::Condition(condition) => remap(&mut condition.column),
        Node::Format(condition) => condition.columns.iter_mut().for_each(remap),
        Node::Tag(_) => {}
        Node::Group(group) => {
            for child in &mut group.children {
                remap_condition(child, remap);
            }
        }
    }
}
