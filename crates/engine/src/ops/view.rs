use anyhow::{Context as _, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use uuid::Uuid;

use crate::analysis::group::{MAX_GROUP_LEVELS, MAX_LABEL_BYTES};
use crate::error::AppError;
use crate::models::{CellKind, ColumnMeta, SavedGroupPanel, ViewState, VIEW_STATE_VERSION};
use crate::ops::query::{QueryFilters, QuerySpec};
use crate::store::ProjectsStore;

/// Result of reading a project's view state.
///
/// `status` distinguishes a missing setting (`missing`) from a saved value the
/// frontend must not overwrite (`unreadable` or `newer`). The caller can show
/// defaults without immediately replacing the saved value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ts_rs::TS)]
#[serde(rename_all = "lowercase")]
pub enum ViewStateStatus {
    Ok,
    Missing,
    Unreadable,
    Newer,
}

impl ViewStateStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Missing => "missing",
            Self::Unreadable => "unreadable",
            Self::Newer => "newer",
        }
    }
}

impl std::fmt::Display for ViewStateStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct ViewStateLoad {
    pub state: Option<ViewState>,
    pub status: ViewStateStatus,
    pub revision: String,
}

const VIEW_STATE_KEY: &str = "view_state";

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct ViewStateRequest {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct SaveViewStatePayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub state: ViewState,
    #[serde(rename = "expectedRevision")]
    #[ts(optional = nullable)]
    pub expected_revision: Option<String>,
}

fn revision(bytes: Option<&[u8]>) -> String {
    bytes.map_or_else(
        || "missing".into(),
        |data| format!("{:x}", Sha256::digest(data)),
    )
}

enum ViewError {
    Unsupported(u32),
    Unreadable,
}

fn decode_view(data: &[u8], columns: &[ColumnMeta]) -> Result<ViewState, ViewError> {
    if !data.trim_ascii_start().starts_with(b"{") {
        return Err(ViewError::Unreadable);
    }
    match serde_json::from_slice::<ViewState>(data) {
        Ok(state) if state.version != VIEW_STATE_VERSION => {
            Err(ViewError::Unsupported(state.version))
        }
        Ok(mut state) => {
            validate_view(&mut state, columns).map_err(|_| ViewError::Unreadable)?;
            Ok(state)
        }
        Err(_) => {
            // A newer schema can introduce fields this reader rejects.
            #[derive(Deserialize)]
            struct Version {
                version: u32,
            }
            match serde_json::from_slice::<Version>(data) {
                Ok(v) if v.version != VIEW_STATE_VERSION => Err(ViewError::Unsupported(v.version)),
                _ => Err(ViewError::Unreadable),
            }
        }
    }
}

/// Loads the reusable view state for one project.
///
/// A missing view is normal for a new project. Unreadable or unsupported
/// saved views are left untouched so the project, its evidence, and its
/// annotations still open.
pub fn load_view_state(
    store: &ProjectsStore,
    request: ViewStateRequest,
) -> Result<ViewStateLoad, AppError> {
    let meta = store
        .try_find(&request.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::NotFound("Project not found.".into()))?;
    let path = store.project_dir(&request.project_id);
    let Some(data) =
        crate::storage::load_setting_bytes(&path, VIEW_STATE_KEY).map_err(AppError::from)?
    else {
        return Ok(ViewStateLoad {
            state: None,
            status: ViewStateStatus::Missing,
            revision: revision(None),
        });
    };

    let (state, status) = match decode_view(&data, &meta.columns) {
        Ok(state) => (Some(state), ViewStateStatus::Ok),
        Err(ViewError::Unsupported(version)) if version > VIEW_STATE_VERSION => {
            (None, ViewStateStatus::Newer)
        }
        Err(_) => (None, ViewStateStatus::Unreadable),
    };
    Ok(ViewStateLoad {
        state,
        status,
        revision: revision(Some(&data)),
    })
}

fn valid_display_format(value: &str) -> bool {
    if value == "iso" {
        return true;
    }
    let Some((sign, offset)) = value.split_at_checked(1) else {
        return false;
    };
    matches!(
        offset.as_bytes(),
        [b'0'..=b'9', b'0'..=b'9', b':', b'0'..=b'5', b'0'..=b'9']
    ) && match sign {
        "+" => offset <= "14:00",
        "-" => offset > "00:00" && offset <= "12:00",
        _ => false,
    }
}

fn valid_format(value: &Value) -> bool {
    use crate::formats::{CompiledFormat, FormatDefinition};
    value.is_object()
        && value.get("examples").is_none_or(|v| {
            v.as_array()
                .is_some_and(|items| items.iter().all(Value::is_object))
        })
        && ["valueGroup", "validation"]
            .iter()
            .all(|key| value.get(key).is_none_or(|v| !v.is_null()))
        && FormatDefinition::deserialize(value)
            .is_ok_and(|definition| CompiledFormat::new(&definition).is_ok())
}

fn normalize_map<T>(
    values: &mut BTreeMap<String, T>,
    known: &HashSet<&str>,
) -> Result<(), AppError> {
    if values
        .keys()
        .any(|id| id.bytes().any(|b| b.is_ascii_uppercase()))
    {
        for (mut id, value) in std::mem::take(values) {
            id.make_ascii_lowercase();
            if values.insert(id, value).is_some() {
                return Err(AppError::InvalidInput("Duplicate view column.".into()));
            }
        }
    }
    if let Some(id) = values.keys().find(|id| !known.contains(id.as_str())) {
        return Err(AppError::NotFound(format!("Unknown view column: {id:?}.")));
    }
    Ok(())
}

fn normalize_column(value: &mut Value, known: &HashSet<&str>) -> bool {
    let Value::String(id) = value else {
        return false;
    };
    id.make_ascii_lowercase();
    known.contains(id.as_str())
}

fn normalize_columns(value: &mut Value, known: &HashSet<&str>) -> bool {
    value
        .as_array_mut()
        .is_some_and(|items| items.iter_mut().all(|id| normalize_column(id, known)))
}

fn unique_id(node: &Value, ids: &mut HashSet<String>) -> bool {
    node["id"]
        .as_str()
        .is_some_and(|id| !id.is_empty() && ids.insert(id.to_owned()))
}

fn valid_cell_types(node: &Value) -> bool {
    let valid = |v: &Value| {
        v.as_str()
            .and_then(crate::models::CellKind::parse)
            .is_some()
    };
    node.get("searchScope").is_none()
        && node["column"] != ""
        && match node.get("sourceValues") {
            Some(values) => values
                .as_array()
                .is_some_and(|v| !v.is_empty() && v.iter().all(valid)),
            None => valid(&node["value"]),
        }
}

fn valid_editor_node(node: &mut Value, ids: &mut HashSet<String>, known: &HashSet<&str>) -> bool {
    if !unique_id(node, ids) {
        return false;
    }
    let leaf = node["negated"].is_boolean();
    match node["type"].as_str() {
        Some("group") => {
            node.pointer_mut("/period/column")
                .is_none_or(|column| normalize_column(column, known))
                && matches!(node["kind"].as_str(), Some("and" | "or"))
                && node["collapsed"].is_boolean()
                && node.get("literalEmpty").is_none_or(|v| v == true)
                && node["children"].as_array_mut().is_some_and(|items| {
                    items
                        .iter_mut()
                        .all(|item| valid_editor_node(item, ids, known))
                })
                && node.get("snippets").is_none_or(|v| {
                    v.as_array().is_some_and(|items| {
                        (items.is_empty() || node["id"] == "root")
                            && items
                                .iter()
                                .all(|item| unique_id(item, ids) && valid_format(&item["format"]))
                    })
                })
        }
        Some("condition") => {
            leaf && (node["column"] == "" || normalize_column(&mut node["column"], known))
                && node["value"].is_string()
                && node["op"].is_string()
                && crate::condition::Op::deserialize(&node["op"]).is_ok()
                && (node["op"] != "kind" || valid_cell_types(node))
                && node.get("exact").is_none_or(Value::is_boolean)
                && node.get("searchScope").is_none_or(|v| v == true)
                && node.get("sourceValues").is_none_or(|values| {
                    Vec::<&str>::deserialize(values)
                        .is_ok_and(|parts| node["value"] == parts.join(","))
                })
        }
        Some("format") => {
            leaf && normalize_columns(&mut node["columns"], known)
                && valid_format(&node["format"])
                && node.get("equals").is_none_or(Value::is_string)
        }
        Some("tag") => leaf && node["tag"].is_string(),
        _ => false,
    }
}

const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

fn normalize_group_columns(columns: &mut [String], known: &HashSet<&str>) -> bool {
    if columns.len() > MAX_GROUP_LEVELS {
        return false;
    }
    let mut seen = HashSet::new();
    columns.iter_mut().all(|id| {
        id.make_ascii_lowercase();
        known.contains(id.as_str()) && seen.insert(id.as_str())
    })
}

fn normalize_group_panel(panel: &mut SavedGroupPanel, known: &HashSet<&str>) -> bool {
    if !normalize_group_columns(&mut panel.columns, known) {
        return false;
    }
    if let Some(id) = &mut panel.time_column {
        id.make_ascii_lowercase();
        if !known.contains(id.as_str()) {
            return false;
        }
    }
    let levels = panel.columns.iter().map(String::as_str).collect();
    if normalize_map(&mut panel.granularities, &levels).is_err() {
        return false;
    }

    // A drilldown can outlive the hierarchy that produced it.
    let Some(filter) = &mut panel.filter else {
        return true;
    };
    let short = |s: &str| !s.is_empty() && s.len() <= 128;
    let mut ids = HashSet::new();
    let selection = &mut filter.selection;
    if filter.ids.is_empty()
        || filter.ids.len() > 3 * MAX_GROUP_LEVELS
        || !filter.ids.iter().all(|id| short(id) && ids.insert(id))
        || selection.path.is_empty()
        || selection.path.len() != selection.columns.len()
        || !normalize_group_columns(&mut selection.columns, known)
    {
        return false;
    }
    let mut bytes = 0;
    selection.path.iter().all(|node| {
        bytes += node.label.len();
        bytes <= MAX_LABEL_BYTES
            && node.value.as_ref().is_none_or(|value| value == &node.label)
            && (!node.quoted || node.value_kind == Some(CellKind::String))
            && (1..=MAX_SAFE_INTEGER).contains(&(node.count as u64))
            && node
                .range
                .as_ref()
                .is_none_or(|range| short(&range.start) && short(&range.end))
    })
}

fn validate_view(state: &mut ViewState, columns: &[ColumnMeta]) -> Result<(), AppError> {
    state.search = crate::search::trim_search_text(&state.search).to_owned();
    crate::search::validate_search_query(&state.search).map_err(AppError::Message)?;
    if state.version != VIEW_STATE_VERSION {
        return Err(AppError::InvalidInput(
            "Unsupported view state version.".into(),
        ));
    }
    if state.logical_row as u64 > MAX_SAFE_INTEGER {
        return Err(AppError::InvalidInput(
            "View row is outside the supported range.".into(),
        ));
    }
    if state
        .column_widths
        .values()
        .chain(state.note_column_width.iter())
        .any(|width| !width.is_finite() || *width <= 0.0)
    {
        return Err(AppError::InvalidInput(
            "View column widths must be positive.".into(),
        ));
    }
    if state
        .column_formats
        .as_ref()
        .is_some_and(|formats| formats.values().any(|value| !valid_display_format(value)))
    {
        return Err(AppError::InvalidInput(
            "Invalid column format. Use iso or a UTC offset from -12:00 to +14:00.".into(),
        ));
    }
    let known: HashSet<_> = columns.iter().map(|column| column.id.as_str()).collect();
    for key in state
        .search_columns
        .iter_mut()
        .chain(state.sort_key.iter_mut())
        .chain(state.hidden_columns.iter_mut())
        .chain(state.column_order.iter_mut().flatten())
        .chain(state.frozen_through.iter_mut().filter(|id| !id.is_empty()))
    {
        key.make_ascii_lowercase();
        if !known.contains(key.as_str()) {
            return Err(AppError::NotFound(format!("Unknown view column: {key:?}.")));
        }
    }
    normalize_map(&mut state.column_widths, &known)?;
    if let Some(formats) = &mut state.column_formats {
        normalize_map(formats, &known)?;
    }
    if state
        .group_panel
        .as_mut()
        .is_some_and(|panel| !normalize_group_panel(panel, &known))
    {
        return Err(AppError::InvalidInput(
            "Invalid grouping settings or unknown grouping column.".into(),
        ));
    }
    if state.condition.as_mut().is_some_and(|root| {
        root["type"] != "group"
            || root["id"] != "root"
            || !valid_editor_node(root, &mut HashSet::new(), &known)
    }) {
        return Err(AppError::InvalidInput(
            "View condition must be a GUI editor group or null.".into(),
        ));
    }
    QuerySpec {
        filters: QueryFilters {
            flag_filter: Some(state.flag_filter.clone()),
            ..Default::default()
        },
        sort_direction: Some(state.sort_direction.clone()),
        ..Default::default()
    }
    .validate_filter()
}

/// Returns the new revision, or None if another writer changed the saved view.
pub fn save_view_state(
    store: &ProjectsStore,
    mut payload: SaveViewStatePayload,
) -> Result<Option<String>, AppError> {
    let meta = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::NotFound("Project not found.".into()))?;
    validate_view(&mut payload.state, &meta.columns)?;
    // Revisions compare stored bytes. The editor tree is the only untyped map.
    if let Some(condition) = &mut payload.state.condition {
        condition.sort_all_objects();
    }
    let bytes = serde_json::to_vec(&payload.state)
        .context("failed to serialize view state")
        .map_err(AppError::from)?;
    let saved = crate::storage::save_setting_bytes_checked(
        &store.project_dir(&payload.project_id),
        VIEW_STATE_KEY,
        &bytes,
        |existing| {
            if payload
                .expected_revision
                .as_deref()
                .is_some_and(|expected| expected != revision(existing))
            {
                return Ok(false);
            }
            if let Some(existing) = existing {
                match decode_view(existing, &meta.columns) {
                    Ok(_) => {}
                    Err(ViewError::Unsupported(version)) => {
                        return Err(AppError::Conflict(format!(
                            "Existing view state uses an unsupported version ({version}); not overwriting."
                        ))
                        .into());
                    }
                    Err(ViewError::Unreadable) => {
                        return Err(AppError::Conflict(
                            "Existing view state is unreadable; not overwriting.".into(),
                        )
                        .into());
                    }
                }
            }
            Ok(true)
        },
    )?;
    Ok(saved.then(|| revision(Some(&bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture_cases() -> Vec<Value> {
        serde_json::from_str(include_str!(
            "../../../../tests/fixtures/view_conditions.json"
        ))
        .unwrap()
    }

    fn fixture_root(case: &mut Value) -> Value {
        let mut root =
            serde_json::json!({"type":"group","id":"root","kind":"and","collapsed":false});
        root.as_object_mut()
            .unwrap()
            .append(case.as_object_mut().unwrap());
        root
    }

    #[test]
    fn saved_conditions_match_the_editor() {
        for mut case in fixture_cases() {
            let expected = case.as_object_mut().unwrap().remove("valid").unwrap();
            let root = fixture_root(&mut case);
            assert_eq!(
                expected,
                valid_editor_node(
                    &mut root.clone(),
                    &mut HashSet::new(),
                    &HashSet::from(["c000001"])
                ),
                "{root}"
            );
        }
    }

    #[test]
    fn saved_conditions_preserve_editor_fields_through_validation() {
        let columns = vec![ColumnMeta {
            id: "c000001".into(),
            label: "c000001".into(),
            source: "c000001".into(),
            source_position: None,
            source_occurrence: None,
            origin: None,
            alias: None,
            order: 0,
        }];
        for mut case in fixture_cases() {
            let valid = case
                .as_object_mut()
                .unwrap()
                .remove("valid")
                .unwrap()
                .as_bool()
                .unwrap();
            let root = fixture_root(&mut case);
            let mut state: ViewState = serde_json::from_value(
                serde_json::json!({"version": VIEW_STATE_VERSION, "condition": root}),
            )
            .unwrap();
            let accepted = validate_view(&mut state, &columns).is_ok();
            assert_eq!(accepted, valid, "{root}");
            if !valid {
                continue;
            }
            let saved = serde_json::to_value(&state).unwrap();
            assert_eq!(
                saved["condition"], root,
                "round trip preserves every editor field: {root}"
            );
        }
    }
}
