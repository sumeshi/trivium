use anyhow::{bail, Context as _, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use crate::error::AppError;
use crate::models::{ColumnMeta, ViewState, VIEW_STATE_VERSION};
use crate::ops::query::{QueryFilters, QuerySpec};
use crate::store::ProjectsStore;

/// Result of reading a project's view state.
///
/// `status` distinguishes a missing setting (`missing`) from a saved value the
/// frontend must not overwrite (`unreadable` or `newer`). The caller can show
/// defaults without immediately replacing the saved value.
#[derive(Debug, Serialize, ts_rs::TS)]
pub struct ViewStateLoad {
    pub state: Option<ViewState>,
    pub status: String,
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
    #[ts(optional)]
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
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;
    let path = store.project_dir(&request.project_id);
    let Some(data) =
        crate::storage::load_setting_bytes(&path, VIEW_STATE_KEY).map_err(AppError::from)?
    else {
        return Ok(ViewStateLoad {
            state: None,
            status: "missing".to_string(),
            revision: revision(None),
        });
    };

    let (state, status) = match decode_view(&data, &meta.columns) {
        Ok(state) => (Some(state), "ok"),
        Err(ViewError::Unsupported(version)) if version > VIEW_STATE_VERSION => (None, "newer"),
        Err(_) => (None, "unreadable"),
    };
    Ok(ViewStateLoad {
        state,
        status: status.into(),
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

fn strings(value: &Value) -> bool {
    value
        .as_array()
        .is_some_and(|items| items.iter().all(Value::is_string))
}

fn valid_format(value: &Value) -> bool {
    use crate::formats::FormatDefinition;
    value.is_object()
        && value.get("examples").is_none_or(|v| {
            v.as_array()
                .is_some_and(|items| items.iter().all(Value::is_object))
        })
        && ["valueGroup", "validation"]
            .iter()
            .all(|key| value.get(key).is_none_or(|v| !v.is_null()))
        && FormatDefinition::deserialize(value).is_ok_and(|f| {
            f.schema_version == 1 && !f.id.trim().is_empty() && !f.name.trim().is_empty()
        })
}

fn normalize_map<T>(values: &mut HashMap<String, T>) -> Result<(), AppError> {
    if values
        .keys()
        .any(|id| id.bytes().any(|b| b.is_ascii_uppercase()))
    {
        for (mut id, value) in std::mem::take(values) {
            id.make_ascii_lowercase();
            if values.insert(id, value).is_some() {
                return Err(AppError::Message("Duplicate view column.".into()));
            }
        }
    }
    Ok(())
}

fn normalize_column(value: &mut Value) {
    if let Value::String(id) = value {
        id.make_ascii_lowercase();
    }
}

fn normalize_columns(value: &mut Value) {
    if let Some(columns) = value.as_array_mut() {
        columns.iter_mut().for_each(normalize_column);
    }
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

fn valid_editor_node(node: &mut Value, ids: &mut HashSet<String>) -> bool {
    if !unique_id(node, ids) {
        return false;
    }
    let leaf = node["negated"].is_boolean();
    match node["type"].as_str() {
        Some("group") => {
            if let Some(column) = node.pointer_mut("/period/column") {
                normalize_column(column);
            }
            matches!(node["kind"].as_str(), Some("and" | "or"))
                && node["collapsed"].is_boolean()
                && node.get("literalEmpty").is_none_or(|v| v == true)
                && node["children"]
                    .as_array_mut()
                    .is_some_and(|items| items.iter_mut().all(|item| valid_editor_node(item, ids)))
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
            normalize_column(&mut node["column"]);
            leaf && node["column"].is_string()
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
            normalize_columns(&mut node["columns"]);
            leaf && strings(&node["columns"])
                && valid_format(&node["format"])
                && node.get("equals").is_none_or(Value::is_string)
        }
        Some("tag") => leaf && node["tag"].is_string(),
        _ => false,
    }
}

fn normalize_view_columns(state: &mut ViewState) -> Result<(), AppError> {
    for id in state
        .hidden_columns
        .iter_mut()
        .chain(state.column_order.iter_mut().flatten())
        .chain(state.frozen_through.iter_mut())
    {
        id.make_ascii_lowercase();
    }
    normalize_map(&mut state.column_widths)?;
    if let Some(formats) = &mut state.column_formats {
        normalize_map(formats)?;
    }
    if let Some(panel) = &mut state.group_panel {
        for path in ["/columns", "/filter/selection/columns"] {
            if let Some(columns) = panel.pointer_mut(path) {
                normalize_columns(columns);
            }
        }
        if let Some(column) = panel.get_mut("timeColumn") {
            normalize_column(column);
        }
        if let Some(map) = panel
            .get_mut("granularities")
            .and_then(Value::as_object_mut)
        {
            for (mut id, granularity) in std::mem::take(map) {
                id.make_ascii_lowercase();
                if map.insert(id, granularity).is_some() {
                    return Err(AppError::Message("Duplicate grouping column.".into()));
                }
            }
        }
    }
    Ok(())
}

fn validate_view(state: &mut ViewState, columns: &[ColumnMeta]) -> Result<(), AppError> {
    if state.version != VIEW_STATE_VERSION {
        return Err(AppError::Message("Unsupported view state version.".into()));
    }
    if state.logical_row as u64 > (1 << 53) - 1 {
        return Err(AppError::Message(
            "View row is outside the supported range.".into(),
        ));
    }
    if state
        .column_widths
        .values()
        .chain(state.note_column_width.iter())
        .any(|width| !width.is_finite() || *width <= 0.0)
    {
        return Err(AppError::Message(
            "View column widths must be positive.".into(),
        ));
    }
    if state
        .column_formats
        .as_ref()
        .is_some_and(|formats| formats.values().any(|value| !valid_display_format(value)))
    {
        return Err(AppError::Message(
            "Invalid column format. Use iso or a UTC offset from -12:00 to +14:00.".into(),
        ));
    }
    for key in state
        .search_columns
        .iter_mut()
        .chain(state.sort_key.iter_mut())
    {
        key.make_ascii_lowercase();
        if !columns.iter().any(|column| column.id == *key) {
            return Err(AppError::Message(format!("Unknown view column: {key:?}.")));
        }
    }
    normalize_view_columns(state)?;
    if state.condition.as_mut().is_some_and(|root| {
        root["type"] != "group"
            || root["id"] != "root"
            || !valid_editor_node(root, &mut HashSet::new())
    }) {
        return Err(AppError::Message(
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
    payload.state.search = crate::search::trim_search_text(&payload.state.search).to_owned();
    let meta = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;
    validate_view(&mut payload.state, &meta.columns)?;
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
                    Err(ViewError::Unsupported(version)) => bail!(
                        "Existing view state uses an unsupported version ({version}); not overwriting."
                    ),
                    Err(ViewError::Unreadable) => bail!("Existing view state is unreadable; not overwriting."),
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

    #[test]
    fn saved_conditions_match_the_editor() {
        let cases: Vec<Value> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/view_conditions.json"
        ))
        .unwrap();
        for mut case in cases {
            let expected = case.as_object_mut().unwrap().remove("valid").unwrap();
            let mut root =
                serde_json::json!({"type":"group","id":"root","kind":"and","collapsed":false});
            root.as_object_mut()
                .unwrap()
                .append(case.as_object_mut().unwrap());
            assert_eq!(
                expected,
                valid_editor_node(&mut root, &mut HashSet::new()),
                "{root}"
            );
        }
    }
}
