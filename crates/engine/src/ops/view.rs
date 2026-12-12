use anyhow::{bail, Context as _, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::AppError;
use crate::models::{ViewState, VIEW_STATE_VERSION};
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
}

enum ViewError {
    Unsupported(u32),
    Unreadable,
}

fn decode_view(data: &[u8]) -> Result<ViewState, ViewError> {
    if !data.trim_ascii_start().starts_with(b"{") {
        return Err(ViewError::Unreadable);
    }
    match serde_json::from_slice::<ViewState>(data) {
        Ok(state) if state.version != VIEW_STATE_VERSION => {
            Err(ViewError::Unsupported(state.version))
        }
        Ok(mut state) => {
            // Earlier partial saves stored an omitted flag filter as an empty string.
            if state.flag_filter.is_empty() {
                state.flag_filter = "all".into();
            }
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
    if store
        .try_find(&request.project_id)
        .map_err(AppError::from)?
        .is_none()
    {
        return Err(AppError::Message("Project not found.".into()));
    }
    let path = store.project_dir(&request.project_id);
    let Some(data) =
        crate::storage::load_setting_bytes(&path, VIEW_STATE_KEY).map_err(AppError::from)?
    else {
        return Ok(ViewStateLoad {
            state: None,
            status: "missing".to_string(),
        });
    };

    let (state, status) = match decode_view(&data) {
        Ok(state) => (Some(state), "ok"),
        Err(ViewError::Unsupported(version)) if version > VIEW_STATE_VERSION => (None, "newer"),
        Err(_) => (None, "unreadable"),
    };
    Ok(ViewStateLoad {
        state,
        status: status.into(),
    })
}

/// Persists the view atomically, preserving unreadable and newer saved state.
pub fn save_view_state(
    store: &ProjectsStore,
    payload: SaveViewStatePayload,
) -> Result<(), AppError> {
    if payload.state.version != VIEW_STATE_VERSION {
        return Err(AppError::Message("Unsupported view state version.".into()));
    }
    QuerySpec {
        filters: QueryFilters {
            flag_filter: Some(payload.state.flag_filter.clone()),
            ..Default::default()
        },
        sort_direction: Some(payload.state.sort_direction.clone()),
        ..Default::default()
    }
    .validate_filter()?;
    if store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
        .is_none()
    {
        return Err(AppError::Message("Project not found.".into()));
    }
    let bytes = serde_json::to_vec(&payload.state)
        .context("failed to serialize view state")
        .map_err(AppError::from)?;
    crate::storage::save_setting_bytes_checked(
        &store.project_dir(&payload.project_id),
        VIEW_STATE_KEY,
        &bytes,
        |existing| {
            if let Some(existing) = existing {
                match decode_view(existing) {
                    Ok(_) => {}
                    Err(ViewError::Unsupported(version)) => bail!(
                        "Existing view state uses an unsupported version ({version}); not overwriting."
                    ),
                    Err(ViewError::Unreadable) => bail!("Existing view state is unreadable; not overwriting."),
                }
            }
            Ok(())
        },
    )
    .map_err(AppError::from)
}
