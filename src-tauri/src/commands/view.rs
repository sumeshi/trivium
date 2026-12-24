use tauri::State;

use crate::commands::storage_worker::{run_storage_read, run_storage_write, StorageWriteFailure};
use crate::state::AppState;
use trivium_engine::ops;
use trivium_engine::ops::view::{SaveViewStatePayload, ViewStateLoad, ViewStateRequest};

/// Loads the rebuildable view state for a project.
#[tauri::command]
pub async fn load_view_state(
    state: State<'_, AppState>,
    request: ViewStateRequest,
) -> Result<ViewStateLoad, String> {
    let store = state.projects.clone();
    run_storage_read(request.project_id, move || {
        ops::view::load_view_state(&store, request)
    })
    .await
}

/// Persists the rebuildable view state separately from annotations.
#[tauri::command]
pub async fn save_view_state(
    state: State<'_, AppState>,
    payload: SaveViewStatePayload,
) -> Result<Option<String>, StorageWriteFailure> {
    let store = state.projects.clone();
    run_storage_write(payload.project_id, move || {
        ops::view::save_view_state(&store, payload)
    })
    .await
}
