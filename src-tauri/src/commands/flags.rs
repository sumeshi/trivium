use tauri::State;

use crate::commands::storage_worker::run_storage;
use crate::state::AppState;
use trivium_engine::models::UpdateFlagResponse;
use trivium_engine::ops;
use trivium_engine::ops::flags::UpdateAnnotationPayload;

/// Applies or clears a user flag for a single row and updates counters.
#[tauri::command]
pub async fn update_flag(
    state: State<'_, AppState>,
    payload: UpdateAnnotationPayload,
) -> Result<UpdateFlagResponse, String> {
    let store = state.projects.clone();
    run_storage(payload.project_id, move || {
        ops::flags::update_annotation(&store, payload)
    })
    .await
}
