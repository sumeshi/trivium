use tauri::State;

use crate::commands::storage_worker::run_storage;
use crate::state::AppState;
use trivium_engine::error::AppError;
use trivium_engine::models::UpdateFlagResponse;
use trivium_engine::ops::flags::{update_annotation_checked, UpdateAnnotationRequest};

/// Applies or clears a user flag for a single row and updates counters.
#[tauri::command]
pub async fn update_flag(
    state: State<'_, AppState>,
    payload: UpdateAnnotationRequest,
) -> Result<UpdateFlagResponse, String> {
    let store = state.projects.clone();
    run_storage(payload.edit.project_id, move || {
        // A stale draft is a rejected edit, not a failed storage write.
        match update_annotation_checked(&store, payload) {
            Err(error @ AppError::MemoConflict) => Ok(Err(error.to_string())),
            result => result.map(Ok),
        }
    })
    .await?
}
