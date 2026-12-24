use tauri::State;

use crate::commands::storage_worker::{run_storage_write, StorageWriteFailure};
use crate::state::AppState;
use trivium_engine::models::UpdateFlagResponse;
use trivium_engine::ops::flags::{update_annotation_checked, UpdateAnnotationRequest};

/// Applies or clears a user flag for a single row and updates counters.
#[tauri::command]
pub async fn update_flag(
    state: State<'_, AppState>,
    payload: UpdateAnnotationRequest,
) -> Result<UpdateFlagResponse, StorageWriteFailure> {
    let store = state.projects.clone();
    run_storage_write(payload.edit.project_id, move || {
        update_annotation_checked(&store, payload)
    })
    .await
}
