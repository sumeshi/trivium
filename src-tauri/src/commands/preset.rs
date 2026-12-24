use tauri::State;

use crate::commands::storage_worker::{run_storage_read, run_storage_write, StorageWriteFailure};
use crate::state::AppState;
use trivium_engine::ops;
use trivium_engine::ops::preset::{LoadPresetPayload, PresetData, SavePresetPayload};

/// Writes the current view as a portable preset file.
#[tauri::command]
pub async fn save_preset(
    state: State<'_, AppState>,
    payload: SavePresetPayload,
) -> Result<(), StorageWriteFailure> {
    let selection = state
        .save_destinations
        .take(
            super::save_destination::SaveKind::Preset,
            Some(payload.project_id),
            &payload.destination,
        )
        .map_err(StorageWriteFailure::rejected)?;
    let store = state.projects.clone().with_selected_output(selection);
    run_storage_write(payload.project_id, move || {
        ops::preset::save_preset(&store, payload)
    })
    .await
}

/// Reads a preset file and reports columns unknown to the selected project.
#[tauri::command]
pub async fn load_preset(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    mut payload: LoadPresetPayload,
) -> Result<PresetData, String> {
    let store = state.projects.clone();
    run_storage_read(payload.project_id.unwrap_or_default(), move || {
        payload.source = super::source_access::picker_path(
            &app,
            &payload.source,
            super::source_access::PickerKind::Preset,
        )?;
        ops::preset::load_preset(&store, payload)
    })
    .await
}
