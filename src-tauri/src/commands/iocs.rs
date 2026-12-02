use tauri::State;

use crate::commands::storage_worker::run_storage;
use crate::state::AppState;
use trivium_engine::models::IocEntry;
use trivium_engine::ops;
use trivium_engine::ops::iocs::{ExportIocsPayload, ImportIocsPayload, SaveIocsPayload};

/// Normalizes and persists IOC definitions, updating cached counts.
#[tauri::command]
pub async fn save_iocs(state: State<'_, AppState>, payload: SaveIocsPayload) -> Result<(), String> {
    let store = state.projects.clone();
    run_storage(payload.project_id, move || {
        ops::iocs::save_iocs(&store, payload)
    })
    .await
}

/// Imports IOC rules from a CSV, replacing the current set.
#[tauri::command]
pub async fn import_iocs(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    mut payload: ImportIocsPayload,
) -> Result<Vec<IocEntry>, String> {
    let store = state.projects.clone();
    run_storage(payload.project_id, move || {
        payload.path = super::source_access::picker_path(&app, &payload.path)?;
        ops::iocs::import_iocs(&store, payload)
    })
    .await
}

/// Writes the current IOC set to a destination CSV file.
#[tauri::command]
pub async fn export_iocs(
    state: State<'_, AppState>,
    payload: ExportIocsPayload,
) -> Result<(), String> {
    let selection = state.save_destinations.take(
        super::save_destination::SaveKind::Iocs,
        Some(payload.project_id),
        &payload.destination,
    )?;
    let store = state.projects.clone().with_selected_output(selection);
    run_storage(payload.project_id, move || {
        ops::iocs::export_iocs(&store, payload)
    })
    .await
}
