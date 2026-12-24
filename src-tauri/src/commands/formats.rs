//! Named format catalog commands operate only inside the managed directory.
use tauri::State;
use trivium_engine::formats::{
    self, DeleteFormatPayload, FormatCatalog, FormatCatalogEntry, SaveFormatPayload,
};
use uuid::Uuid;

use crate::{
    commands::storage_worker::{run_storage_read, run_storage_write, StorageWriteFailure},
    state::AppState,
};

#[tauri::command]
pub async fn list_formats(state: State<'_, AppState>) -> Result<FormatCatalog, String> {
    let directory = state.projects.formats_dir();
    run_storage_read(Uuid::nil(), move || formats::list_formats(&directory)).await
}

#[tauri::command]
pub async fn save_format(
    state: State<'_, AppState>,
    payload: SaveFormatPayload,
) -> Result<FormatCatalogEntry, StorageWriteFailure> {
    let directory = state.projects.formats_dir();
    run_storage_write(Uuid::nil(), move || {
        formats::save_format(&directory, &payload.definition, payload.expected.as_ref())
    })
    .await
}

#[tauri::command]
pub async fn delete_format(
    state: State<'_, AppState>,
    payload: DeleteFormatPayload,
) -> Result<(), StorageWriteFailure> {
    let directory = state.projects.formats_dir();
    run_storage_write(Uuid::nil(), move || {
        formats::delete_format(&directory, &payload.expected)
    })
    .await
}
