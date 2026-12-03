//! Named format catalog commands operate only inside the managed directory.
use serde::Serialize;
use tauri::State;
use trivium_engine::error::AppError;
use trivium_engine::formats::{self, DeleteFormatPayload, FormatCatalogEntry, SaveFormatPayload};
use uuid::Uuid;

use crate::{
    commands::storage_worker::{run_storage, run_storage_read},
    state::AppState,
};

#[tauri::command]
pub async fn list_formats(state: State<'_, AppState>) -> Result<Vec<FormatCatalogEntry>, String> {
    let directory = state.projects.formats_dir();
    run_storage_read(Uuid::nil(), move || formats::list_formats(&directory)).await
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum SaveFormatFailure {
    InvalidDefinition {
        #[serde(rename = "formatError")]
        message: String,
    },
    Other(String),
}

#[tauri::command]
pub async fn save_format(
    state: State<'_, AppState>,
    payload: SaveFormatPayload,
) -> Result<FormatCatalogEntry, SaveFormatFailure> {
    let directory = state.projects.formats_dir();
    run_storage(Uuid::nil(), move || {
        match formats::save_format(&directory, &payload.definition) {
            Err(AppError::InvalidFormatDefinition(message)) => {
                Ok(Err(SaveFormatFailure::InvalidDefinition { message }))
            }
            result => result.map(Ok),
        }
    })
    .await
    .map_err(SaveFormatFailure::Other)?
}

#[tauri::command]
pub async fn delete_format(
    state: State<'_, AppState>,
    payload: DeleteFormatPayload,
) -> Result<(), String> {
    let directory = state.projects.formats_dir();
    run_storage(Uuid::nil(), move || {
        formats::delete_format(&directory, &payload.id)
    })
    .await
}
