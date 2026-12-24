use tauri::State;

use crate::commands::job::run_job_with_request_failure;
use crate::commands::storage_worker::StorageWriteFailure;
use crate::state::AppState;
use trivium_engine::jobs::JobKind;
use trivium_engine::ops;
use trivium_engine::ops::export::{ExportProjectPayload, ExportResult};
use trivium_engine::ops::rows::ResultRequest;

/// Exports the project data with derived trivium columns to a CSV file.
///
/// The export and its row resolution run on the blocking pool. The result
/// reports the written row count, output headers, and non-fatal warnings.
#[tauri::command]
pub async fn export_project(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ResultRequest<ExportProjectPayload>,
    request_id: Option<String>,
) -> Result<ExportResult, StorageWriteFailure> {
    let selection = state
        .save_destinations
        .take(
            super::save_destination::SaveKind::Project,
            Some(payload.action.project_id),
            &payload.action.destination,
        )
        .map_err(StorageWriteFailure::rejected)?;
    let store = state.projects.clone().with_selected_output(selection);
    let project_id = Some(payload.action.project_id);
    run_job_with_request_failure(app, JobKind::Export, project_id, request_id, move |job| {
        ops::export::export_project_with_job(&store, payload, &job)
    })
    .await
}
