use serde::Serialize;
use tauri::State;

use crate::commands::job::run_job_with_request;
use crate::state::AppState;
use trivium_engine::error::AppError;
use trivium_engine::jobs::JobKind;
use trivium_engine::ops;
use trivium_engine::ops::bulk::{BulkAnnotatePayload, BulkApplied, BulkCount, BulkUndoPayload};
use trivium_engine::ops::rows::ResultRequest;

/// Counts the rows a bulk update would touch.
#[tauri::command]
pub async fn bulk_preview(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ResultRequest<BulkAnnotatePayload>,
    request_id: Option<String>,
) -> Result<BulkCount, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.action.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        ops::bulk::bulk_preview_in_result(&store, payload, &job)
    })
    .await
}

/// Applies a bulk flag/memo change over the resolved target rows.
#[tauri::command]
pub async fn bulk_update(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ResultRequest<BulkAnnotatePayload>,
    request_id: Option<String>,
) -> Result<BulkApplied, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.action.project_id);
    run_job_with_request(app, JobKind::Mutation, project_id, request_id, move |job| {
        ops::bulk::bulk_update_in_result(&store, payload, &job)
    })
    .await
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum BulkUndoFailure {
    Rejected {
        #[serde(rename = "undoRejection")]
        message: String,
    },
    Other(String),
}

/// Restores the rows touched by the last bulk update.
#[tauri::command]
pub async fn bulk_undo(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: BulkUndoPayload,
    request_id: Option<String>,
) -> Result<BulkApplied, BulkUndoFailure> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Mutation, project_id, request_id, move |job| {
        match ops::bulk::bulk_undo_with_job(&store, payload, &job) {
            Err(AppError::BulkUndoRejected(rejection)) => Ok(Err(BulkUndoFailure::Rejected {
                message: rejection.to_string(),
            })),
            result => result.map(Ok),
        }
    })
    .await
    .map_err(BulkUndoFailure::Other)?
}
