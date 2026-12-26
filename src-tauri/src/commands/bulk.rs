use tauri::State;

use crate::commands::job::run_job_with_request_failure;
use crate::commands::storage_worker::StorageWriteFailure;
use crate::state::AppState;
use trivium_engine::jobs::JobKind;
use trivium_engine::ops;
use trivium_engine::ops::bulk::{
    BulkApplied, BulkApplyRequest, BulkCount, BulkPreviewRequest, BulkUndoPayload,
};

/// Counts the rows a bulk update would touch.
#[tauri::command]
pub async fn bulk_preview(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: BulkPreviewRequest,
    request_id: Option<String>,
) -> Result<BulkCount, StorageWriteFailure> {
    let store = state.projects.clone();
    let project_id = Some(payload.action.project_id);
    run_job_with_request_failure(app, JobKind::Analysis, project_id, request_id, move |job| {
        ops::bulk::bulk_preview_with_job(&store, payload, &job)
    })
    .await
}

/// Applies a bulk flag/memo change over the resolved target rows.
#[tauri::command]
pub async fn bulk_update(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: BulkApplyRequest,
    request_id: Option<String>,
) -> Result<BulkApplied, StorageWriteFailure> {
    let store = state.projects.clone();
    let project_id = Some(payload.action.edit.project_id);
    run_job_with_request_failure(app, JobKind::Mutation, project_id, request_id, move |job| {
        ops::bulk::bulk_update_with_job(&store, payload, &job)
    })
    .await
}

/// Restores the rows touched by the last bulk update.
#[tauri::command]
pub async fn bulk_undo(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: BulkUndoPayload,
    expected_annotations: trivium_engine::storage::AnnotationVersion,
    request_id: Option<String>,
) -> Result<BulkApplied, StorageWriteFailure> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request_failure(app, JobKind::Mutation, project_id, request_id, move |job| {
        ops::bulk::bulk_undo_with_job(&store, payload, Some(expected_annotations), &job)
    })
    .await
}
