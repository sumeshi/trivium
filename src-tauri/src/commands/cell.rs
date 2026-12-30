use tauri::State;

use crate::commands::job::run_job_with_request;
use crate::state::AppState;
use trivium_engine::jobs::JobKind;
use trivium_engine::ops;
use trivium_engine::ops::cell::{
    ComparedRow, ComparisonRows, GetCellPayload, GetCellResponse, GetRowCellsPayload,
    GetRowCellsResponse,
};
use trivium_engine::ops::rows::ResultRequest;

/// Reads one projected cell through the common cancellable worker queue.
#[tauri::command]
pub async fn get_cell(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ResultRequest<GetCellPayload>,
    request_id: Option<String>,
) -> Result<GetCellResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.action.project_id);
    run_job_with_request(app, JobKind::Query, project_id, request_id, move |job| {
        ops::cell::get_cell_with_job(&store, payload, &job)
    })
    .await
}

/// Reads the row's full data cells through the common cancellable worker queue.
#[tauri::command]
pub async fn get_row_cells(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ResultRequest<GetRowCellsPayload>,
    request_id: Option<String>,
) -> Result<GetRowCellsResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.action.project_id);
    run_job_with_request(app, JobKind::Query, project_id, request_id, move |job| {
        ops::cell::get_row_cells_with_job(&store, payload, &job)
    })
    .await
}

#[tauri::command]
pub async fn get_row_time_columns(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ResultRequest<GetRowCellsPayload>,
    request_id: Option<String>,
) -> Result<Vec<String>, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.action.project_id);
    run_job_with_request(app, JobKind::Query, project_id, request_id, move |job| {
        ops::cell::get_row_time_columns(&store, payload, &job)
    })
    .await
}

#[tauri::command]
pub async fn get_comparison_rows(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ComparisonRows,
    request_id: Option<String>,
) -> Result<Vec<ComparedRow>, String> {
    let store = state.projects.clone();
    run_job_with_request(
        app,
        JobKind::Query,
        Some(payload.project_id),
        request_id,
        move |job| ops::cell::get_comparison_rows(&store, payload, &job),
    )
    .await
}
