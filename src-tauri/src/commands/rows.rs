use tauri::State;

use crate::commands::job::run_job_with_request;
use crate::state::AppState;
use trivium_engine::jobs::JobKind;
use trivium_engine::ops;
use trivium_engine::ops::rows::{
    LocateBookmarkPayload, LocateBookmarkResponse, LocateRowPayload, LocateRowResponse,
    QueryRowsPayload, QueryRowsResponse,
};

/// Streams project rows with filtering, sorting, annotations, and pagination.
///
/// Search and sort run on the blocking pool so the window stays responsive.
#[tauri::command]
pub async fn query_project_rows(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: QueryRowsPayload,
    request_id: Option<String>,
    page_columns: Option<Vec<String>>,
) -> Result<QueryRowsResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Query, project_id, request_id, move |job| {
        ops::rows::query_project_rows_with_projection(
            &store,
            payload,
            page_columns.as_deref(),
            &job,
        )
    })
    .await
}

/// Locates an original row id without changing its current query population.
#[tauri::command]
pub async fn locate_project_row(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: LocateRowPayload,
    request_id: Option<String>,
) -> Result<LocateRowResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Query, project_id, request_id, move |job| {
        ops::rows::locate_project_row_with_job(&store, payload, &job)
    })
    .await
}

/// Finds the next bookmark without changing the query population.
#[tauri::command]
pub async fn locate_project_bookmark(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: LocateBookmarkPayload,
    request_id: Option<String>,
) -> Result<LocateBookmarkResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Query, project_id, request_id, move |job| {
        ops::rows::locate_project_bookmark_with_job(&store, payload, &job)
    })
    .await
}
