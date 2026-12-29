use tauri::State;

use crate::{commands::job::run_job_with_request, state::AppState};
use trivium_engine::{
    jobs::JobKind,
    models::RecentProject,
    ops::logs::{self, LogCount, LogQuery, OpenLogsPayload},
};

#[tauri::command]
pub async fn count_log(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: LogQuery,
    request_id: Option<String>,
) -> Result<LogCount, String> {
    let store = state.projects.clone();
    run_job_with_request(
        app,
        JobKind::Query,
        Some(payload.project_id),
        request_id,
        move |job| logs::count_log(&store, payload, &job),
    )
    .await
}

#[tauri::command]
pub async fn open_logs_csv(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: OpenLogsPayload,
    request_id: Option<String>,
) -> Result<RecentProject, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        logs::open_logs_csv(&store, payload, &job).map(RecentProject::from)
    })
    .await
}
