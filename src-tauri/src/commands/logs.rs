use tauri::State;

use crate::{commands::job::run_job_with_request, state::AppState};
use trivium_engine::{
    jobs::JobKind,
    models::ProjectSummary,
    ops::logs::{self, OpenLogsPayload},
};

#[tauri::command]
pub async fn open_logs_csv(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: OpenLogsPayload,
    request_id: Option<String>,
) -> Result<ProjectSummary, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        logs::open_logs_csv(&store, payload, &job)
    })
    .await
}
