use tauri::State;

use crate::{commands::job::run_job_with_request, state::AppState};
use trivium_engine::{
    jobs::JobKind,
    models::RecentProject,
    ops::nearby::{self, OpenNearbyCsvPayload},
};

#[tauri::command]
pub async fn open_nearby_csv(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: OpenNearbyCsvPayload,
    request_id: Option<String>,
) -> Result<RecentProject, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        nearby::open_nearby_csv(&store, payload, &job).map(RecentProject::from)
    })
    .await
}
