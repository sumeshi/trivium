use tauri::State;

use crate::{commands::job::run_job_with_request, state::AppState};
use trivium_engine::{
    jobs::JobKind,
    ops::tags::{self, ListProjectTagsPayload, TagInventory},
};

#[tauri::command]
pub async fn list_project_tags(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: ListProjectTagsPayload,
    request_id: Option<String>,
) -> Result<TagInventory, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        tags::list_project_tags(&store, payload, &job)
    })
    .await
}
