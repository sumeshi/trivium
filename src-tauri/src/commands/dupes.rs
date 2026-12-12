use tauri::State;

use crate::commands::job::run_job_with_request;
use crate::state::AppState;
use trivium_engine::jobs::JobKind;
use trivium_engine::ops;
use trivium_engine::ops::dupes::{DupesPayload, DupesResponse};
use trivium_engine::ops::rows::AnalysisRequest;

/// Select rows whose key is repeated or appears once.
#[tauri::command]
pub async fn duplicate_rows(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: AnalysisRequest<DupesPayload>,
    request_id: Option<String>,
) -> Result<DupesResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.selection.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        ops::dupes::duplicate_rows_page(&store, payload, &job)
    })
    .await
}
