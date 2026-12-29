use tauri::State;

use crate::commands::job::run_job_with_request;
use crate::state::AppState;
use trivium_engine::jobs::JobKind;
use trivium_engine::models::RecentProject;
use trivium_engine::ops;
use trivium_engine::ops::group::{GroupTreePayload, GroupTreeResponse, OpenGroupCsvPayload};
use trivium_engine::ops::rows::ResultRequest;

#[derive(serde::Deserialize)]
pub struct GroupPreview {
    #[serde(flatten)]
    groups: ResultRequest<GroupTreePayload>,
    #[serde(rename = "exactMatch")]
    exact_match: Option<trivium_engine::condition::Node>,
}

/// Builds a hierarchical grouping over rows that match the current filter.
#[tauri::command]
pub async fn group_tree(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: GroupPreview,
    request_id: Option<String>,
) -> Result<GroupTreeResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.groups.action.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        ops::group::group_tree_with_job(&store, payload.groups, payload.exact_match, &job)
    })
    .await
}

/// Flatten the grouped results into an ordinary temporary CSV case.
#[tauri::command]
pub async fn open_group_csv(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: OpenGroupCsvPayload,
    request_id: Option<String>,
) -> Result<RecentProject, String> {
    let store = state.projects.clone();
    let project_id = Some(payload.project_id());
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        ops::group::open_group_csv(&store, payload, &job).map(RecentProject::from)
    })
    .await
}
