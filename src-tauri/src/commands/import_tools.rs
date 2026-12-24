use tauri::State;

use crate::{
    commands::{
        job::{run_job_with_request, run_job_with_request_failure},
        storage_worker::StorageWriteFailure,
    },
    state::AppState,
};
use trivium_engine::{
    jobs::JobKind,
    ops::{import_preview, import_report},
};

#[tauri::command]
pub async fn preview_import(
    app: tauri::AppHandle,
    payload: import_preview::PreviewImportPayload,
    columns_only: Option<bool>,
    request_id: Option<String>,
) -> Result<import_preview::ImportPreview, String> {
    run_job_with_request(app.clone(), JobKind::Load, None, request_id, move |job| {
        let source = super::source_access::data_path(&app, &payload.path)?;
        import_preview::preview_import_from_path_with_job(
            &payload,
            &source,
            columns_only.unwrap_or(false),
            &job,
        )
    })
    .await
}

#[tauri::command]
pub async fn preview_skipped_records(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: import_report::PreviewSkippedRecordsPayload,
    request_id: Option<String>,
) -> Result<import_report::SkippedRecordsPage, String> {
    let store = state.projects.clone();
    let project_id = payload.project_id;
    run_job_with_request(
        app,
        JobKind::Load,
        Some(project_id),
        request_id,
        move |job| import_report::preview_skipped_records(&store, payload, &job),
    )
    .await
}

#[tauri::command]
pub async fn export_import_report(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: import_report::ExportImportReportPayload,
    request_id: Option<String>,
) -> Result<import_report::ExportImportReportResult, StorageWriteFailure> {
    let selection = state
        .save_destinations
        .take(
            super::save_destination::SaveKind::ImportReport,
            Some(payload.project_id),
            &payload.destination,
        )
        .map_err(StorageWriteFailure::rejected)?;
    let store = state.projects.clone().with_selected_output(selection);
    let project_id = payload.project_id;
    run_job_with_request_failure(
        app,
        JobKind::Export,
        Some(project_id),
        request_id,
        move |job| import_report::export_import_report_with_job(&store, payload, &job),
    )
    .await
}
