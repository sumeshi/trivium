use std::{fs, io::ErrorKind};

use serde::Serialize;
use tauri::State;

use crate::commands::job::{run_blocking, run_job_with_request};
use crate::commands::source_access::ImportFailure;
use crate::commands::storage_worker::{
    run_storage, run_storage_read, run_storage_write, StorageWriteFailure,
};
use crate::state::AppState;
use trivium_engine::error::AppError;
use trivium_engine::jobs::JobKind;
use trivium_engine::models::{
    LoadProjectResponse, LogSchema, ProjectListing, RecentMeta, RecentProject,
};
use trivium_engine::ops;
use trivium_engine::ops::projects::datetime_format::{
    self, DateTimeFormatPreview, DateTimeFormatRequest, DateTimeFormatSetting,
};
use trivium_engine::ops::projects::{CreateProjectPayload, ProjectRequest};

/// Lists saved projects ordered by creation time (newest first).
#[tauri::command]
pub async fn list_projects(
    state: State<'_, AppState>,
) -> Result<ProjectListing<RecentMeta>, String> {
    let store = state.projects.clone();
    run_storage_read(uuid::Uuid::nil(), move || {
        ops::projects::list_recent_projects(&store)
    })
    .await
}

#[tauri::command]
pub async fn open_projects_folder(state: State<'_, AppState>) -> Result<(), String> {
    let store = state.projects.clone();
    run_blocking(move || {
        let path = store.checked_projects_root()?;
        open_directory(&path)
            .map_err(|e| AppError::Message(format!("Could not open the projects folder. {e}")))
    })
    .await
}

fn open_directory(path: &std::path::Path) -> anyhow::Result<()> {
    #[cfg(target_os = "windows")]
    std::process::Command::new("explorer.exe")
        .arg(path)
        .spawn()?;
    #[cfg(target_os = "macos")]
    {
        let status = std::process::Command::new("/usr/bin/open")
            .arg(path)
            .status()?;
        anyhow::ensure!(status.success(), "Finder returned {status}.");
    }
    #[cfg(target_os = "linux")]
    {
        use webkit2gtk::gio::{self, prelude::FileExt};
        let uri = gio::File::for_path(path).uri();
        gio::AppInfo::launch_default_for_uri(&uri, gio::AppLaunchContext::NONE)?;
    }
    Ok(())
}

/// Creates a new project from a CSV/JSON file on the blocking pool.
#[tauri::command]
pub async fn create_project(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    payload: CreateProjectPayload,
    request_id: Option<String>,
) -> Result<RecentProject, ImportFailure> {
    let store = state.projects.clone();
    run_job_with_request(app.clone(), JobKind::Import, None, request_id, move |job| {
        let imported = super::source_access::data_path(&app, &payload.path).and_then(|source| {
            let result =
                ops::projects::create_project_from_path_with_job(&store, &payload, &source, &job);
            if result.is_ok() {
                super::source_access::consume_data(&app, &payload.path, &source);
            }
            result
        });
        match imported {
            Err(error) if error.is_rejection() && !matches!(error, AppError::Cancelled) => {
                Ok(Err(ImportFailure::Source {
                    message: error.to_string(),
                }))
            }
            result => result.map(RecentProject::from).map(Ok),
        }
    })
    .await
    .map_err(ImportFailure::Other)?
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteProjectFailure {
    delete_error: String,
}

/// Removes a project directory and clears related caches.
#[tauri::command]
pub async fn delete_project(
    state: State<'_, AppState>,
    request: ProjectRequest,
) -> Result<(), DeleteProjectFailure> {
    let store = state.projects.clone();
    run_storage(request.project_id, move || {
        ops::projects::delete_project(&store, request)
    })
    .await
    .map_err(|delete_error| DeleteProjectFailure { delete_error })
}

/// Checks the directory that the deletion transaction moves out of the case store.
#[tauri::command]
pub async fn project_exists(
    state: State<'_, AppState>,
    request: ProjectRequest,
) -> Result<bool, String> {
    let path = state.projects.project_dir(&request.project_id);
    run_storage_read(request.project_id, move || {
        match fs::symlink_metadata(path) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(error) => Err(anyhow::Error::from(error).into()),
        }
    })
    .await
}

#[tauri::command]
pub async fn load_log_schema(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    request: ProjectRequest,
    request_id: Option<String>,
) -> Result<LogSchema, String> {
    let store = state.projects.clone();
    run_job_with_request(
        app,
        JobKind::Load,
        Some(request.project_id),
        request_id,
        move |job| ops::projects::load_log_schema_with_job(&store, request.project_id, &job),
    )
    .await
}

/// Loads project metadata, IOC entries, and column metrics.
#[tauri::command]
pub async fn load_project(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    request: ProjectRequest,
    request_id: Option<String>,
) -> Result<LoadProjectResponse, String> {
    let store = state.projects.clone();
    let project_id = Some(request.project_id);
    run_job_with_request(app, JobKind::Load, project_id, request_id, move |job| {
        ops::projects::load_project_with_job(&store, request, &job)
    })
    .await
}

#[tauri::command]
pub async fn save_project_description(
    state: State<'_, AppState>,
    project_id: uuid::Uuid,
    expected: Option<String>,
    description: Option<String>,
) -> Result<(), StorageWriteFailure> {
    let store = state.projects.clone();
    run_storage_write(project_id, move || {
        ops::projects::save_project_description(
            &store,
            project_id,
            expected.as_deref(),
            description.as_deref(),
        )
    })
    .await
}

#[tauri::command]
pub async fn preview_datetime_format(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    request: DateTimeFormatRequest,
    request_id: Option<String>,
    samples: Option<Vec<String>>,
) -> Result<DateTimeFormatPreview, String> {
    if let (Some(pattern), Some(samples)) = (&request.pattern, samples) {
        return datetime_format::preview_datetime_samples(pattern, &samples)
            .map_err(|e| e.to_string());
    }
    let store = state.projects.clone();
    let project_id = Some(request.project_id);
    run_job_with_request(app, JobKind::Analysis, project_id, request_id, move |job| {
        datetime_format::preview_datetime_format_with_job(&store, request, &job)
    })
    .await
}

#[tauri::command]
pub async fn save_datetime_format(
    state: State<'_, AppState>,
    request: DateTimeFormatRequest,
    expected: Option<String>,
) -> Result<DateTimeFormatSetting, StorageWriteFailure> {
    let store = state.projects.clone();
    run_storage_write(request.project_id, move || {
        datetime_format::save_datetime_format(&store, request, expected.as_deref())
    })
    .await
}
