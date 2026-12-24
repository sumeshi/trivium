use tauri::State;

use crate::commands::source_access::ImportFailure;
use crate::commands::storage_worker::run_storage;
use crate::state::AppState;
use trivium_engine::error::AppError;
use trivium_engine::models::IocEntry;
use trivium_engine::ops;
use trivium_engine::ops::iocs::{ExportIocsPayload, ImportIocsPayload, SaveIocsPayload};

/// Normalizes and persists IOC definitions, updating cached counts.
#[tauri::command]
pub async fn save_iocs(
    state: State<'_, AppState>,
    payload: SaveIocsPayload,
) -> Result<(), ImportFailure> {
    let store = state.projects.clone();
    run_storage(payload.project_id, move || {
        ioc_rule_outcome(ops::iocs::save_iocs(&store, payload))
    })
    .await
    .map_err(ImportFailure::Other)?
}

/// Imports IOC rules from a CSV, replacing the current set.
#[tauri::command]
pub async fn import_iocs(
    app: tauri::AppHandle,
    state: State<'_, AppState>,
    mut payload: ImportIocsPayload,
) -> Result<Vec<IocEntry>, ImportFailure> {
    let store = state.projects.clone();
    run_storage(payload.project_id, move || {
        let prepared = super::source_access::picker_path(
            &app,
            &payload.path,
            super::source_access::PickerKind::Iocs,
        )
        .and_then(|path| {
            payload.path = path;
            ops::iocs::prepare_ioc_import(&store, payload)
        });
        // A pre-write rejection still finishes in case order, without being
        // recorded as a failed save by the worker.
        match prepared {
            Ok(import) => ioc_rule_outcome(import.save()),
            Err(error) => Ok(Err(ImportFailure::Source {
                message: error.into(),
            })),
        }
    })
    .await
    .map_err(ImportFailure::Other)?
}

/// Writes the current IOC set to a destination CSV file.
#[tauri::command]
pub async fn export_iocs(
    state: State<'_, AppState>,
    payload: ExportIocsPayload,
) -> Result<(), ImportFailure> {
    let selection = state
        .save_destinations
        .take(
            super::save_destination::SaveKind::Iocs,
            Some(payload.project_id),
            &payload.destination,
        )
        .map_err(|message| ImportFailure::Rejected { message })?;
    let store = state.projects.clone().with_selected_output(selection);
    run_storage(payload.project_id, move || {
        ioc_rule_outcome(ops::iocs::export_iocs(&store, payload))
    })
    .await
    .map_err(ImportFailure::Other)?
}

fn ioc_rule_outcome<T>(result: Result<T, AppError>) -> Result<Result<T, ImportFailure>, AppError> {
    match result {
        Err(AppError::InvalidIocRules(message)) => Ok(Err(ImportFailure::Source { message })),
        Err(error) if error.is_rejection() => Ok(Err(ImportFailure::Rejected {
            message: error.to_string(),
        })),
        result => result.map(Ok),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ioc_rule_outcome_maps_size_limit_to_source_error() {
        let outcome = ioc_rule_outcome::<()>(Err(AppError::InvalidIocRules(
            "IOC CSV must be 4 MiB or smaller.".into(),
        )))
        .expect("a rejection is delivered as a command value")
        .expect_err("an oversized export must be rejected");
        assert!(matches!(outcome, ImportFailure::Source { .. }));
        assert_eq!(
            serde_json::to_value(outcome).unwrap()["sourceError"].as_str(),
            Some("IOC CSV must be 4 MiB or smaller.")
        );
    }
}
