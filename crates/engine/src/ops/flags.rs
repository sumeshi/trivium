use serde::Deserialize;
use uuid::Uuid;

use crate::{
    annotation::AnnotationPatch,
    error::AppError,
    models::UpdateFlagResponse,
    storage::patch_flag_atomic,
    store::ProjectsStore,
};

/// Desktop edits can send tag additions and removals without replacing the saved list.
#[derive(Debug, Deserialize)]
pub struct UpdateAnnotationPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub row_index: usize,
    #[serde(flatten)]
    pub patch: AnnotationPatch,
}

/// Applies a partial annotation patch to the current stored row.
pub fn update_annotation(
    store: &ProjectsStore,
    payload: UpdateAnnotationPayload,
) -> Result<UpdateFlagResponse, AppError> {
    payload.patch.validate()?;
    let Some(meta) = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
    else {
        return Err(AppError::Message("Project not found.".into()));
    };
    if payload.row_index >= meta.total_records {
        return Err(AppError::Message("Row index out of range.".into()));
    }

    patch_flag_atomic(
        &store.database_path(&payload.project_id),
        payload.row_index,
        &payload.patch,
    )
    .map_err(AppError::from)
}
