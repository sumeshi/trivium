use serde::Deserialize;
use uuid::Uuid;

use crate::{
    annotation::{AnnotationExpectations, AnnotationPatch},
    error::AppError,
    models::UpdateFlagResponse,
    storage::patch_flag_if_current,
    store::ProjectsStore,
};

/// Desktop edits can send tag additions and removals without replacing the saved list.
#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct UpdateAnnotationPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub row_index: usize,
    #[serde(flatten)]
    pub patch: AnnotationPatch,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct UpdateFlagRequest {
    #[serde(flatten)]
    pub edit: UpdateAnnotationPayload,
    #[serde(flatten)]
    pub expected: AnnotationExpectations,
    #[serde(rename = "tagFilter")]
    #[ts(skip)]
    pub tag_filter: Option<crate::condition::eval::TagFilter>,
}

/// Applies a partial annotation patch to the current stored row.
pub fn update_annotation(
    store: &ProjectsStore,
    payload: UpdateAnnotationPayload,
) -> Result<UpdateFlagResponse, AppError> {
    update_annotation_checked(
        store,
        UpdateFlagRequest {
            edit: payload,
            expected: AnnotationExpectations::default(),
            tag_filter: None,
        },
    )
}

pub fn update_annotation_checked(
    store: &ProjectsStore,
    request: UpdateFlagRequest,
) -> Result<UpdateFlagResponse, AppError> {
    let payload = request.edit;
    payload.patch.validate()?;
    let tag_filter = request
        .tag_filter
        .map(crate::condition::eval::TagFilter::prepare)
        .transpose()?;
    let mut project = store.open_project_data(&payload.project_id)?;
    if payload.row_index >= project.meta.total_records {
        return Err(AppError::NotFound("Row index out of range.".into()));
    }

    let mut saved = patch_flag_if_current(
        &mut project.db,
        &project.revision,
        payload.row_index,
        &payload.patch,
        request.expected,
    )?;
    super::query::cache_after_edit(&project.revision.path, payload.row_index, &saved);
    saved.response.tag_match_changed = tag_filter.map(|filter| {
        saved.previous_tags != saved.tags()
            && filter.affected(
                &saved.previous_tags,
                saved.tags(),
                saved.previous.generation,
            )
    });
    Ok(saved.response)
}
