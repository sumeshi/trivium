use serde::Deserialize;
use uuid::Uuid;

use crate::{
    annotation::{deserialize_double_option, AnnotationPatch},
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

#[derive(Debug, Deserialize)]
pub struct UpdateAnnotationRequest {
    #[serde(flatten)]
    pub edit: UpdateAnnotationPayload,
    /// Omission opts out. Null and empty text both expect no saved note.
    #[serde(
        default,
        rename = "expectedMemo",
        deserialize_with = "deserialize_double_option"
    )]
    pub expected_memo: Option<Option<String>>,
    #[serde(rename = "tagFilter")]
    pub tag_filter: Option<crate::condition::eval::TagFilter>,
}

/// CLI single-row update request with the checked note precondition.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct UpdateFlagRequest {
    #[serde(flatten)]
    pub edit: UpdateAnnotationPayload,
    /// Omission opts out. Null and empty text both expect no saved note.
    #[serde(
        default,
        rename = "expectedMemo",
        deserialize_with = "deserialize_double_option"
    )]
    #[ts(as = "Option<String>")]
    pub expected_memo: Option<Option<String>>,
}

impl From<UpdateFlagRequest> for UpdateAnnotationRequest {
    fn from(request: UpdateFlagRequest) -> Self {
        Self {
            edit: request.edit,
            expected_memo: request.expected_memo,
            tag_filter: None,
        }
    }
}

/// Applies a partial annotation patch to the current stored row.
pub fn update_annotation(
    store: &ProjectsStore,
    payload: UpdateAnnotationPayload,
) -> Result<UpdateFlagResponse, AppError> {
    update_annotation_checked(
        store,
        UpdateAnnotationRequest {
            edit: payload,
            expected_memo: None,
            tag_filter: None,
        },
    )
}

pub fn update_annotation_checked(
    store: &ProjectsStore,
    request: UpdateAnnotationRequest,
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
        request
            .expected_memo
            .as_ref()
            .map(|memo| memo.as_deref().unwrap_or_default()),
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
