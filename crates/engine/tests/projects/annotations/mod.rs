use trivium_engine::models::UpdateFlagResponse;
use trivium_engine::store::ProjectsStore;
use uuid::Uuid;

use crate::common;

mod bulk;
mod flags;
mod patch;
mod sources;
mod tag_edits;
mod tags;
mod update;
mod validation;

#[track_caller]
fn update_single(
    store: &ProjectsStore,
    id: Uuid,
    row_index: usize,
    flag: Option<&str>,
    memo: Option<Option<&str>>,
    tags: Option<Vec<&str>>,
    bookmarked: Option<bool>,
) -> UpdateFlagResponse {
    common::annotate(
        store,
        id,
        row_index,
        common::annotation_patch(flag, memo, tags, bookmarked),
    )
    .expect("update_annotation failed")
}
