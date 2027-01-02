use std::collections::HashMap;
use std::fs;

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

type EventProject = (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    HashMap<String, String>,
);

// Six events per user, four per EventID, one second apart for time analysis.
fn event_project(filename: &str) -> EventProject {
    let (root, store) = common::workspace();
    let path = root.path().join(filename);
    let body = "ts,EventID,host,user,proc\n\
2024-01-01T00:00:01,4688,WS01,alice,powershell\n\
2024-01-01T00:00:02,4624,WS02,alice,explorer\n\
2024-01-01T00:00:03,4625,WS03,alice,cmd\n\
2024-01-01T00:00:04,4624,WS04,alice,explorer\n\
2024-01-01T00:00:05,4625,WS05,alice,cmd\n\
2024-01-01T00:00:06,4688,WS06,alice,powershell\n\
2024-01-01T00:00:07,4624,WS07,bob,explorer\n\
2024-01-01T00:00:08,4625,WS08,bob,cmd\n\
2024-01-01T00:00:09,4688,WS09,bob,powershell\n\
2024-01-01T00:00:10,4624,WS10,bob,explorer\n\
2024-01-01T00:00:11,4625,WS11,bob,cmd\n\
2024-01-01T00:00:12,4688,WS12,bob,powershell\n";
    fs::write(&path, body).expect("failed to write fixture");
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    (root, store, id, ids)
}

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
