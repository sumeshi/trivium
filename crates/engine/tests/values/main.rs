use std::path::Path;

use tempfile::TempDir;
use trivium_engine::ops::projects::{create_project, CreateProjectPayload};
use trivium_engine::store::ProjectsStore;
use uuid::Uuid;

#[path = "../common/mod.rs"]
mod common;
#[path = "../support/bound_eval.rs"]
mod bound_eval;

mod ipc_cells;
mod precision;
mod value_preservation;
mod value_utils;
mod value_validation;
mod wire_contract;

fn workspace() -> (TempDir, ProjectsStore) {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    (root, store)
}

fn import(store: &ProjectsStore, path: &Path) -> Uuid {
    create_project(
        store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .expect("failed to create project")
    .meta
    .id
}
