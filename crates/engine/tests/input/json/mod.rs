mod batch_budget;
mod cell_type;
mod duplicate_keys;
mod edge_import;
mod import;
mod jsonl;
mod jsonl_bom;
mod jsonl_encoding_recovery;
mod mixed_structure;
mod recovery;
mod streaming;

use std::{fs, path::PathBuf};
use trivium_engine::{models::ProjectSummary, ops::projects::create_project, store::ProjectsStore};

#[track_caller]
fn import_fixture(store: &ProjectsStore, path: PathBuf, body: &str) -> ProjectSummary {
    let payload = crate::common::import_payload(&path);
    fs::write(path, body).unwrap();
    create_project(store, payload).unwrap()
}
