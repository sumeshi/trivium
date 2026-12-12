use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Barrier},
};

use chrono::Utc;
use uuid::Uuid;

use crate::{
    annotation::AnnotationPatch,
    jobs::{self, JobContext, JobKind},
    models::{FlagEntry, ProjectMeta},
    store::ProjectsStore,
};

use super::*;

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("trivium-sqlite-test-{}", Uuid::new_v4()));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    fn registered() -> Self {
        let fixture = Self::new();
        insert_project_meta(fixture.path(), &meta(Uuid::new_v4())).unwrap();
        fixture
    }
    fn import_csv(&self, csv: &str) -> (ProjectsStore, Uuid) {
        use crate::ops::projects::{create_project, CreateProjectPayload};

        let store = ProjectsStore::new(self.path().into()).unwrap();
        let source = self.path().join("events.csv");
        fs::write(&source, csv).unwrap();
        let project = create_project(
            &store,
            CreateProjectPayload {
                path: source.to_string_lossy().into_owned(),
                description: None,
                delimiter: None,
                restore_annotations: None,
                import_options: None,
            },
        )
        .unwrap();
        (store, project.meta.id)
    }
    fn path(&self) -> &Path {
        &self.0
    }
    fn flags(&self) -> PathBuf {
        project_database_path(&self.0)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn entry(flag: &str) -> FlagEntry {
    FlagEntry {
        flag: flag.into(),
        memo: Some("investigation note".into()),
        tags: vec!["host".into()],
        bookmarked: true,
    }
}
fn meta(id: Uuid) -> ProjectMeta {
    ProjectMeta {
        import_report: None,
        id,
        name: "events.csv".into(),
        description: None,
        created_at: Utc::now(),
        total_records: 1000,
        flagged_records: 0,
        source_sha256: None,
        source_file_name: None,
        source_format: None,
        source_size: None,
        source_path: None,
        storage_version: 2,
        datetime_formats: None,
        columns: vec![],
    }
}
fn patch(flag: &str) -> AnnotationPatch {
    AnnotationPatch {
        flag: Some(flag.into()),
        ..Default::default()
    }
}

mod atomic_files;
mod current_format;
mod mutations;

#[test]
fn legacy_annotations_keep_a_stable_identity_until_the_next_edit() {
    let fixture = Fixture::registered();
    let change = patch("critical");
    patch_flag_atomic(&fixture.flags(), 0, &change).unwrap();
    let original = annotation_version(fixture.path()).unwrap();
    remove_setting(fixture.path(), "annotation_version").unwrap();
    let legacy = annotation_version(fixture.path()).unwrap();
    assert_eq!(original.revision, legacy.revision);
    assert_eq!(legacy, load_flag_snapshot(&fixture.flags()).unwrap().1);
    assert!(load_setting_bytes(fixture.path(), "annotation_version")
        .unwrap()
        .is_none());

    let db = sqlite::connect_existing(fixture.path()).unwrap();
    db.execute("UPDATE annotations SET row_id=1 WHERE row_id=0", [])
        .unwrap();
    let restored = annotation_version(fixture.path()).unwrap();
    assert_ne!(legacy, restored);
    assert!(
        apply_bulk_patch(&fixture.flags(), &[0], &change, legacy, &JobContext::none()).is_err()
    );
    assert_eq!(restored, annotation_version(fixture.path()).unwrap());

    patch_flag_atomic(&fixture.flags(), 0, &change).unwrap();
    let current = annotation_version(fixture.path()).unwrap();
    assert_eq!(current.revision, restored.revision + 1);
    assert!(load_setting_bytes(fixture.path(), "annotation_version")
        .unwrap()
        .is_some());
    patch_flag_atomic(&fixture.flags(), 0, &change).unwrap();
    assert_eq!(current, annotation_version(fixture.path()).unwrap());
}
