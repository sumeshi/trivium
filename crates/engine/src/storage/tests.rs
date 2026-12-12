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
fn legacy_annotation_versions_are_initialized_once_and_follow_older_writers() {
    let fixture = Fixture::registered();
    let change = patch("critical");
    patch_flag_atomic(&fixture.flags(), 0, &change).unwrap();
    remove_setting(fixture.path(), "annotation_version").unwrap();
    let copy = fixture.path().join("untouched.sqlite");
    fs::copy(fixture.flags(), &copy).unwrap();

    let legacy = load_flag_snapshot(&fixture.flags()).unwrap().1;
    assert_eq!(legacy.revision, 1);
    assert_eq!(
        load_setting_bytes(fixture.path(), "annotation_version")
            .unwrap()
            .unwrap(),
        legacy.to_bytes()
    );
    assert_eq!(legacy, annotation_version(fixture.path()).unwrap());
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 1);

    fs::copy(copy, fixture.flags()).unwrap();
    let db = sqlite::connect_existing(fixture.path()).unwrap();
    db.execute("UPDATE annotations SET row_id=1 WHERE row_id=0", [])
        .unwrap();
    let restored = annotation_version(fixture.path()).unwrap();
    assert_eq!(restored.revision, legacy.revision);
    assert_ne!(legacy, restored);
    assert!(
        apply_bulk_patch(&fixture.flags(), &[0], &change, legacy, &JobContext::none()).is_err()
    );

    db.execute_batch(
        "UPDATE annotations SET row_id=2; UPDATE project_state SET revision=revision+1;",
    )
    .unwrap();
    let edited = annotation_version(fixture.path()).unwrap();
    assert_eq!(edited.revision, restored.revision + 1);
    assert_eq!(edited, load_flag_snapshot(&fixture.flags()).unwrap().1);
    assert_eq!(
        load_setting_bytes(fixture.path(), "annotation_version")
            .unwrap()
            .unwrap(),
        edited.to_bytes()
    );
    patch_flag_atomic(&fixture.flags(), 2, &change).unwrap();
    assert_eq!(edited, annotation_version(fixture.path()).unwrap());
}

#[test]
fn read_only_and_busy_legacy_snapshots_keep_content_identity() {
    let fixture = Fixture::registered();
    patch_flag_atomic(&fixture.flags(), 0, &patch("critical")).unwrap();
    remove_setting(fixture.path(), "annotation_version").unwrap();
    let mut reader =
        Connection::open_with_flags(fixture.flags(), rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let read = |reader: &mut Connection| {
        let tx = reader.transaction().unwrap();
        let version = annotation_version_on(&tx).unwrap();
        tx.commit().unwrap();
        version
    };
    let original = read(&mut reader);
    assert_eq!(original, read(&mut reader));
    let writer = sqlite::connect_existing(fixture.path()).unwrap();
    writer
        .execute_batch("BEGIN IMMEDIATE; UPDATE annotations SET row_id=1;")
        .unwrap();
    assert_eq!(annotation_version(fixture.path()).unwrap(), original);
    writer.execute_batch("COMMIT").unwrap();
    let changed = read(&mut reader);
    assert_eq!(original.revision, changed.revision);
    assert_ne!(original, changed);
    assert!(load_setting_bytes(fixture.path(), "annotation_version")
        .unwrap()
        .is_none());
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let preview = annotation_version(fixture.path()).unwrap();
    writer.execute_batch("ROLLBACK").unwrap();
    assert_eq!(preview, changed);
    assert_eq!(preview, annotation_version(fixture.path()).unwrap());
    apply_bulk_patch(
        &fixture.flags(),
        &[1],
        &patch("safe"),
        preview,
        &JobContext::none(),
    )
    .unwrap();
}
