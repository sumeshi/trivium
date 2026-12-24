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

fn load_flag(path: &Path, index: usize) -> Result<Option<FlagEntry>> {
    Ok(load_page_flag_snapshot(path, &[index])?.0.remove(&index))
}

fn count_flagged(path: &Path) -> Result<usize> {
    Ok(load_page_flag_snapshot(path, &[])?.1)
}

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

                preview_token: None,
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
        json_parents: None,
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
        created_with_version: crate::version::CURRENT.into(),
        has_json_types: false,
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
mod bulk_undo;
mod current_format;
mod mutations;

#[test]
fn missing_or_stale_annotation_versions_are_not_reconstructed() {
    let fixture = Fixture::registered();
    let path = fixture.flags();
    patch_flag_atomic(&path, 0, &patch("critical")).unwrap();
    let original = load_flag_snapshot(&path).unwrap();
    remove_setting(fixture.path(), "annotation_version").unwrap();
    assert!(annotation_version(fixture.path()).is_err());
    assert!(load_flag(&path, 0).is_err());
    assert!(load_flags(&path).is_err());
    assert!(load_page_flag_snapshot(&path, &[0]).is_err());
    assert!(count_flagged(&path).is_err());
    assert!(patch_flag_atomic(&path, 0, &patch("critical")).is_err());
    assert!(patch_flag_atomic(&path, 1, &patch("safe")).is_err());
    assert!(load_setting_bytes(fixture.path(), "annotation_version")
        .unwrap()
        .is_none());
    save_setting_bytes(fixture.path(), "annotation_version", &[0; 24]).unwrap();
    assert!(load_flag_snapshot(&path).is_err());
    save_setting_bytes(fixture.path(), "annotation_version", &original.1.to_bytes()).unwrap();
    assert_eq!(load_flag_snapshot(&path).unwrap(), original);
}
