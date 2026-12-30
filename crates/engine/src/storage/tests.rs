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
    models::{FlagEntry, ProjectMeta, UpdateFlagResponse},
    ops::row_set::RowSet,
    source_identity::DataRevision,
    store::ProjectsStore,
};

use super::*;

fn load_flag(path: &Path, index: usize) -> Result<Option<FlagEntry>> {
    Ok(load_page_flag_snapshot(path, &[index])?.0.remove(&index))
}

fn count_flagged(path: &Path) -> Result<usize> {
    Ok(load_page_flag_snapshot(path, &[])?.1)
}

fn data_revision(database: &Path) -> Result<DataRevision> {
    let path = database.with_file_name("data.parquet");
    Ok(DataRevision::read(&path, &fs::File::open(&path)?)?)
}

fn patch_flag_atomic(
    path: &Path,
    index: usize,
    patch: &AnnotationPatch,
) -> Result<UpdateFlagResponse> {
    let mut db = existing_annotation_connection(path)?;
    Ok(patch_flag_if_current(
        &mut db,
        &data_revision(path)?,
        index,
        patch,
        Default::default(),
    )?
    .response)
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
        fs::write(fixture.path().join("data.parquet"), b"evidence").unwrap();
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
        source_identity: None,
        import_issues_sha256: None,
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
mod read_only;

#[test]
fn projected_filters_and_full_page_share_one_annotation_snapshot() {
    let fixture = Fixture::registered();
    let path = fixture.flags();
    let original = entry("critical");
    let note_only = FlagEntry {
        memo: Some("x".repeat(16 * 1024)),
        tags: vec![],
        bookmarked: false,
        flag: String::new(),
    };
    let saved = HashMap::from([(0, original.clone()), (1, entry("")), (2, note_only)]);
    save_flags(&path, &saved).unwrap();
    let mut db = existing_annotation_connection(&path).unwrap();
    let tx = db.transaction().unwrap();
    for (tags, bookmarks) in [(false, false), (true, false), (false, true), (true, true)] {
        let fields = AnnotationFields::Filter { tags, bookmarks };
        let scan = load_matching_flags_on(&tx, fields, |_| Ok(true)).unwrap();
        for ids in [[2, 0, 1], [0, 1, 2], [2, 1, 0]] {
            let page = load_page_flags_on(&tx, &ids, fields, |_| Ok(())).unwrap();
            assert_eq!(scan, page);
        }
        assert_eq!(scan.len(), if tags || bookmarks { 2 } else { 1 });
        assert_eq!(scan[&0].flag, original.flag);
        assert_eq!(scan.contains_key(&1), tags || bookmarks);
        for projected in scan.values() {
            assert_eq!(projected.memo, None);
            assert_eq!(projected.bookmarked, bookmarks);
            assert_eq!(!projected.tags.is_empty(), tags);
        }
    }

    // A writer can commit while a cold query resolves its matching IDs.
    upsert_flag(&path, 0, &entry("safe")).unwrap();
    let page = load_page_flags_on(&tx, &[0, 1, 2], AnnotationFields::Full, |_| Ok(())).unwrap();
    assert_eq!(page, saved);
    assert_eq!(load_flag(&path, 0).unwrap().unwrap().flag, "safe");
}

#[test]
fn annotation_pages_skip_unrequested_entries_and_stop_at_the_requested_prefix() {
    let fixture = Fixture::registered();
    let mut db = existing_annotation_connection(&fixture.flags()).unwrap();
    let tx = db.transaction().unwrap();
    let saved = entry("critical");
    annotations::write_entry(&tx, 3, Some(&saved)).unwrap();
    tx.execute(
        "INSERT INTO annotations(row_id,entry,flagged) VALUES(0,'bad',0),(2,'bad',0),(5,'bad',0)",
        [],
    )
    .unwrap();
    for ids in [[1, 3, 4, 5], [1, 3, 4, 900], [4, 3, 1, 0], [900, 3, 1, 0]] {
        let mut seen = Vec::new();
        visit_page_flags_on(&tx, &ids, AnnotationFields::Full, |id, item| {
            seen.push((id, item));
            Ok(seen.len() < 3)
        })
        .unwrap();
        assert_eq!(
            seen,
            [(ids[0], None), (3, Some(saved.clone())), (ids[2], None)]
        );
    }
}

#[test]
fn copying_result_annotations_preserves_positions_and_rolls_back_on_a_late_error() {
    let source = Fixture::registered();
    let result = Fixture::registered();
    let mut db = existing_annotation_connection(&source.flags()).unwrap();
    let tx = db.transaction().unwrap();
    let last = crate::project_io::PROJECT_BATCH_ROWS;
    let mut rows: Vec<_> = (0..=last).rev().collect();
    let job = JobContext::none();
    annotations::write_entry(&tx, last, Some(&entry("safe"))).unwrap();
    tx.execute(
        "INSERT INTO annotations(row_id,entry,flagged) VALUES(0,'invalid',0)",
        [],
    )
    .unwrap();
    assert!(copy_annotations(&tx, &rows.clone().into(), &result.flags(), &job).is_err());
    assert!(load_flags(&result.flags()).unwrap().is_empty());
    assert_eq!(annotation_version(result.path()).unwrap().revision, 0);

    annotations::write_entry(&tx, 0, Some(&entry(""))).unwrap();
    rows[2] = last;
    let rows = rows.into();
    let guard = jobs::queue_job(JobKind::Analysis, None).unwrap();
    let cancel = JobContext::with_job(
        guard,
        Some(Arc::new(|event| {
            if event.done > 0 && Some(event.done) < event.total {
                jobs::request_cancel(event.id);
            }
        })),
    );
    let error = copy_annotations(&tx, &rows, &result.flags(), &cancel).unwrap_err();
    assert!(matches!(
        crate::error::AppError::from(error),
        crate::error::AppError::Cancelled
    ));
    assert!(load_flags(&result.flags()).unwrap().is_empty());

    copy_annotations(&tx, &rows, &result.flags(), &job).unwrap();
    let (flags, count, revision) = load_page_flag_snapshot(&result.flags(), &[0, 2, last]).unwrap();
    assert_eq!(
        flags,
        HashMap::from([(0, entry("safe")), (2, entry("safe")), (last, entry(""))])
    );
    assert_eq!((count, revision), (2, 1));
}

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
