use super::*;

#[cfg(unix)]
#[test]
fn a_closed_wal_project_in_a_read_only_directory_needs_no_sidecars() {
    use crate::error::AppError;
    use crate::ops::{
        analysis_data::{AnalysisSource, MatchScope},
        projects::{list_projects, load_project, ProjectRequest},
        rows::query_project_rows,
    };

    let parent = Fixture::new();
    let fixture = Fixture(parent.path().join("case #1 ?%23"));
    fs::create_dir(fixture.path()).unwrap();
    let (store, id) = fixture.import_csv("event\nlogin\n");
    let dir = store.project_dir(&id);
    let db = store.database_path(&id);
    upsert_flag(&db, 0, &entry("critical")).unwrap();
    let original = fs::read(&db).unwrap();
    let permissions = fs::metadata(&dir).unwrap().permissions();
    let mut locked = permissions.clone();
    locked.set_readonly(true);
    fs::set_permissions(&dir, locked).unwrap();
    if fs::File::create(dir.join("privileged")).is_ok() {
        fs::set_permissions(&dir, permissions).unwrap();
        return;
    }

    assert_eq!(list_projects(&store).unwrap().projects.len(), 1);
    assert!(
        load_project(&store, ProjectRequest { project_id: id })
            .unwrap()
            .read_only
    );
    let request = serde_json::from_value(serde_json::json!({"projectId":id})).unwrap();
    let rows = query_project_rows(&store, request).unwrap().rows;
    assert_eq!(rows[0].flag, "critical");
    assert!(read_project_source(&dir).unwrap().is_some());
    let rejected = patch_flag_atomic(&db, 0, &patch("safe")).unwrap_err();
    assert!(AppError::from(rejected).is_rejection());
    assert_eq!(fs::read(&db).unwrap(), original);
    for suffix in ["-shm", "-wal"] {
        assert!(!dir.join(format!("{PROJECT_DATABASE}{suffix}")).exists());
    }

    // A restored workspace can change while the lock-free read is in progress.
    let source = AnalysisSource::open(
        &store,
        id,
        Default::default(),
        MatchScope::Table(None),
        &JobContext::none(),
    )
    .unwrap();
    let replacement = fixture.path().join("replacement");
    fs::copy(&db, &replacement).unwrap();
    let stale = sqlite::read_existing(&dir, |_| {
        fs::set_permissions(&dir, permissions.clone())?;
        fs::rename(&replacement, &db)?;
        Ok(())
    })
    .unwrap_err();
    assert!(matches!(AppError::from(stale), AppError::Conflict(_)));
    assert!(matches!(
        source.verify_revision(),
        Err(AppError::Conflict(_))
    ));
    patch_flag_atomic(&db, 0, &patch("safe")).unwrap();
}

#[test]
fn copied_read_only_case_rebuilds_its_profile_without_enabling_edits() {
    use crate::error::AppError;
    use crate::ops::projects::{load_log_schema_with_job, load_project, ProjectRequest};

    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("id,event\n1,reviewed\n");
    let dir = store.project_dir(&id);
    let db = store.database_path(&id);
    upsert_flag(&db, 0, &entry("critical")).unwrap();
    let mut saved = load_setting(&dir, "column_profile").unwrap().unwrap();
    saved["kinds"]["c000001"] = serde_json::json!("string");
    saved["widths"]["c000002"] = serde_json::json!(99);
    save_setting(&dir, "column_profile", &saved).unwrap();
    let original = fixture.path().join("original");
    fs::rename(&dir, &original).unwrap();
    fs::create_dir(&dir).unwrap();
    for file in [PROJECT_DATABASE, "data.parquet"] {
        fs::copy(original.join(file), dir.join(file)).unwrap();
    }
    let permissions = fs::metadata(&db).unwrap().permissions();
    let mut read_only = permissions.clone();
    read_only.set_readonly(true);
    fs::set_permissions(&db, read_only).unwrap();
    // A privileged Unix test runner can still write to a mode 0444 file.
    #[cfg(unix)]
    if fs::OpenOptions::new().write(true).open(&db).is_ok() {
        return;
    }
    let loaded = load_project(&store, ProjectRequest { project_id: id }).unwrap();
    assert!(loaded.read_only);
    assert_eq!(loaded.column_kinds[&loaded.columns[0]], "int");
    assert_eq!(loaded.column_max_chars[&loaded.columns[1]], 8);
    assert_eq!(
        load_log_schema_with_job(&store, id, &JobContext::none())
            .unwrap()
            .column_kinds,
        loaded.column_kinds
    );
    assert_eq!(
        load_setting(&dir, "column_profile").unwrap().unwrap(),
        saved
    );
    for write in [
        save_setting_bytes_checked(&dir, "view_state", b"{}", |_| Ok(true)).map(drop),
        patch_flag_atomic(&db, 0, &patch("safe")).map(drop),
        update_description(&dir, id, None, Some("test")),
        update_datetime_format(&dir, id, "c000001".into(), None, Some("yyyy".into())).map(drop),
    ] {
        let error = AppError::from(write.unwrap_err());
        assert!(matches!(error, AppError::Conflict(message) if message.contains("read-only")));
    }
    assert_eq!(load_flag(&db, 0).unwrap(), Some(entry("critical")));
    // WAL files may still be read-only when the database becomes writable again.
    fs::set_permissions(&db, permissions).unwrap();
    load_project(&store, ProjectRequest { project_id: id }).unwrap();
}

#[cfg(unix)]
#[test]
fn cached_profile_reports_read_only_wal_after_restoring_database_permissions() {
    use crate::ops::projects::{load_project, ProjectRequest};

    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("event\nlogin\n");
    let db = store.database_path(&id);
    let load = || load_project(&store, ProjectRequest { project_id: id }).unwrap();
    let permissions = fs::metadata(&db).unwrap().permissions();
    let mut read_only = permissions.clone();
    read_only.set_readonly(true);
    fs::set_permissions(&db, read_only).unwrap();
    if fs::OpenOptions::new().write(true).open(&db).is_ok() {
        return;
    }
    assert!(load().read_only);
    fs::set_permissions(&db, permissions.clone()).unwrap();
    assert!(load().read_only);
    for suffix in ["-shm", "-wal"] {
        fs::set_permissions(
            db.with_file_name(format!("{PROJECT_DATABASE}{suffix}")),
            permissions.clone(),
        )
        .unwrap();
    }
    assert!(!load().read_only);
}
