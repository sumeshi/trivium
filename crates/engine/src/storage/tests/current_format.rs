use super::*;

#[test]
fn copied_read_only_case_rebuilds_its_profile_without_enabling_edits() {
    use crate::error::AppError;
    use crate::ops::projects::{load_column_kinds_with_job, load_project, ProjectRequest};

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
        load_column_kinds_with_job(&store, id, &JobContext::none()).unwrap(),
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

#[test]
fn replacing_data_during_profile_rebuild_rejects_the_result_and_cache() {
    use crate::{
        error::AppError,
        ops::projects::{load_project_with_job, ProjectRequest},
    };

    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("event\nreviewed\n");
    let dir = store.project_dir(&id);
    remove_setting(&dir, "column_profile").unwrap();
    let path = dir.join("data.parquet");
    let copy = dir.join("replacement.parquet");
    let original = dir.join("original.parquet");
    fs::copy(&path, &copy).unwrap();
    let job = JobContext::with_job(
        jobs::queue_job(JobKind::Load, Some(id)).unwrap(),
        Some(Arc::new(move |progress| {
            if progress.done == 0 {
                fs::rename(&path, &original).unwrap();
                fs::rename(&copy, &path).unwrap();
            }
        })),
    );
    let result = load_project_with_job(&store, ProjectRequest { project_id: id }, &job);
    assert!(matches!(result, Err(AppError::Conflict(_))));
    assert!(load_setting_bytes(&dir, "column_profile")
        .unwrap()
        .is_none());
}

#[test]
fn existing_database_opens_do_not_recreate_missing_cases_or_database_files() {
    let fixture = Fixture::new();
    let directory = fixture.path().join("case");
    let metadata = meta(Uuid::new_v4());
    insert_project_meta(&directory, &metadata).unwrap();
    assert_eq!(
        read_project_meta(&directory).unwrap().unwrap().id,
        metadata.id
    );
    assert!(project_was_registered(&directory).unwrap());
    // A request can obtain project metadata just before deletion moves the directory.
    assert!(project_database_path(&directory).exists());
    fs::remove_dir_all(&directory).unwrap();
    assert!(load_setting_bytes(&directory, "view_state").is_err());
    assert!(save_setting_bytes_checked(&directory, "view_state", b"{}", |_| Ok(true)).is_err());
    assert!(patch_flag_atomic(&project_database_path(&directory), 0, &patch("critical")).is_err());
    assert!(project_revision(&directory).is_err());
    assert!(update_project_meta(&directory, |_| {}).is_err());
    assert!(read_project_meta(&directory).unwrap().is_none());
    assert!(!project_was_registered(&directory).unwrap());
    assert!(!directory.exists());

    fs::create_dir(&directory).unwrap();
    let evidence = directory.join("data.parquet");
    fs::write(&evidence, b"preserved case data").unwrap();
    assert!(sqlite::connect_existing(&directory).is_err());
    assert!(!project_database_path(&directory).exists());
    assert_eq!(fs::read(&evidence).unwrap(), b"preserved case data");
    fs::write(project_database_path(&directory), b"").unwrap();
    assert!(load_flag_snapshot(&project_database_path(&directory)).is_err());
    assert!(read_project_meta(&directory).is_err());
    assert_eq!(
        fs::metadata(project_database_path(&directory))
            .unwrap()
            .len(),
        0
    );
    let corrupt = b"invalid SQLite data";
    fs::write(project_database_path(&directory), corrupt).unwrap();
    assert!(read_project_meta(&directory).is_err());
    assert!(project_was_registered(&directory).is_err());
    assert_eq!(
        fs::read(project_database_path(&directory)).unwrap(),
        corrupt
    );
}

#[test]
fn sqlite_cases_persist_annotations_settings_and_metadata() {
    let fixture = Fixture::new();
    let id = Uuid::new_v4();
    let store = ProjectsStore::new(fixture.path().into()).unwrap();
    store.insert(meta(id)).unwrap();
    fs::write(store.project_dir(&id).join("data.parquet"), b"evidence").unwrap();
    patch_flag_atomic(&store.database_path(&id), 5, &patch("critical")).unwrap();
    save_setting(
        &store.project_dir(&id),
        "fixture",
        &serde_json::json!({"value": 42}),
    )
    .unwrap();
    let reopened = ProjectsStore::new(fixture.path().into()).unwrap();
    assert_eq!(reopened.try_all().unwrap().len(), 1);
    let saved = reopened.try_find(&id).unwrap().unwrap();
    assert_eq!(saved.flagged_records, 1);
    assert_eq!(saved.created_with_version, crate::version::CURRENT);
    assert_eq!(
        load_flag(&reopened.database_path(&id), 5)
            .unwrap()
            .unwrap()
            .flag,
        "critical"
    );
    assert_eq!(
        load_setting(&reopened.project_dir(&id), "fixture")
            .unwrap()
            .unwrap()["value"],
        42
    );
}

#[test]
fn sidecar_only_storage_is_rejected_without_creating_an_empty_database() {
    for name in ["flags.json", "flags.db", "view_state.json"] {
        let fixture = Fixture::new();
        let path = fixture.path().join(name);
        if name == "flags.db" {
            fs::create_dir(&path).unwrap();
            fs::write(path.join("db"), b"unsupported annotation storage").unwrap();
        } else {
            fs::write(&path, b"unsupported project storage").unwrap();
        }
        assert!(load_flags(&fixture.flags()).is_err());
        let error = insert_project_meta(fixture.path(), &meta(Uuid::new_v4())).unwrap_err();
        assert!(
            error.to_string().contains("Unsupported project storage"),
            "{error:#}"
        );
        assert!(load_setting_bytes(fixture.path(), "view_state").is_err());
        assert!(!project_database_path(fixture.path()).exists());
        assert_eq!(fs::read_dir(fixture.path()).unwrap().count(), 1);
        let retained = if name == "flags.db" {
            path.join("db")
        } else {
            path
        };
        assert!(fs::read(retained).unwrap().starts_with(b"unsupported"));
    }
}

#[test]
fn annotation_operations_require_the_current_database_path() {
    let fixture = Fixture::new();
    let error = load_flags(&fixture.path().join("flags.json")).unwrap_err();
    assert!(error.to_string().contains("project.sqlite is required"));
    assert_eq!(fs::read_dir(fixture.path()).unwrap().count(), 0);
}

#[test]
fn unsupported_saved_cases_fail_checked_listing_without_changing_files() {
    let fixture = Fixture::new();
    let store = ProjectsStore::new(fixture.path().into()).unwrap();
    let id = Uuid::new_v4();
    let directory = store.project_dir(&id);
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join("data.parquet"), b"preserved evidence").unwrap();
    assert!(store
        .try_all()
        .unwrap_err()
        .to_string()
        .contains("project.sqlite is required"));
    assert!(store
        .try_find(&id)
        .unwrap_err()
        .to_string()
        .contains("project.sqlite is required"));
    assert_eq!(
        fs::read(directory.join("data.parquet")).unwrap(),
        b"preserved evidence"
    );
    assert_eq!(fs::read_dir(directory).unwrap().count(), 1);
}

#[test]
fn unsupported_project_versions_are_rejected_before_writes_or_metadata_use() {
    let fixture = Fixture::new();
    let mut metadata = meta(Uuid::new_v4());
    metadata.created_with_version = "0.7.0".into();
    assert!(insert_project_meta(fixture.path(), &metadata).is_err());
    assert!(!project_database_path(fixture.path()).exists());
    metadata.created_with_version = crate::version::CURRENT.into();
    insert_project_meta(fixture.path(), &metadata).unwrap();
    let db = sqlite::connect_existing(fixture.path()).unwrap();
    db.execute(
        "UPDATE project_state SET metadata=json_remove(json_set(metadata,'$.created_with_version','0.7.0'),'$.has_json_types')",
        [],
    )
    .unwrap();
    drop(db);
    let bytes = fs::read(project_database_path(fixture.path())).unwrap();
    let error = read_project_meta(fixture.path()).unwrap_err();
    assert!(error
        .to_string()
        .contains("Incompatible project. Created with Trivium 0.7.0"));
    assert!(update_project_meta(fixture.path(), |meta| meta.name = "changed".into()).is_err());
    assert_eq!(
        fs::read(project_database_path(fixture.path())).unwrap(),
        bytes
    );
}

#[test]
fn unreadable_metadata_still_identifies_the_creator() {
    let fixture = Fixture::registered();
    let db = sqlite::connect_existing(fixture.path()).unwrap();
    db.execute(
        "UPDATE project_state SET metadata=?1",
        [r#"{"created_with_version":"0.8.1","new_format":true}"#],
    )
    .unwrap();
    let error = read_project_meta(fixture.path()).unwrap_err();
    assert!(error.to_string().contains("Created with Trivium 0.8.1"));
}

#[test]
fn updating_datetime_formats_preserves_unrelated_metadata() {
    let fixture = Fixture::registered();
    let id = read_project_meta(fixture.path()).unwrap().unwrap().id;
    let db = sqlite::connect_existing(fixture.path()).unwrap();
    db.execute(
        "UPDATE project_state SET metadata=json_set(metadata,'$.extra',42)",
        [],
    )
    .unwrap();
    for (expected, pattern) in [(None, Some("yyyy-MM-dd")), (Some("yyyy-MM-dd"), None)] {
        update_datetime_format(
            fixture.path(),
            id,
            "c000001".into(),
            expected,
            pattern.map(str::to_owned),
        )
        .unwrap();
        let (extra, stored): (i64, Option<String>) = db.query_row(
            "SELECT json_extract(metadata,'$.extra'), json_extract(metadata,'$.datetime_formats.c000001') FROM project_state",
            [], |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(extra, 42);
        assert_eq!(stored.as_deref(), pattern);
    }
}

#[test]
fn datetime_edits_check_only_the_edited_column_and_refresh_all_kinds() {
    use crate::ops::projects::datetime_format::{save_datetime_format, DateTimeFormatRequest};

    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("start,end\n03/12/2026,04/12/2026\nunknown,unknown\n");
    let columns = store.try_find(&id).unwrap().unwrap().columns;
    let edit = |index: usize, expected: Option<&str>, pattern: Option<&str>| {
        save_datetime_format(
            &store,
            DateTimeFormatRequest {
                project_id: id,
                column_id: columns[index].id.clone(),
                pattern: pattern.map(str::to_owned),
            },
            expected,
        )
    };
    let pattern = Some("dd/MM/yyyy");
    edit(0, None, pattern).unwrap();
    assert!(edit(0, None, None).is_err());
    assert!(edit(0, None, Some("MM/dd/yyyy")).is_err());
    edit(0, None, pattern).unwrap();
    let both = edit(1, None, pattern).unwrap();
    let load = || {
        crate::ops::projects::load_project(
            &store,
            crate::ops::projects::ProjectRequest { project_id: id },
        )
        .unwrap()
    };
    assert_eq!(both.datetime_formats.unwrap().len(), 2);
    let both_kinds = load().column_kinds;
    for column in &columns {
        assert_eq!(both_kinds[&column.id], "datetime");
    }
    edit(0, pattern, None).unwrap();
    assert!(edit(0, pattern, Some("MM/dd/yyyy")).is_err());
    let latest = edit(1, pattern, pattern).unwrap();
    let detail = load();
    assert_eq!(detail.inferred_column_kinds.len(), 1);
    assert_eq!(detail.inferred_column_kinds[&columns[1].id], "string");
    let latest_kinds = detail.column_kinds;
    assert_eq!(latest_kinds[&columns[0].id], "string");
    assert_eq!(latest_kinds[&columns[1].id], "datetime");
    assert_eq!(latest.datetime_formats.unwrap().len(), 1);
}

#[test]
fn description_edits_preserve_other_metadata_and_reject_stale_writes() {
    use crate::ops::projects::save_project_description;

    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("event\nlogin\n");
    let dir = store.project_dir(&id);
    let db = sqlite::connect_existing(&dir).unwrap();
    db.execute(
        "UPDATE project_state SET metadata=json_set(metadata,'$.extra',42)",
        [],
    )
    .unwrap();
    let description = Some("Host \"A\"\n2026-05-18");
    save_project_description(&store, id, None, description).unwrap();
    assert!(save_project_description(&store, id, None, Some("stale")).is_err());
    assert_eq!(
        store.try_find(&id).unwrap().unwrap().description.as_deref(),
        description
    );
    save_project_description(&store, id, description, None).unwrap();
    assert!(store.try_find(&id).unwrap().unwrap().description.is_none());
    let extra: i64 = db
        .query_row(
            "SELECT json_extract(metadata,'$.extra') FROM project_state",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(extra, 42);
    store.remove(&id).unwrap();
    assert!(save_project_description(&store, id, None, Some("deleted")).is_err());
}

#[test]
fn registration_uses_the_transactional_annotation_count() {
    let fixture = Fixture::new();
    sqlite::open_for_registration(fixture.path()).unwrap();
    save_flags(&fixture.flags(), &HashMap::from([(5, entry("critical"))])).unwrap();
    let metadata = meta(Uuid::new_v4());
    insert_project_meta(fixture.path(), &metadata).unwrap();
    assert_eq!(
        read_project_meta(fixture.path())
            .unwrap()
            .unwrap()
            .flagged_records,
        1
    );
}

#[test]
fn corrupt_sqlite_is_reported_without_replacing_it() {
    let fixture = Fixture::new();
    let corrupt = b"this is not SQLite";
    fs::write(project_database_path(fixture.path()), corrupt).unwrap();
    assert!(load_flags(&fixture.flags()).is_err());
    assert_eq!(
        fs::read(project_database_path(fixture.path())).unwrap(),
        corrupt
    );
}

#[test]
fn an_unrecognized_sqlite_schema_is_never_initialized_as_an_empty_case() {
    for existing_schema in [
        "CREATE TABLE preserved(payload TEXT); INSERT INTO preserved VALUES('evidence');",
        "CREATE VIEW preserved AS SELECT 1;",
    ] {
        let fixture = Fixture::new();
        let path = project_database_path(fixture.path());
        let db = rusqlite::Connection::open(&path).unwrap();
        db.execute_batch(existing_schema).unwrap();
        drop(db);
        let before = fs::read(&path).unwrap();
        let error = load_flags(&fixture.flags()).unwrap_err();
        assert!(error.to_string().contains("unrecognized schema"));
        let error = insert_project_meta(fixture.path(), &meta(Uuid::new_v4())).unwrap_err();
        assert!(error.to_string().contains("unrecognized schema"));
        assert_eq!(fs::read(path).unwrap(), before);
    }
}
