use super::*;

#[cfg(unix)]
#[test]
fn restoring_the_database_rejects_detached_settings_and_annotation_writes() {
    use crate::error::AppError;

    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("event\nreviewed\n");
    let dir = store.project_dir(&id);
    let backup = fixture.path().join("backup");
    let previous = fixture.path().join("previous");
    fs::create_dir(&backup).unwrap();
    fs::copy(store.database_path(&id), project_database_path(&backup)).unwrap();
    // The immutable data still matches, so its revision alone cannot detect this restore.
    fs::hard_link(dir.join("data.parquet"), backup.join("data.parquet")).unwrap();
    let mut project = store.open_project_data(&id).unwrap();
    let saved = save_setting_bytes_checked(&dir, "view_state", b"{}", |_| {
        fs::rename(&dir, &previous)?;
        fs::rename(&backup, &dir)?;
        Ok(true)
    })
    .map_err(AppError::from);
    assert!(matches!(saved, Err(AppError::Conflict(_))), "{saved:?}");
    project.revision.verify().unwrap();
    let edit = patch_flag_if_current(
        &mut project.db,
        &project.revision,
        0,
        &patch("critical"),
        Default::default(),
    );
    assert!(matches!(edit, Err(AppError::Conflict(_))));
    drop(project);
    for case in [dir, previous] {
        assert!(load_setting_bytes(&case, "view_state").unwrap().is_none());
        assert_eq!(project_revision(&case).unwrap(), 0);
        assert!(load_flags(&project_database_path(&case))
            .unwrap()
            .is_empty());
    }
}

#[test]
fn annotation_revisions_read_the_sql_count_without_rewriting_metadata() {
    let fixture = Fixture::registered();
    let connection = sqlite::connect_existing(fixture.path()).unwrap();
    let stored_metadata = || -> String {
        connection
            .query_row("SELECT metadata FROM project_state", [], |row| row.get(0))
            .unwrap()
    };
    let original = stored_metadata();
    let metadata: serde_json::Value = serde_json::from_str(&original).unwrap();
    assert!(metadata.get("flagged_records").is_none());

    connection
        .execute_batch(
            "CREATE TRIGGER reject_metadata_rewrite BEFORE UPDATE OF metadata ON project_state
            BEGIN SELECT RAISE(ABORT, 'unexpected metadata write'); END;",
        )
        .unwrap();
    let count = || {
        read_project_meta(fixture.path())
            .unwrap()
            .unwrap()
            .flagged_records
    };
    assert_eq!(count(), 0);
    let result = patch_flag_atomic(&fixture.flags(), 0, &patch("critical")).unwrap();
    assert_eq!((result.flagged_records, result.revision), (1, 1));
    let memo = AnnotationPatch {
        memo: Some(Some("verified".into())),
        ..Default::default()
    };
    let result = patch_flag_atomic(&fixture.flags(), 0, &memo).unwrap();
    assert_eq!((result.flagged_records, result.revision), (1, 2));
    assert_eq!(count(), 1);
    assert_eq!(stored_metadata(), original);
}

#[test]
fn count_metadata_and_revision_fail_or_commit_with_the_annotation() {
    let fixture = Fixture::registered();
    load_flags(&fixture.flags()).unwrap();
    let connection = sqlite::connect_existing(fixture.path()).unwrap();
    connection.execute_batch("CREATE TRIGGER fail_count BEFORE UPDATE OF revision ON project_state BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;").unwrap();
    let failure = patch_flag_atomic(&fixture.flags(), 0, &patch("critical")).unwrap_err();
    assert!(!crate::error::AppError::from(failure).is_rejection());
    assert_eq!(
        load_flag_snapshot(&fixture.flags()).unwrap(),
        (HashMap::new(), AnnotationVersion::default())
    );
    assert_eq!(
        read_project_meta(fixture.path())
            .unwrap()
            .unwrap()
            .flagged_records,
        0
    );
    connection.execute_batch("DROP TRIGGER fail_count").unwrap();
    let result = patch_flag_atomic(&fixture.flags(), 0, &patch("critical")).unwrap();
    assert_eq!((result.flagged_records, result.revision), (1, 1));
    assert_eq!(
        read_project_meta(fixture.path())
            .unwrap()
            .unwrap()
            .flagged_records,
        1
    );
}

#[test]
fn concurrent_partial_patches_preserve_unmentioned_fields() {
    let fixture = Fixture::registered();
    load_flags(&fixture.flags()).unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let mut handles = vec![];
    for patch in [
        patch("critical"),
        AnnotationPatch {
            memo: Some(Some("investigation".into())),
            ..Default::default()
        },
    ] {
        let barrier = barrier.clone();
        let path = fixture.flags();
        handles.push(std::thread::spawn(move || {
            barrier.wait();
            patch_flag_atomic(&path, 1, &patch).unwrap();
        }));
    }
    barrier.wait();
    for handle in handles {
        handle.join().unwrap();
    }
    let result = load_flag(&fixture.flags(), 1).unwrap().unwrap();
    assert_eq!(result.flag, "critical");
    assert_eq!(result.memo.as_deref(), Some("investigation"));
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 1);
}

#[test]
fn guarded_setting_saves_preserve_unreadable_sqlite_bytes() {
    let fixture = Fixture::registered();
    let unreadable = b"not json";
    save_setting_bytes(fixture.path(), "view_state", unreadable).unwrap();
    assert_eq!(
        load_setting_bytes(fixture.path(), "view_state")
            .unwrap()
            .unwrap(),
        unreadable
    );
    assert!(
        save_setting_bytes_checked(fixture.path(), "view_state", b"{}", |old| {
            serde_json::from_slice::<serde_json::Value>(old.unwrap())?;
            Ok(true)
        })
        .is_err()
    );
    assert_eq!(
        load_setting_bytes(fixture.path(), "view_state")
            .unwrap()
            .unwrap(),
        unreadable
    );
    save_setting(
        fixture.path(),
        "column_profile",
        &serde_json::json!({"width":12}),
    )
    .unwrap();
    assert_eq!(
        load_setting(fixture.path(), "column_profile")
            .unwrap()
            .unwrap()["width"],
        12
    );
    let db = sqlite::connect_existing(fixture.path()).unwrap();
    assert_eq!(
        db.pragma_query_value(None, "cache_size", |row| row.get::<_, i64>(0))
            .unwrap(),
        -2048
    );
}

#[test]
fn inactive_cases_retain_no_database_handles() {
    let fixture = Fixture::new();
    for index in 0..32 {
        let case = fixture.path().join(index.to_string());
        insert_project_meta(&case, &meta(Uuid::new_v4())).unwrap();
        fs::write(case.join("data.parquet"), b"evidence").unwrap();
        save_setting(&case, "profile", &serde_json::json!({"index": index})).unwrap();
        patch_flag_atomic(&project_database_path(&case), 1, &patch("safe")).unwrap();
        let moved = fixture.path().join(format!("moved-{index}"));
        fs::rename(&case, &moved).unwrap();
        assert_eq!(
            load_flag(&project_database_path(&moved), 1)
                .unwrap()
                .unwrap()
                .flag,
            "safe"
        );
        fs::remove_dir_all(moved).unwrap();
    }
    #[cfg(target_os = "linux")]
    {
        let handles = fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|item| fs::read_link(item.ok()?.path()).ok())
            .filter(|path| path.starts_with(fixture.path()))
            .count();
        assert_eq!(handles, 0, "no inactive case connection should remain open");
    }
}

#[test]
fn unknown_flags_are_unflagged_without_losing_raw_annotations() {
    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("name\nAlice\n");
    let update = |flag: &str| {
        crate::ops::flags::update_annotation(
            &store,
            crate::ops::flags::UpdateAnnotationPayload {
                project_id: id,
                row_index: 0,
                patch: AnnotationPatch {
                    flag: Some(flag.into()),
                    memo: Some(Some("keep note".into())),
                    ..Default::default()
                },
            },
        )
        .unwrap()
    };
    assert_eq!(update("safe").flagged_records, 1);
    // Seed an unknown value through raw storage; public annotation writes
    // reject unknown flags before reaching this layer.
    let changed =
        patch_flag_atomic(&store.database_path(&id), 0, &patch("unrecognized label")).unwrap();
    assert_eq!(changed.flagged_records, 0);
    let reopened = ProjectsStore::new(fixture.path().into()).unwrap();
    assert_eq!(reopened.try_find(&id).unwrap().unwrap().flagged_records, 0);
    let (flags, count, version) =
        load_page_flag_snapshot(&reopened.database_path(&id), &[0]).unwrap();
    assert_eq!(count, 0);
    assert_eq!(version, changed.revision);
    let annotation = flags.get(&0).unwrap();
    assert!(!annotation.is_flagged());
    let raw_only = FlagEntry {
        flag: annotation.flag.clone(),
        memo: None,
        tags: vec![],
        bookmarked: false,
    };
    assert!(raw_only.is_annotated());
    assert_eq!(annotation.flag, "unrecognized label");
    assert_eq!(annotation.memo.as_deref(), Some("keep note"));
}
