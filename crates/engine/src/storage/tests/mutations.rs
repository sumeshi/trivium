use super::*;

#[test]
fn annotation_revisions_read_the_sql_count_without_rewriting_metadata() {
    let fixture = Fixture::registered();
    let connection = sqlite::connect_existing(fixture.path()).unwrap();
    let stored_metadata = || -> String {
        connection
            .query_row("SELECT metadata FROM project_state", [], |row| row.get(0))
            .unwrap()
    };
    let original: serde_json::Value = serde_json::from_str(&stored_metadata()).unwrap();
    assert!(original.get("flagged_records").is_none());

    connection
        .execute_batch(
            "UPDATE project_state SET metadata=json_set(metadata,'$.flagged_records',99);
            CREATE TRIGGER reject_metadata_rewrite BEFORE UPDATE OF metadata ON project_state
            BEGIN SELECT RAISE(ABORT, 'unexpected metadata write'); END;",
        )
        .unwrap();
    let legacy = stored_metadata();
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
    assert_eq!(stored_metadata(), legacy);
}

#[test]
fn count_metadata_and_revision_fail_or_commit_with_the_annotation() {
    let fixture = Fixture::new();
    insert_project_meta(fixture.path(), &meta(Uuid::new_v4())).unwrap();
    load_flags(&fixture.flags()).unwrap();
    let connection = sqlite::connect_existing(fixture.path()).unwrap();
    connection.execute_batch("CREATE TRIGGER fail_count BEFORE UPDATE OF revision ON project_state BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;").unwrap();
    assert!(patch_flag_atomic(&fixture.flags(), 0, &patch("critical")).is_err());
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

fn undo_count(path: &Path) -> usize {
    undo_bulk_patch(path, &JobContext::none()).unwrap().updated
}

#[test]
fn durable_undo_survives_reopen_and_preserves_unrelated_edits() {
    if let Some(path) = std::env::var_os("TRIVIUM_TEST_UNDO_CASE") {
        assert_eq!(undo_count(&project_database_path(&PathBuf::from(path))), 2);
        return;
    }
    let fixture = Fixture::registered();
    let version = load_flag_snapshot(&fixture.flags()).unwrap().1;
    apply_bulk_patch(
        &fixture.flags(),
        [1, 2],
        &patch("critical"),
        version,
        &JobContext::none(),
    )
    .unwrap();
    patch_flag_atomic(&fixture.flags(), 9, &patch("safe")).unwrap();
    // A separate process has no access to the writer's memory or connections.
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "storage::tests::mutations::durable_undo_survives_reopen_and_preserves_unrelated_edits",
        ])
        .env("TRIVIUM_TEST_UNDO_CASE", fixture.path())
        .status()
        .unwrap();
    assert!(status.success());
    assert!(load_flag(&fixture.flags(), 1).unwrap().is_none());
    assert_eq!(
        load_flag(&fixture.flags(), 9).unwrap().unwrap().flag,
        "safe"
    );
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 1);
    assert!(undo_bulk_patch(&fixture.flags(), &JobContext::none()).is_err());
}

#[test]
fn undo_conflicts_and_budget_errors_keep_the_previous_undo() {
    let fixture = Fixture::registered();
    let version = load_flag_snapshot(&fixture.flags()).unwrap().1;
    apply_bulk_patch(
        &fixture.flags(),
        [0, 1],
        &patch("safe"),
        version,
        &JobContext::none(),
    )
    .unwrap();
    let version = annotation_version(fixture.path()).unwrap();
    let too_large = AnnotationPatch {
        memo: Some(Some("x".repeat(512))),
        ..Default::default()
    };
    assert!(undo::apply_bulk_patch_with_limit(
        &fixture.flags(),
        [2],
        &too_large,
        version,
        &JobContext::none(),
        100
    )
    .is_err());
    assert_eq!(annotation_version(fixture.path()).unwrap(), version);
    assert!(load_flag(&fixture.flags(), 2).unwrap().is_none());
    patch_flag_atomic(&fixture.flags(), 1, &patch("critical")).unwrap();
    let before_conflict = load_flag_snapshot(&fixture.flags()).unwrap();
    assert!(undo_bulk_patch(&fixture.flags(), &JobContext::none())
        .unwrap_err()
        .to_string()
        .contains("changed"));
    assert_eq!(
        load_flag_snapshot(&fixture.flags()).unwrap(),
        before_conflict
    );
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 2);
    patch_flag_atomic(&fixture.flags(), 1, &patch("safe")).unwrap();
    assert_eq!(undo_count(&fixture.flags()), 2);
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 0);
}

#[test]
fn cancelling_after_a_batch_rolls_back_annotations_revision_and_undo() {
    let fixture = Fixture::registered();
    let version = load_flag_snapshot(&fixture.flags()).unwrap().1;
    apply_bulk_patch(
        &fixture.flags(),
        [900],
        &patch("safe"),
        version,
        &JobContext::none(),
    )
    .unwrap();
    let guard = jobs::queue_job(JobKind::Mutation, None).unwrap();
    let context = JobContext::with_job(
        guard,
        Some(Arc::new(|progress| {
            assert!(progress.done >= 256);
            jobs::request_cancel(progress.id);
        })),
    );
    let version = annotation_version(fixture.path()).unwrap();
    assert!(apply_bulk_patch(
        &fixture.flags(),
        0..800,
        &patch("critical"),
        version,
        &context
    )
    .is_err());
    assert_eq!(annotation_version(fixture.path()).unwrap(), version);
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 1);
    assert!(load_flag(&fixture.flags(), 0).unwrap().is_none());
    assert_eq!(undo_count(&fixture.flags()), 1);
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

#[test]
fn unchanged_bulk_patches_keep_the_previous_undo_and_revision_without_writes() {
    let fixture = Fixture::registered();
    let version = load_flag_snapshot(&fixture.flags()).unwrap().1;
    let applied = AnnotationPatch {
        flag: Some("critical".into()),
        memo: Some(Some("reviewed".into())),
        add_tags: vec!["case".into()],
        ..Default::default()
    };
    assert_eq!(
        apply_bulk_patch(
            &fixture.flags(),
            [1, 2],
            &applied,
            version,
            &JobContext::none()
        )
        .unwrap()
        .updated,
        2
    );
    let before = load_flag_snapshot(&fixture.flags()).unwrap();
    let db = sqlite::connect_existing(fixture.path()).unwrap();
    db.execute_batch("CREATE TRIGGER reject_noop_insert BEFORE INSERT ON annotations BEGIN SELECT RAISE(ABORT, 'unexpected annotation write'); END;
        CREATE TRIGGER reject_noop_delete BEFORE DELETE ON annotations BEGIN SELECT RAISE(ABORT, 'unexpected annotation delete'); END;
        CREATE TRIGGER reject_noop_undo BEFORE DELETE ON bulk_undo BEGIN SELECT RAISE(ABORT, 'unexpected undo replacement'); END;
        CREATE TRIGGER reject_noop_revision BEFORE UPDATE ON project_state BEGIN SELECT RAISE(ABORT, 'unexpected revision write'); END;").unwrap();
    for (rows, unchanged) in [
        (vec![1, 2], applied),
        (vec![1, 2], AnnotationPatch::default()),
        (
            vec![3, 4],
            AnnotationPatch {
                flag: Some(String::new()),
                memo: Some(None),
                remove_tags: vec!["missing".into()],
                ..Default::default()
            },
        ),
    ] {
        let result = undo::apply_bulk_patch_with_limit(
            &fixture.flags(),
            rows,
            &unchanged,
            before.1,
            &JobContext::none(),
            1,
        )
        .unwrap();
        assert_eq!(result.updated, 0);
        assert_eq!(result.revision, before.1.revision);
        assert_eq!(load_flag_snapshot(&fixture.flags()).unwrap(), before);
    }
    db.execute_batch("DROP TRIGGER reject_noop_insert; DROP TRIGGER reject_noop_delete; DROP TRIGGER reject_noop_undo; DROP TRIGGER reject_noop_revision;").unwrap();
    assert_eq!(undo_count(&fixture.flags()), 2);
    assert!(load_flags(&fixture.flags()).unwrap().is_empty());
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 0);
}

#[test]
fn mixed_bulk_only_counts_and_retains_changed_rows_in_its_undo_budget() {
    let fixture = Fixture::registered();
    let mut unchanged = entry("safe");
    unchanged.memo = Some("large unchanged note".repeat(200));
    upsert_flag(&fixture.flags(), 1, &unchanged).unwrap();
    let version = annotation_version(fixture.path()).unwrap();
    assert_eq!(
        undo::apply_bulk_patch_with_limit(
            &fixture.flags(),
            [1, 2],
            &patch("safe"),
            version,
            &JobContext::none(),
            100
        )
        .unwrap()
        .updated,
        1
    );
    assert_eq!(
        project_revision(fixture.path()).unwrap(),
        version.revision + 1
    );
    assert_eq!(load_flag(&fixture.flags(), 1).unwrap().unwrap(), unchanged);
    let db = sqlite::connect_existing(fixture.path()).unwrap();
    assert_eq!(
        db.query_row("SELECT row_id FROM bulk_undo", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    // An unchanged target was not part of the operation. Its later edit must
    // neither prevent undo nor be overwritten by the old snapshot.
    patch_flag_atomic(
        &fixture.flags(),
        1,
        &AnnotationPatch {
            memo: Some(Some("later edit".into())),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(undo_count(&fixture.flags()), 1);
    assert!(load_flag(&fixture.flags(), 2).unwrap().is_none());
    assert_eq!(
        load_flag(&fixture.flags(), 1)
            .unwrap()
            .unwrap()
            .memo
            .as_deref(),
        Some("later edit")
    );
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 1);
}

#[test]
fn replacing_all_flags_clears_bulk_undo_even_when_values_match() {
    let fixture = Fixture::registered();
    let version = load_flag_snapshot(&fixture.flags()).unwrap().1;
    let flags = HashMap::from([(1, entry("critical")), (2, entry("safe"))]);
    apply_bulk_patch(
        &fixture.flags(),
        [1],
        &patch("critical"),
        version,
        &JobContext::none(),
    )
    .unwrap();
    save_flags(&fixture.flags(), &flags).unwrap();
    let error = undo_bulk_patch(&fixture.flags(), &JobContext::none()).unwrap_err();
    assert_eq!(
        error.to_string(),
        crate::error::BulkUndoRejection::NoOperation.to_string()
    );
    assert_eq!(load_flags(&fixture.flags()).unwrap(), flags);
}

#[test]
fn cancelling_an_unchanged_bulk_scan_preserves_the_old_undo() {
    let fixture = Fixture::registered();
    let rows = 0..800;
    let version = load_flag_snapshot(&fixture.flags()).unwrap().1;
    apply_bulk_patch(
        &fixture.flags(),
        rows.clone(),
        &patch("critical"),
        version,
        &JobContext::none(),
    )
    .unwrap();
    let before = load_flag_snapshot(&fixture.flags()).unwrap();
    let guard = jobs::queue_job(JobKind::Mutation, None).unwrap();
    let context = JobContext::with_job(
        guard,
        Some(Arc::new(|progress| {
            jobs::request_cancel(progress.id);
        })),
    );
    assert!(apply_bulk_patch(
        &fixture.flags(),
        rows.clone(),
        &patch("critical"),
        before.1,
        &context
    )
    .is_err());
    assert_eq!(load_flag_snapshot(&fixture.flags()).unwrap(), before);
    assert_eq!(undo_count(&fixture.flags()), rows.len());
    assert!(load_flags(&fixture.flags()).unwrap().is_empty());
}
