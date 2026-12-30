use super::*;

fn registered_case() -> (Fixture, DataRevision) {
    let fixture = Fixture::registered();
    let evidence = data_revision(&fixture.flags()).unwrap();
    (fixture, evidence)
}

fn apply_flags(fixture: &Fixture, evidence: &DataRevision, rows: RowSet, flag: &str) {
    apply_bulk_patch(
        &fixture.flags(),
        rows,
        &patch(flag),
        annotation_version(fixture.path()).unwrap(),
        &JobContext::none(),
        evidence,
    )
    .unwrap();
}

fn undo_count(path: &Path) -> Result<usize> {
    let mut db = existing_annotation_connection(path)?;
    Ok(undo_bulk_patch(&mut db, &data_revision(path)?, None, &JobContext::none())?.updated)
}

#[test]
fn durable_undo_survives_reopen_and_preserves_unrelated_edits() {
    if let Some(path) = std::env::var_os("TRIVIUM_TEST_UNDO_CASE") {
        assert_eq!(
            undo_count(&project_database_path(&PathBuf::from(path))).unwrap(),
            2
        );
        return;
    }
    let (fixture, evidence) = registered_case();
    apply_flags(&fixture, &evidence, vec![1, 2].into(), "critical");
    patch_flag_atomic(&fixture.flags(), 9, &patch("safe")).unwrap();
    // A separate process has no access to the writer's memory or connections.
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "storage::tests::bulk_undo::durable_undo_survives_reopen_and_preserves_unrelated_edits",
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
    assert!(undo_count(&fixture.flags()).is_err());
}

#[test]
fn reviewed_undo_rejects_a_replaced_operation_without_consuming_it() {
    use crate::error::{AppError, BulkUndoRejection};
    let (fixture, evidence) = registered_case();
    let path = fixture.flags();
    let version = || annotation_version(fixture.path()).unwrap();
    let apply = |row| apply_flags(&fixture, &evidence, vec![row].into(), "safe");
    apply(1);
    let reviewed = version();
    apply(3);
    let current = version();
    let mut db = existing_annotation_connection(&path).unwrap();
    let mut undo = |expected| {
        undo_bulk_patch(&mut db, &evidence, Some(expected), &JobContext::none())
            .map_err(AppError::from)
    };
    for stale in [
        reviewed,
        AnnotationVersion {
            revision: current.revision,
            ..reviewed
        },
    ] {
        assert!(matches!(
            undo(stale),
            Err(AppError::BulkUndoRejected(BulkUndoRejection::ReviewChanged))
        ));
        assert_eq!(version(), current);
        assert!(load_flag(&path, 3).unwrap().is_some());
    }
    assert_eq!(undo(current).unwrap().updated, 1);
    assert!(load_flag(&path, 1).unwrap().is_some());
    assert!(load_flag(&path, 3).unwrap().is_none());
}

#[test]
fn undo_conflicts_and_budget_errors_keep_the_previous_undo() {
    let (fixture, evidence) = registered_case();
    apply_flags(&fixture, &evidence, RowSet::all(2), "safe");
    let version = annotation_version(fixture.path()).unwrap();
    let too_large = AnnotationPatch {
        memo: Some(Some("x".repeat(512))),
        ..Default::default()
    };
    assert!(undo::apply_bulk_patch_with_limit(
        &fixture.flags(),
        vec![2].into(),
        &too_large,
        version,
        &JobContext::none(),
        100,
        &evidence
    )
    .is_err());
    assert_eq!(annotation_version(fixture.path()).unwrap(), version);
    assert!(load_flag(&fixture.flags(), 2).unwrap().is_none());
    patch_flag_atomic(&fixture.flags(), 1, &patch("critical")).unwrap();
    let before_conflict = load_flag_snapshot(&fixture.flags()).unwrap();
    assert!(undo_count(&fixture.flags())
        .unwrap_err()
        .to_string()
        .contains("changed"));
    assert_eq!(
        load_flag_snapshot(&fixture.flags()).unwrap(),
        before_conflict
    );
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 2);
    patch_flag_atomic(&fixture.flags(), 1, &patch("safe")).unwrap();
    assert_eq!(undo_count(&fixture.flags()).unwrap(), 2);
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 0);
}

#[test]
fn cancelling_after_a_batch_rolls_back_annotations_revision_and_undo() {
    let (fixture, evidence) = registered_case();
    apply_flags(&fixture, &evidence, vec![900].into(), "safe");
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
        RowSet::all(800),
        &patch("critical"),
        version,
        &context,
        &evidence,
    )
    .is_err());
    assert_eq!(annotation_version(fixture.path()).unwrap(), version);
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 1);
    assert!(load_flag(&fixture.flags(), 0).unwrap().is_none());
    assert_eq!(undo_count(&fixture.flags()).unwrap(), 1);
}

#[test]
fn unchanged_bulk_patches_keep_the_previous_undo_and_revision_without_writes() {
    let (fixture, evidence) = registered_case();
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
            vec![1, 2].into(),
            &applied,
            version,
            &JobContext::none(),
            &evidence,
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
            rows.into(),
            &unchanged,
            before.1,
            &JobContext::none(),
            1,
            &evidence,
        )
        .unwrap();
        assert_eq!(result.updated, 0);
        assert_eq!(result.revision, before.1.revision);
        assert_eq!(load_flag_snapshot(&fixture.flags()).unwrap(), before);
    }
    db.execute_batch("DROP TRIGGER reject_noop_insert; DROP TRIGGER reject_noop_delete; DROP TRIGGER reject_noop_undo; DROP TRIGGER reject_noop_revision;").unwrap();
    assert_eq!(undo_count(&fixture.flags()).unwrap(), 2);
    assert!(load_flags(&fixture.flags()).unwrap().is_empty());
    assert_eq!(count_flagged(&fixture.flags()).unwrap(), 0);
}

#[test]
fn sparse_bulk_removals_respect_exclusions_across_id_batches_and_undo() -> Result<()> {
    use crate::project_io::PROJECT_BATCH_ROWS;
    let (fixture, evidence) = registered_case();
    let path = fixture.flags();
    let count = PROJECT_BATCH_ROWS + 1;
    let apply = |rows, patch: &AnnotationPatch, job: &JobContext| {
        apply_bulk_patch(
            &path,
            rows,
            patch,
            annotation_version(fixture.path())?,
            job,
            &evidence,
        )
    };
    let job = JobContext::none();
    assert_eq!(
        apply(RowSet::all(count), &patch("safe"), &job)?.updated,
        count
    );
    let keep = PROJECT_BATCH_ROWS - 1;
    let target = RowSet::Range {
        total: count * 4,
        excluded: Arc::new(vec![keep]),
    };
    assert_eq!(apply(target, &patch(""), &job)?.updated, count - 1);
    assert_eq!(count_flagged(&path)?, 1);
    assert_eq!(load_flag(&path, keep)?.unwrap().flag, "safe");
    let missing = AnnotationPatch {
        remove_tags: vec!["absent".into()],
        ..Default::default()
    };
    let ids: Vec<_> = (0..count * 4).rev().collect();
    let sparse = JobContext::with_job(
        jobs::queue_job(JobKind::Mutation, None)?,
        Some(Arc::new(|event| {
            assert!(event.done <= 1, "visited empty rows")
        })),
    );
    for target in [RowSet::all(count * 4), ids.into()] {
        assert_eq!(apply(target, &missing, &sparse)?.updated, 0);
    }
    assert_eq!(undo_count(&path)?, count - 1);
    assert_eq!(count_flagged(&path)?, count);
    Ok(())
}

#[test]
fn mixed_bulk_undo_budgets_and_restores_only_the_changed_bytes() -> Result<()> {
    let (fixture, evidence) = registered_case();
    let path = fixture.flags();
    let mut unchanged = entry("safe");
    unchanged.memo = Some("large unchanged note".repeat(200));
    upsert_flag(&path, 1, &unchanged)?;
    let db = sqlite::connect_existing(fixture.path())?;
    let original = serde_json::to_string_pretty(&entry(""))?;
    db.execute(
        "INSERT INTO annotations(row_id,entry,flagged) VALUES(2,?1,0)",
        [&original],
    )?;
    let saved = || {
        db.query_row("SELECT entry FROM annotations WHERE row_id=2", [], |r| {
            r.get::<_, String>(0)
        })
    };
    let version = annotation_version(fixture.path())?;
    let apply = |limit| {
        undo::apply_bulk_patch_with_limit(
            &path,
            vec![1, 2].into(),
            &patch("safe"),
            version,
            &JobContext::none(),
            limit,
            &evidence,
        )
    };
    let applied = serde_json::to_string(&entry("safe"))?;
    let bytes = original.len() + applied.len();
    assert!(apply(bytes - 1)
        .unwrap_err()
        .to_string()
        .contains("undo budget"));
    assert_eq!(saved()?, original);
    assert_eq!(apply(bytes)?.updated, 1);
    assert_eq!(project_revision(fixture.path())?, version.revision + 1);
    assert_eq!(load_flag(&path, 1)?.unwrap(), unchanged);
    assert_eq!(saved()?, applied);
    assert_eq!(count_flagged(&path)?, 2);

    // A later edit to the unchanged row must survive undo.
    let edit = AnnotationPatch {
        memo: Some(Some("later edit".into())),
        ..Default::default()
    };
    patch_flag_atomic(&path, 1, &edit)?;
    assert_eq!(undo_count(&path)?, 1);
    assert_eq!(saved()?, original);
    assert_eq!(
        load_flag(&path, 1)?.unwrap().memo.as_deref(),
        Some("later edit")
    );
    assert_eq!(count_flagged(&path)?, 1);
    Ok(())
}

#[test]
fn replacing_all_flags_clears_bulk_undo_even_when_values_match() {
    let (fixture, evidence) = registered_case();
    let flags = HashMap::from([(1, entry("critical")), (2, entry("safe"))]);
    apply_flags(&fixture, &evidence, vec![1].into(), "critical");
    save_flags(&fixture.flags(), &flags).unwrap();
    let error = undo_count(&fixture.flags()).unwrap_err();
    assert_eq!(
        error.to_string(),
        crate::error::BulkUndoRejection::NoOperation.to_string()
    );
    assert_eq!(load_flags(&fixture.flags()).unwrap(), flags);
}

#[test]
fn cancelling_an_unchanged_bulk_scan_preserves_the_old_undo() {
    let (fixture, evidence) = registered_case();
    let rows = RowSet::all(800);
    apply_flags(&fixture, &evidence, rows.clone(), "critical");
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
        &context,
        &evidence,
    )
    .is_err());
    assert_eq!(load_flag_snapshot(&fixture.flags()).unwrap(), before);
    assert_eq!(undo_count(&fixture.flags()).unwrap(), rows.len());
    assert!(load_flags(&fixture.flags()).unwrap().is_empty());
}

#[test]
fn replacement_while_waiting_for_a_write_lock_rejects_single_edits_and_undo() {
    use crate::error::AppError;

    let fixture = Fixture::new();
    let (store, id) = fixture.import_csv("event\nlogin\n");
    let path = store.database_path(&id);
    let job = JobContext::none();
    apply_bulk_patch(
        &path,
        RowSet::all(1),
        &patch("safe"),
        load_flag_snapshot(&path).unwrap().1,
        &job,
        &data_revision(&path).unwrap(),
    )
    .unwrap();
    let before = load_flag_snapshot(&path).unwrap();
    let blocked_project = || {
        let mut project = store.open_project_data(&id).unwrap();
        let blocker = existing_annotation_connection(&path).unwrap();
        blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
        let data = project.revision.path.clone();
        let replacement = fixture.path().join("replacement.parquet");
        fs::copy(&data, &replacement).unwrap();
        project
            .db
            .busy_handler(Some(move |attempt| {
                if attempt != 0 {
                    return false;
                }
                fs::rename(&replacement, &data).unwrap();
                blocker.execute_batch("COMMIT").unwrap();
                true
            }))
            .unwrap();
        project
    };

    let mut project = blocked_project();
    let edit = patch_flag_if_current(
        &mut project.db,
        &project.revision,
        0,
        &patch("critical"),
        None,
    );
    assert!(matches!(edit, Err(AppError::Conflict(_))));
    assert_eq!(load_flag_snapshot(&path).unwrap(), before);

    let mut project = blocked_project();
    let undo =
        undo_bulk_patch(&mut project.db, &project.revision, None, &job).map_err(AppError::from);
    assert!(matches!(undo, Err(AppError::Conflict(_))), "{undo:?}");
    assert_eq!(load_flag_snapshot(&path).unwrap(), before);
    assert_eq!(count_flagged(&path).unwrap(), 1);
    assert_eq!(undo_count(&path).unwrap(), 1);
    assert!(load_flags(&path).unwrap().is_empty());
}

#[test]
fn replacement_after_preview_or_during_writes_preserves_annotations_and_undo() {
    use crate::{
        error::AppError,
        ops::bulk::{bulk_preview, bulk_update, bulk_update_with_job, BulkAnnotatePayload},
    };
    let fixture = Fixture::new();
    let (store, project_id) = fixture.import_csv(&format!("event\n{}", "failed\n".repeat(257)));
    let db = store.database_path(&project_id);
    let data = store.project_dir(&project_id).join("data.parquet");
    let edit = BulkAnnotatePayload {
        project_id,
        target: "all".into(),
        row_indices: None,
        spec: Default::default(),
        patch: patch("critical"),
    };
    let preview = || {
        edit.clone()
            .with_preview(bulk_preview(&store, edit.clone()).unwrap().preview_token)
    };
    let replacement = fixture.path().join("copy.parquet");
    let stale = preview();
    fs::copy(&data, &replacement).unwrap();
    fs::rename(&replacement, &data).unwrap();
    assert!(matches!(
        bulk_update(&store, stale),
        Err(AppError::StalePreview(_))
    ));

    let before = load_flag_snapshot(&db).unwrap();
    fs::copy(&data, &replacement).unwrap();
    let job = JobContext::with_job(
        jobs::queue_job(JobKind::Mutation, Some(project_id)).unwrap(),
        Some(Arc::new(move |progress| {
            assert_eq!(progress.done, 256);
            fs::rename(&replacement, &data).unwrap();
        })),
    );
    let result = bulk_update_with_job(&store, preview(), &job);
    assert!(matches!(result, Err(AppError::Conflict(_))), "{result:?}");
    assert_eq!(load_flag_snapshot(&db).unwrap(), before);
    assert!(undo_count(&db).is_err());
}
