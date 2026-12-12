//! End-to-end raw-source semantics and coherent membership/count snapshots.
use std::{
    fs,
    sync::{Arc, Mutex},
};
use trivium_engine::ops::rows::QueryFilters;

use trivium_engine::{
    annotation::AnnotationPatch,
    condition::{Condition, Node, Op},
    jobs::JobContext,
    ops::{
        self,
        bulk::{bulk_preview, bulk_update, BulkAnnotatePayload},
        flags::{update_annotation, UpdateAnnotationPayload},
        projects::CreateProjectPayload,
        rows::{resolve_project_target, QuerySpec},
    },
    project_io::{
        last_column_read_projection, last_page_projection, project_data_reads, project_read_stats,
        reset_project_read_counters, INTERNAL_ROW_ID,
    },
    store::ProjectsStore,
};
use uuid::Uuid;

mod common;

static TEST_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn annotation_only_and_constant_group_queries_need_no_source_value_reads() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    let root = std::env::temp_dir().join(format!("trivium-query-annotations-{}", Uuid::new_v4()));
    let store = ProjectsStore::new(root.clone()).unwrap();
    let source = root.join("values.csv");
    fs::write(&source, "value\n5\n8\n13\n").unwrap();
    let id = ops::projects::create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index: 1,
            patch: AnnotationPatch {
                flag: Some("critical".into()),
                bookmarked: Some(true),
                ..Default::default()
            },
        },
    )
    .unwrap();
    reset_project_read_counters();
    let target = resolve_project_target(
        &store,
        id,
        &QuerySpec {
            filters: QueryFilters {
                flag_filter: Some("critical".into()),
                bookmarked_only: Some(true),
                ..Default::default()
            },
            ..Default::default()
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(&*target.ids, &[1]);
    assert_eq!(
        project_read_stats().decoded_rows,
        0,
        "annotation-only query decoded source values"
    );
    let constant = QuerySpec {
        filters: QueryFilters {
            condition: Some(Node::Group(trivium_engine::condition::Group {
                kind: trivium_engine::condition::GroupKind::And,
                children: vec![],
            })),
            ..Default::default()
        },
        ..Default::default()
    };
    let target = resolve_project_target(&store, id, &constant, &JobContext::none()).unwrap();
    assert_eq!(
        &*target.ids,
        &[0, 1, 2],
        "constant query lost the source row count"
    );
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn an_empty_bookmark_page_projection_keeps_source_ids_and_notes_without_reading_json_values() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("bookmarks.jsonl");
    fs::write(&source, "{\"value\":9}\n{\"value\":null}\n{\"value\":12}\n").unwrap();
    let id = ops::projects::create_project(
        &store,
        serde_json::from_value(serde_json::json!({ "path": source })).unwrap(),
    )
    .unwrap()
    .meta
    .id;
    for (row_index, memo) in [(0, "First"), (2, "確認\nSecond line")] {
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index,
                patch: AnnotationPatch {
                    flag: Some("critical".into()),
                    memo: Some(Some(memo.into())),
                    tags: Some(vec!["triage".into()]),
                    bookmarked: Some(true),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    reset_project_read_counters();
    let mut revision = None;
    for (offset, row_id, memo) in [(0, 0, "First"), (1, 2, "確認\nSecond line")] {
        let page = ops::rows::query_project_rows_with_projection(
            &store,
            ops::rows::QueryRowsPayload {
                project_id: id,
                spec: QuerySpec {
                    filters: QueryFilters {
                        bookmarked_only: Some(true),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: Some(offset),
                limit: Some(1),
            },
            Some(&[]),
            &JobContext::none(),
        )
        .unwrap();
        assert_eq!(page.offset, offset);
        assert_eq!((page.total_rows, page.total_filtered_rows), (3, 2));
        assert_eq!(page.rows.len(), 1);
        assert!(revision.is_none_or(|revision| page.annotation_revision == revision));
        revision = Some(page.annotation_revision);
        let row = &page.rows[0];
        assert_eq!(row.row_index, row_id);
        assert!(row.cells.is_empty() && row.bookmarked);
        assert_eq!(row.memo.as_deref(), Some(memo));
        assert_eq!(row.flag, "critical");
        assert_eq!(row.tags, ["triage"]);
        assert_eq!(last_page_projection(), [INTERNAL_ROW_ID]);
    }
    assert!(last_column_read_projection().is_empty());
}

fn condition(column: String, op: Op, value: &str) -> QuerySpec {
    QuerySpec {
        filters: QueryFilters {
            condition: Some(Node::Condition(Condition {
                column,
                op,
                values: vec![value.into()],
                negated: false,
            })),
            ..Default::default()
        },
        ..Default::default()
    }
}

#[test]
fn csv_and_jsonl_preserve_raw_values_and_share_cached_ids_without_mixing_annotation_snapshots() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    for (extension, source, text_source, number_source, time_source, empty_ids) in [
        ("csv", "text,number,time,big\n,0007,2026-11-08T01:02:03.000000001+09:00,hidden\nΟΣ,9007199254740993,2026-11-07T16:02:03.000000002Z,hidden\n", "text", "number", "time", vec![0]),
        ("jsonl", "{\"text\":null,\"number\":\"0007\",\"time\":\"2026-11-08T01:02:03.000000001+09:00\",\"big\":\"hidden\"}\n{\"text\":\"ΟΣ\",\"number\":9007199254740993,\"time\":\"2026-11-07T16:02:03.000000002Z\",\"big\":\"hidden\"}\n{}\n{\"text\":\"\"}\n", "/text", "/number", "/time", vec![3]),
    ] {
        let root = std::env::temp_dir().join(format!("trivium-query-snapshot-{}", Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let path = root.join(format!("source.{extension}"));
        fs::write(&path, source).unwrap();
        let store = ProjectsStore::new(root.clone()).unwrap();
        let id = ops::projects::create_project(&store, CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().into_owned(), description: None, delimiter: None, restore_annotations: None,
        }).unwrap().meta.id;
        let columns = common::column_ids(&store, id);
        let job = JobContext::none();
        let text = common::id(&columns, text_source);
        let number = common::id(&columns, number_source);
        let time = common::id(&columns, time_source);
        for (spec, expected) in [
            (condition(text.clone(), Op::Eq, ""), empty_ids),
            (condition(text, Op::Contains, "ος"), vec![1]),
            (condition(number.clone(), Op::Eq, "0007"), vec![0]),
            (condition(number.clone(), Op::Eq, "9007199254740993"), vec![1]),
            (condition(number, Op::Gt, "9007199254740992"), vec![1]),
            (condition(time.clone(), Op::Gt, "2026-11-07T16:02:03.000000001Z"), vec![1]),
        ] {
            let target = resolve_project_target(&store, id, &spec, &job).unwrap();
            assert_eq!(&*target.ids, &expected, "{extension}: {spec:?}");
        }
        reset_project_read_counters();
        let unfiltered = resolve_project_target(&store, id, &QuerySpec::default(), &job).unwrap();
        assert_eq!(project_read_stats().decoded_rows, 0, "source order must use metadata, not a full frame");
        assert_eq!(unfiltered.ids.len(), unfiltered.total_rows);

        let scoped = condition(time, Op::Gt, "2026-11-07T16:02:03.000000001Z");
        // This result is still among the two cached entries from the loop.
        let before = resolve_project_target(&store, id, &scoped, &job).unwrap();
        assert_eq!(before.annotated_filtered, 0);
        update_annotation(&store, UpdateAnnotationPayload {
            project_id: id,
            row_index: 1,
            patch: AnnotationPatch {
                flag: Some("critical".into()),
                bookmarked: Some(true),
                ..Default::default()
            },
        }).unwrap();
        let after = resolve_project_target(&store, id, &scoped, &job).unwrap();
        assert!(Arc::ptr_eq(&before.ids, &after.ids), "data-only query reran after annotation edit");
        assert!(before.flags.is_empty(), "an old snapshot changed underneath its caller");
        assert_eq!(after.flags.get(&1).unwrap().flag, "critical");
        assert_eq!((after.annotated_total, after.annotated_filtered), (1, 1));
        assert!(after.annotation_version.revision > before.annotation_version.revision);

        reset_project_read_counters();
        let flagged = QuerySpec {
            filters: QueryFilters {
                flag_filter: Some("critical".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        let target = resolve_project_target(&store, id, &flagged, &job).unwrap();
        assert_eq!(&*target.ids, &[1]);
        assert!(!last_column_read_projection().contains(&common::id(&columns, if extension == "csv" { "big" } else { "/big" })), "annotation-only membership decoded an unrelated column");
        update_annotation(&store, UpdateAnnotationPayload {
            project_id: id,
            row_index: 1,
            patch: AnnotationPatch {
                flag: Some("safe".into()),
                ..Default::default()
            },
        }).unwrap();
        let changed = resolve_project_target(&store, id, &flagged, &job).unwrap();
        assert!(changed.ids.is_empty(), "annotation-dependent IDs were reused after an edit");
        assert_eq!(target.flags.get(&1).unwrap().flag, "critical");
        fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn single_and_selected_bulk_annotations_never_decode_source_cells() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("annotations.csv");
    fs::write(&source, "id,value\n0,zero\n1,one\n2,two\n3,three\n").unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let id = ops::projects::create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: source.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .unwrap()
    .meta
    .id;
    for (row_index, flag, memo, bookmarked) in [
        (0, Some("safe"), None, None),
        (1, None, Some("note"), None),
        (2, None, None, Some(true)),
    ] {
        reset_project_read_counters();
        let result = update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: id,
                row_index,
                patch: AnnotationPatch {
                    flag: flag.map(str::to_string),
                    memo: memo.map(|value| Some(value.to_string())),
                    bookmarked,
                    ..Default::default()
                },
            },
        )
        .unwrap();
        let entry = result.entry.unwrap();
        assert_eq!(entry.flag, flag.unwrap_or_default());
        assert_eq!(entry.memo.as_deref(), memo);
        assert_eq!(entry.bookmarked, bookmarked.unwrap_or(false));
        assert_eq!(result.flagged_records, 1);
        assert_eq!(
            project_read_stats().decoded_rows,
            0,
            "single annotation decoded source cells"
        );
        assert_eq!(project_data_reads(), 0);
    }
    let mut request = BulkAnnotatePayload {
        project_id: id,
        target: "selection".into(),
        row_indices: Some(vec![1, 3]),
        preview_token: None,
        spec: QuerySpec::default(),
        patch: AnnotationPatch {
            flag: Some("suspicious".into()),
            ..Default::default()
        },
    };
    reset_project_read_counters();
    let preview = bulk_preview(&store, request.clone()).unwrap();
    assert_eq!(preview.count, 2);
    assert_eq!(
        project_read_stats().decoded_rows,
        0,
        "selection preview decoded source cells"
    );
    assert_eq!(project_data_reads(), 0);
    request.preview_token = Some(preview.preview_token);
    reset_project_read_counters();
    assert_eq!(bulk_update(&store, request).unwrap().updated, 2);
    assert_eq!(
        project_read_stats().decoded_rows,
        0,
        "selection apply decoded source cells"
    );
    assert_eq!(project_data_reads(), 0);
    let saved = trivium_engine::storage::load_flags(&store.database_path(&id)).unwrap();
    assert_eq!(saved.len(), 4);
    assert_eq!(saved[&0].flag, "safe");
    assert_eq!(saved[&1].flag, "suspicious");
    assert_eq!(saved[&1].memo.as_deref(), Some("note"));
    assert_eq!(saved[&2].flag, "");
    assert!(saved[&2].bookmarked);
    assert_eq!(saved[&3].flag, "suspicious");
    assert_eq!(saved[&3].memo, None);
}
