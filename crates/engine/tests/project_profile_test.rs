//! Import profiling is reusable metadata, never an eager frame on case switch.

use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
    sync::{Mutex, MutexGuard},
};

use polars::prelude::*;

use trivium_engine::{
    jobs::JobContext,
    models::ProjectMeta,
    ops::projects::{
        create_project,
        datetime_format::{save_datetime_format, DateTimeFormatRequest},
        load_column_kinds_with_job, load_project_with_job, ProjectRequest,
    },
    project_io::{
        project_full_reads, project_read_stats, reset_project_read_counters, PROJECT_BATCH_ROWS,
    },
    storage::{
        load_flags, load_setting, load_setting_bytes, remove_setting, save_setting,
        save_setting_bytes,
    },
    store::ProjectsStore,
};

static LOCK: Mutex<()> = Mutex::new(());
fn guard() -> MutexGuard<'static, ()> {
    LOCK.lock().unwrap_or_else(|error| error.into_inner())
}

fn import(store: &ProjectsStore, path: &Path) -> ProjectMeta {
    create_project(store, common::import_payload(path))
        .unwrap()
        .meta
}

#[test]
fn fresh_import_metadata_and_kinds_never_decode_rows() {
    let _guard = guard();
    let (fixture, store) = common::workspace();
    let path = fixture.path().join("evidence.csv");
    fs::write(
        &path,
        "message,id,time\nhello,18446744073709551615,2024-01-01T00:00:00.123456789Z\n",
    )
    .unwrap();
    let meta = import(&store, &path);
    let saved = trivium_engine::storage::read_project_meta(&store.project_dir(&meta.id))
        .unwrap()
        .unwrap();
    assert_eq!(
        saved.created_with_version.as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );
    let profile = load_setting(&store.project_dir(&meta.id), "column_profile")
        .unwrap()
        .unwrap();
    assert!(profile.get("signature").is_some());
    for _ in 0..2 {
        reset_project_read_counters();
        let loaded = load_project_with_job(
            &store,
            ProjectRequest {
                project_id: meta.id,
            },
            &JobContext::none(),
        )
        .unwrap();
        assert_eq!(
            loaded.columns,
            meta.columns
                .iter()
                .map(|col| col.id.clone())
                .collect::<Vec<_>>()
        );
        assert_eq!(loaded.column_kinds[&meta.columns[0].id], "string");
        assert_eq!(loaded.column_kinds[&meta.columns[1].id], "int");
        assert_eq!(loaded.column_kinds[&meta.columns[2].id], "datetime");
        assert_eq!(project_read_stats().decoded_rows, 0);
        assert_eq!(project_full_reads(), 0);
        assert_eq!(
            load_column_kinds_with_job(&store, meta.id, &JobContext::none()).unwrap(),
            loaded.column_kinds
        );
        assert_eq!(project_read_stats().decoded_rows, 0);
    }
}

#[test]
fn classifications_merge_across_real_import_batches() {
    let _guard = guard();
    let (fixture, store) = common::workspace();
    let path = fixture.path().join("mixed.csv");
    let mut writer = BufWriter::new(File::create(&path).unwrap());
    writeln!(writer, "numeric,mixed,late_number,text,blank").unwrap();
    for _ in 0..50_000 {
        writeln!(writer, "1,2024-01-01,,alpha,").unwrap();
    }
    writeln!(writer, "1.5,2,42,3,").unwrap();
    writer.flush().unwrap();
    drop(writer);
    let meta = import(&store, &path);
    reset_project_read_counters();
    let kinds = load_column_kinds_with_job(&store, meta.id, &JobContext::none()).unwrap();
    for (column, expected) in meta
        .columns
        .iter()
        .zip(["float", "string", "int", "string", "string"])
    {
        assert_eq!(kinds[&column.id], expected);
    }
    assert_eq!(project_read_stats().decoded_rows, 0);
}

#[test]
fn missing_profile_is_built_once_then_invalidated_by_data_signature() {
    let _guard = guard();
    let (fixture, store) = common::workspace();
    let path = fixture.path().join("profile.csv");
    fs::write(&path, "value\n1\n2\n3\n").unwrap();
    let meta = import(&store, &path);
    let dir = store.project_dir(&meta.id);
    remove_setting(&dir, "column_profile").unwrap();
    reset_project_read_counters();
    let first = load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(first.column_kinds[&meta.columns[0].id], "int");
    assert_eq!(project_read_stats().decoded_rows, 3);
    assert_eq!(project_full_reads(), 0);
    reset_project_read_counters();
    load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(project_read_stats().decoded_rows, 0);

    // Changed data invalidates the cached profile for the same column IDs.
    let values = ["changed", "text", "rows"];
    let replacement = DataFrame::new_infer_height(vec![
        Series::new(meta.columns[0].id.as_str().into(), values).into(),
        Series::new(
            "__original".into(),
            values.map(|value| serde_json::json!([value]).to_string()),
        )
        .into(),
        Series::new("__rowid".into(), [0_i64, 1, 2]).into(),
        Series::new("__trivium_source_record".into(), [2_i64, 3, 4]).into(),
    ])
    .unwrap();
    common::rewrite_case_data(&store, meta.id, &replacement);
    reset_project_read_counters();
    let changed = load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(changed.column_kinds[&meta.columns[0].id], "string");
    assert_eq!(project_read_stats().decoded_rows, 3);
    reset_project_read_counters();
    load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(project_read_stats().decoded_rows, 0);
}

#[test]
fn malformed_derived_profile_rebuilds_without_blocking_evidence() {
    let _guard = guard();
    let (fixture, store) = common::workspace();
    let path = fixture.path().join("corrupt-cache.csv");
    fs::write(&path, "value\n1\n2\n").unwrap();
    let meta = import(&store, &path);
    let dir = store.project_dir(&meta.id);
    save_setting_bytes(&dir, "column_profile", b"{broken").unwrap();
    reset_project_read_counters();
    let loaded = load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(loaded.column_kinds[&meta.columns[0].id], "int");
    assert_eq!(project_read_stats().decoded_rows, 2);
    assert!(load_setting(&dir, "column_profile").unwrap().is_some());
    remove_setting(&dir, "column_profile").unwrap();
    reset_project_read_counters();
    load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(project_read_stats().decoded_rows, 2);
    reset_project_read_counters();
    load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(project_read_stats().decoded_rows, 0);
}

#[test]
fn stale_parser_profile_refreshes_once_without_changing_widths_or_investigation() {
    let _guard = guard();
    let (fixture, store) = common::workspace();
    let path = fixture.path().join("newly-recognized.csv");
    let source = format!(
        "Timestamp,message,value\n2026/1/2 3:04:05,keep,1e-{}\n2026/1/2 4:05:06,later,0\n",
        "9".repeat(40)
    );
    fs::write(&path, &source).unwrap();
    let meta = import(&store, &path);
    let dir = store.project_dir(&meta.id);
    let timestamp = &meta.columns[0].id;
    let message = &meta.columns[1].id;
    let value = &meta.columns[2].id;

    let mut old = load_setting(&dir, "column_profile").unwrap().unwrap();
    let current_version = old["inference_version"].as_u64().unwrap();
    old["inference_version"] = serde_json::json!(2);
    old["kinds"][timestamp] = serde_json::json!("string");
    old["kinds"][value] = serde_json::json!("float");
    old["widths"][timestamp] = serde_json::json!(123);
    old["widths"][message] = serde_json::json!(77);
    save_setting(&dir, "column_profile", &old).unwrap();

    trivium_engine::ops::flags::update_annotation(
        &store,
        serde_json::from_value(serde_json::json!({
            "projectId": meta.id, "row_index": 0, "flag": "critical",
            "memo": "<CommandLine>whoami</CommandLine>",
            "tags": ["review"], "bookmarked": true,
        }))
        .unwrap(),
    )
    .unwrap();
    let annotations = load_flags(&store.database_path(&meta.id)).unwrap();
    let view = trivium_engine::models::ViewState {
        search: "keep".into(),
        column_widths: std::collections::BTreeMap::from([(timestamp.clone(), 321.0)]),
        ..Default::default()
    };
    save_setting(&dir, "view_state", &serde_json::to_value(view).unwrap()).unwrap();
    let view_bytes = load_setting_bytes(&dir, "view_state").unwrap();
    let parquet_before = fs::read(dir.join("data.parquet")).unwrap();

    reset_project_read_counters();
    let refreshed = load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(refreshed.column_kinds[value], "string");
    assert_eq!(refreshed.column_kinds[timestamp], "datetime");
    assert_eq!(refreshed.column_max_chars[timestamp], 123);
    assert_eq!(refreshed.column_max_chars[message], 77);
    assert_eq!(project_read_stats().decoded_rows, 2);
    assert_eq!(project_full_reads(), 0);
    let saved = load_setting(&dir, "column_profile").unwrap().unwrap();
    assert_eq!(saved["inference_version"].as_u64(), Some(current_version));
    assert_eq!(saved["kinds"][timestamp], "datetime");
    assert_eq!(saved["kinds"][value], "string");
    assert_eq!(
        load_flags(&store.database_path(&meta.id)).unwrap(),
        annotations
    );
    assert_eq!(load_setting_bytes(&dir, "view_state").unwrap(), view_bytes);
    assert_eq!(fs::read(dir.join("data.parquet")).unwrap(), parquet_before);
    assert_eq!(fs::read_to_string(&path).unwrap(), source);

    reset_project_read_counters();
    let cached = load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(cached.column_kinds, refreshed.column_kinds);
    assert_eq!(cached.column_max_chars, refreshed.column_max_chars);
    assert_eq!(project_read_stats().decoded_rows, 0);
    assert_eq!(project_full_reads(), 0);
}

#[test]
fn saving_datetime_format_never_rebuilds_the_profile() {
    let _guard = guard();
    let rows = 2 * PROJECT_BATCH_ROWS + 1;
    for stale in [false, true] {
        let (fixture, store) = common::workspace();
        let path = fixture.path().join("formats.csv");
        let mut source = String::from("time,value\n");
        for row in 0..rows {
            source.push_str(&format!("2026-01-01,{row}\n"));
        }
        fs::write(&path, source).unwrap();
        let meta = import(&store, &path);
        let dir = store.project_dir(&meta.id);
        let column = meta.columns[0].id.clone();
        if stale {
            let mut profile = load_setting(&dir, "column_profile").unwrap().unwrap();
            profile["inference_version"] = serde_json::json!(999);
            save_setting(&dir, "column_profile", &profile).unwrap();
        } else {
            remove_setting(&dir, "column_profile").unwrap();
        }

        reset_project_read_counters();
        let saved = save_datetime_format(
            &store,
            DateTimeFormatRequest {
                project_id: meta.id,
                column_id: column.clone(),
                pattern: Some("yyyy-MM-dd".into()),
            },
            None,
        )
        .unwrap();
        assert_eq!(
            saved.datetime_formats.as_ref().unwrap()[&column],
            "yyyy-MM-dd"
        );
        assert!(
            saved.column_kinds.is_none(),
            "an unavailable profile must not be rebuilt or reported"
        );
        let stats = project_read_stats();
        assert_eq!(stats.decoded_rows, 0, "{stats:?}");
        assert_eq!(stats.max_batch_rows, 0, "{stats:?}");
        assert_eq!(project_full_reads(), 0);
        let persisted = load_setting(&dir, "column_profile").unwrap();
        if stale {
            assert_eq!(
                persisted.unwrap()["inference_version"],
                serde_json::json!(999),
                "save must leave the stale cache for a heavy reload to replace"
            );
        } else {
            assert!(
                persisted.is_none(),
                "save must not create a profile on the storage worker"
            );
        }
        let saved_meta = trivium_engine::storage::read_project_meta(&dir)
            .unwrap()
            .unwrap();
        assert_eq!(saved_meta.datetime_formats.unwrap()[&column], "yyyy-MM-dd");
    }
}

#[test]
fn same_size_same_mtime_replacement_invalidates_profile_and_query() {
    use trivium_engine::ops::rows::{
        query_project_rows, QueryFilters, QueryRowsPayload, QuerySpec,
    };
    let _guard = guard();
    let (fixture, store) = common::workspace();
    let path = fixture.path().join("replace.csv");
    fs::write(&path, "value\n1\n2\n3\n").unwrap();
    let meta = import(&store, &path);
    let dir = store.project_dir(&meta.id);
    let column = meta.columns[0].id.clone();

    let mut profile = load_setting(&dir, "column_profile").unwrap().unwrap();
    profile["widths"][&column] = serde_json::json!(999);
    save_setting(&dir, "column_profile", &profile).unwrap();

    let data_path = dir.join("data.parquet");
    let before = fs::metadata(&data_path).unwrap();
    let search = || {
        query_project_rows(
            &store,
            QueryRowsPayload {
                project_id: meta.id,
                spec: QuerySpec {
                    filters: QueryFilters {
                        search: Some("1".into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap()
        .total_filtered_rows
    };
    assert_eq!(search(), 1);
    let replacement_path = dir.join("replacement.parquet");
    let values = ["a", "b", "c"];
    let originals: Vec<String> = values
        .iter()
        .map(|value| serde_json::json!([value]).to_string())
        .collect();
    let replacement = DataFrame::new_infer_height(vec![
        Series::new(column.as_str().into(), values).into(),
        Series::new("__original".into(), originals).into(),
        Series::new("__rowid".into(), [0_i64, 1, 2]).into(),
        Series::new("__trivium_source_record".into(), [2_i64, 3, 4]).into(),
    ])
    .unwrap();
    let mut writer = trivium_engine::project_io::BatchDataWriter::create(
        &replacement_path,
        &meta.columns,
        meta.id,
        false,
    )
    .unwrap();
    writer.write_batch(&replacement).unwrap();
    writer.finish().unwrap();
    assert_eq!(fs::metadata(&replacement_path).unwrap().len(), before.len());
    File::options()
        .write(true)
        .open(&replacement_path)
        .unwrap()
        .set_modified(before.modified().unwrap())
        .unwrap();
    fs::rename(&replacement_path, &data_path).unwrap();
    let after = fs::metadata(&data_path).unwrap();
    assert_eq!(after.len(), before.len());
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
    assert_eq!(search(), 0);

    reset_project_read_counters();
    let refreshed = load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(refreshed.column_kinds[&column], "string");
    assert_eq!(refreshed.column_max_chars[&column], column.chars().count());
    assert_eq!(project_read_stats().decoded_rows, 3);
    reset_project_read_counters();
    let cached = load_project_with_job(
        &store,
        ProjectRequest {
            project_id: meta.id,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(cached.column_kinds, refreshed.column_kinds);
    assert_eq!(cached.column_max_chars, refreshed.column_max_chars);
    assert_eq!(project_read_stats().decoded_rows, 0);
}

mod common;
