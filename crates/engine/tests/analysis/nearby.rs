//! Nearby windows produce independently annotated cases from all source rows.
use std::{collections::HashMap, fs, sync::Arc};

use tempfile::TempDir;
use trivium_engine::{
    import::options::ImportOptions,
    jobs::{self, JobContext, JobKind},
    models::{FlagEntry, IocCellMatch, IocEntry},
    ops::{
        export::{export_project, ExportProjectPayload},
        iocs::{export_iocs, import_iocs, ExportIocsPayload, ImportIocsPayload},
        nearby::{open_nearby_csv, OpenNearbyCsvPayload},
        projects::{create_project, is_temporary_project, list_projects, CreateProjectPayload},
        rows::QuerySpec,
        surround::{surrounding_rows, SurroundMode, SurroundingRowsPayload},
    },
    storage::{load_flags, save_flags},
    store::ProjectsStore,
};
use uuid::Uuid;

use crate::common;

#[test]
fn nearby_csv_keeps_unnamed_headers_null_fields_and_existing_ioc_bindings() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.csv");
    fs::write(
        &source,
        concat!(
            "time,,column 2,tail\n",
            "2026-12-03T12:01:00Z,middle,right\n",
            "2026-12-03T12:00:00Z\n",
            "2026-12-03T12:02:00Z,other,\n",
        ),
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let mut project = create_project(
        &store,
        CreateProjectPayload {
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: Some(ImportOptions {
                recover: true,
                ..Default::default()
            }),
        },
    )
    .unwrap()
    .meta;
    let rules = root.path().join("rules.csv").to_string_lossy().into_owned();
    export_iocs(
        &store,
        ExportIocsPayload {
            project_id: project.id,
            destination: rules.clone(),
            allow_overwrite: false,
            entries: Some(vec![IocEntry {
                flag: "safe".into(),
                tag: "review".into(),
                query: String::new(),
                pending_apply: false,
                cell: Some(IocCellMatch {
                    kind: None,
                    column: project.columns[2].id.clone(),
                    value: "right".into(),
                }),
            }]),
        },
    )
    .unwrap();

    for depth in 0..2 {
        let timestamp = project
            .columns
            .iter()
            .find(|column| column.source == "time")
            .unwrap();
        project = open_nearby_csv(
            &store,
            OpenNearbyCsvPayload {
                expected_datetime_formats: Default::default(),
                project_id: project.id,
                row_index: 0,
                column_id: timestamp.id.clone(),
                minutes: 5,
            },
            &JobContext::none(),
        )
        .unwrap()
        .meta;
        let expected_headers = if depth == 0 {
            vec!["Source row", "time", "", "column 2", "tail"]
        } else {
            vec![
                "Source row (2)",
                "Source row",
                "time",
                "",
                "column 2",
                "tail",
            ]
        };
        assert_eq!(
            project
                .columns
                .iter()
                .map(|column| column.source.as_str())
                .collect::<Vec<_>>(),
            expected_headers
        );
        assert_eq!(project.columns[2 + depth].source_position, Some(2));
        let report = project.import_report.as_ref().unwrap();
        assert_eq!(report.repaired_records, 0);
        assert_eq!(report.skipped_records, 0);
        assert_eq!(report.recover, Some(false));

        let rows = common::rows(&store, project.id);
        let old_trace = &project.columns[depth].id;
        let named = &project.columns[3 + depth].id;
        let tail = &project.columns[4 + depth].id;
        assert_eq!(
            rows.iter()
                .map(|row| common::cell_text(row, old_trace))
                .collect::<Vec<_>>(),
            [Some("2"), Some("1"), Some("3")]
        );
        assert_eq!(rows[0].cells[named].kind, "null");
        assert_eq!(common::cell_text(&rows[0], named), None);
        assert_eq!(common::cell_text(&rows[1], named), Some("right"));
        assert_eq!(rows[2].cells[named].kind, "string");
        assert_eq!(common::cell_text(&rows[2], named), Some(""));
        assert!(rows.iter().all(|row| row.cells[tail].kind == "null"));

        let mut retained = csv::ReaderBuilder::new()
            .flexible(true)
            .from_path(project.source_path.as_ref().unwrap())
            .unwrap();
        assert!(retained.headers().unwrap().iter().eq(expected_headers));
        let records = retained.records().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(
            records
                .iter()
                .map(csv::StringRecord::len)
                .collect::<Vec<_>>(),
            [2 + depth, 4 + depth, 4 + depth]
        );

        let imported = import_iocs(
            &store,
            ImportIocsPayload {
                project_id: project.id,
                expected: vec![],
                path: rules.clone(),
            },
        )
        .unwrap();
        assert_eq!(imported[0].cell.as_ref().unwrap().column, *named);
    }
}

struct Case {
    root: TempDir,
    store: ProjectsStore,
    id: Uuid,
    columns: HashMap<String, String>,
}

impl Case {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source.csv");
        let mut csv = csv::Writer::from_path(&path).unwrap();
        csv.write_record(["time", "message", "Source row", "Source row (2)", "time2"])
            .unwrap();
        for (index, time) in [
            "2026-12-03T12:00:00.123456789Z",
            "2026-12-03T11:55:00.123456789Z",
            "2026-12-03T11:55:00.123456788Z",
            "2026-12-03T13:01:00.123456789+01:00",
            "2026-12-03T12:05:00.123456789Z",
            "2026-12-03T12:05:00.123456790Z",
            "",
            "N/A",
            "2026-12-03T12:00:00.123456789Z",
            "2026-12-03T12:00:00.123456788Z",
        ]
        .into_iter()
        .enumerate()
        {
            csv.write_record([
                time,
                &format!("  row {index}, \"raw\"\r\n18446744073709551615  "),
                "source value",
                "another source value",
                "1969-12-31T23:59:59.999999999Z",
            ])
            .unwrap();
        }
        csv.flush().unwrap();
        drop(csv);
        let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
        let id = common::import(&store, &path);
        let columns = common::column_ids(&store, id);
        Self {
            root,
            store,
            id,
            columns,
        }
    }

    fn payload(&self) -> OpenNearbyCsvPayload {
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: self.id,
            row_index: 0,
            column_id: self.columns["time"].clone(),
            minutes: 5,
        }
    }

    fn assert_only_source(&self) {
        assert_eq!(
            self.store
                .try_all()
                .unwrap()
                .iter()
                .map(|m| m.id)
                .collect::<Vec<_>>(),
            [self.id]
        );
        assert_eq!(self.store.staging_root().read_dir().unwrap().count(), 0);
    }
}

#[test]
fn surround_uses_parseable_values_in_mixed_columns_and_breaks_ties_by_row() {
    let case = Case::new();
    let around = |mode, count| {
        surrounding_rows(
            &case.store,
            SurroundingRowsPayload {
                project_id: case.id,
                column: case.columns["time"].clone(),
                row_index: 0,
                mode,
                count,
            },
        )
        .unwrap()
        .rows
        .into_iter()
        .map(|row| row.row_index)
        .collect::<Vec<_>>()
    };
    assert_eq!(around(SurroundMode::Window, 300), [1, 9, 0, 8, 3, 4]);
    assert_eq!(around(SurroundMode::Window, 0), [0, 8]);
    assert_eq!(around(SurroundMode::Neighbors, 1), [9, 0, 8]);
    assert_eq!(
        around(SurroundMode::Window, u64::MAX),
        [2, 1, 9, 0, 8, 3, 4, 5]
    );
}

#[test]
fn nearby_csv_keeps_exact_time_order_source_values_annotations_and_normal_export() {
    let case = Case::new();
    let source_bytes = fs::read(case.root.path().join("source.csv")).unwrap();
    let flags = HashMap::from([
        (
            0,
            FlagEntry {
                flag: "safe".into(),
                memo: None,
                tags: vec![],
                bookmarked: false,
            },
        ),
        (
            3,
            FlagEntry {
                flag: "critical".into(),
                memo: Some("Sender: <alice@example.org>\r\n  raw note  ".into()),
                tags: vec!["review,\"exact\"".into(), " ".into()],
                bookmarked: true,
            },
        ),
        (
            9,
            FlagEntry {
                flag: "unknown-original".into(),
                memo: Some("retained".into()),
                tags: vec![],
                bookmarked: false,
            },
        ),
    ]);
    save_flags(&case.store.database_path(&case.id), &flags).unwrap();
    let result = open_nearby_csv(&case.store, case.payload(), &JobContext::none()).unwrap();
    assert_eq!(result.meta.total_records, 6);
    assert_eq!(result.meta.flagged_records, 2);
    assert!(is_temporary_project(&case.store, &result.meta.id));
    assert_eq!(list_projects(&case.store).unwrap().projects.len(), 1);
    let csv_path = result.meta.source_path.as_ref().unwrap();
    assert!(std::path::Path::new(csv_path).exists());
    let mut csv = csv::Reader::from_path(csv_path).unwrap();
    assert_eq!(
        csv.headers().unwrap().iter().collect::<Vec<_>>(),
        [
            "Source row (3)",
            "time",
            "message",
            "Source row",
            "Source row (2)",
            "time2"
        ]
    );
    let records = csv.records().map(Result::unwrap).collect::<Vec<_>>();
    assert_eq!(
        records.iter().map(|r| r[0].to_owned()).collect::<Vec<_>>(),
        ["2", "10", "1", "9", "4", "5"]
    );
    assert_eq!(&records[4][1], "2026-12-03T13:01:00.123456789+01:00");
    for (record, source_row) in records.iter().zip([1, 9, 0, 8, 3, 4]) {
        assert_eq!(
            &record[2],
            format!("  row {source_row}, \"raw\"\r\n18446744073709551615  ")
        );
        assert_eq!(&record[3], "source value");
    }
    let mapped = load_flags(&case.store.database_path(&result.meta.id)).unwrap();
    assert_eq!(
        mapped,
        HashMap::from([
            (2, flags[&0].clone()),
            (4, flags[&3].clone()),
            (1, flags[&9].clone())
        ])
    );
    assert_eq!(
        load_flags(&case.store.database_path(&case.id)).unwrap(),
        flags
    );
    assert_eq!(
        fs::read(case.root.path().join("source.csv")).unwrap(),
        source_bytes
    );

    let destination = case.root.path().join("nearby-export.csv");
    let exported = export_project(
        &case.store,
        ExportProjectPayload {
            project_id: result.meta.id,
            destination: destination.to_string_lossy().into(),
            allow_overwrite: false,
            scope: Some("all".into()),
            spec: QuerySpec::default(),
            columns: None,
            row_indices: None,
            include_annotations: Some(true),
        },
    )
    .unwrap();
    assert_eq!(exported.rows, 6);
    // Normal annotated export/restore works with the generated case too. Unknown
    // raw flags remain unflagged through the existing CSV export contract.
    let restored = create_project(
        &case.store,
        CreateProjectPayload {
            path: destination.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: Some(true),
            import_options: None,
        },
    )
    .unwrap();
    let roundtrip = load_flags(&case.store.database_path(&restored.meta.id)).unwrap();
    assert_eq!(roundtrip[&4], mapped[&4]);
    assert_eq!(roundtrip[&2], mapped[&2]);
    assert_eq!(roundtrip[&1].memo, mapped[&1].memo);
    assert!(roundtrip[&1].flag.is_empty());
    // A result is a new investigation; editing it cannot modify the source.
    save_flags(&case.store.database_path(&result.meta.id), &HashMap::new()).unwrap();
    assert_eq!(
        load_flags(&case.store.database_path(&case.id)).unwrap(),
        flags
    );
}

#[test]
fn nearby_json_keeps_original_types_missing_columns_and_collision_free_provenance() {
    let records = [
        r#"{"time":"2026-01-01T00:00:01Z","evidence":null,"Source row":{"key":"original"},"precise":9223372036854775808.00000000000001}"#,
        r#"{"time":"2026-01-01T00:00:00Z"}"#,
        r#"{"time":"2026-01-01T00:00:02Z","evidence":""}"#,
        r#"{"time":"2026-01-01T00:10:00Z","onlyOutside":"untouched","":{"Source row (2)":"inner"},"ſource row (3)":"alias"}"#,
    ];
    for extension in ["json", "jsonl"] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(format!("source.{extension}"));
        let original = if extension == "json" {
            format!("[{}]", records.join(",\n"))
        } else {
            records.join("\n")
        };
        fs::write(&path, &original).unwrap();
        let store = ProjectsStore::new(root.path().join("cases")).unwrap();
        let source = create_project(&store, common::import_payload(&path)).unwrap();
        let ids = common::column_ids(&store, source.meta.id);
        let result = open_nearby_csv(
            &store,
            OpenNearbyCsvPayload {
                expected_datetime_formats: Default::default(),
                project_id: source.meta.id,
                row_index: 0,
                column_id: ids["/time"].clone(),
                minutes: 5,
            },
            &JobContext::none(),
        )
        .unwrap();
        assert_eq!(result.meta.source_format.as_deref(), Some("jsonl"));
        assert!(result
            .meta
            .source_file_name
            .as_deref()
            .unwrap()
            .ends_with(".jsonl"));
        assert!(is_temporary_project(&store, &result.meta.id));
        assert_eq!(list_projects(&store).unwrap().projects.len(), 1);
        assert_eq!(result.meta.columns[0].source, "/Source row (4)");
        let ids = common::column_ids(&store, result.meta.id);
        let output = common::rows(&store, result.meta.id);
        assert_eq!(
            output
                .iter()
                .map(|row| common::cell_text(row, &ids["/Source row (4)"]))
                .collect::<Vec<_>>(),
            [Some("2"), Some("1"), Some("3")]
        );
        assert_eq!(
            output
                .iter()
                .map(|row| row.cells[&ids["/evidence"]].kind.as_str())
                .collect::<Vec<_>>(),
            ["missing", "null", "string"]
        );
        assert_eq!(common::cell_text(&output[2], &ids["/evidence"]), Some(""));
        assert!(output
            .iter()
            .all(|row| row.cells[&ids["/onlyOutside"]].kind == "missing"));
        assert_eq!(
            common::cell_text(&output[1], &ids["/Source row/key"]),
            Some("original")
        );
        assert_eq!(
            common::cell_text(&output[1], &ids["/precise"]),
            Some("9223372036854775808.00000000000001")
        );
        let retained = fs::read_to_string(result.meta.source_path.as_ref().unwrap()).unwrap();
        assert!(retained.contains(r#""Source row (4)":1"#));
        assert!(retained.contains(r#""evidence":null"#));
        assert_eq!(fs::read_to_string(path).unwrap(), original);
        let destination = root.path().join("nearby-export.csv");
        let exported = export_project(
            &store,
            ExportProjectPayload {
                project_id: result.meta.id,
                destination: destination.to_string_lossy().into_owned(),
                allow_overwrite: false,
                scope: Some("all".into()),
                spec: QuerySpec::default(),
                columns: None,
                row_indices: None,
                include_annotations: Some(false),
            },
        )
        .unwrap();
        assert_eq!(exported.rows, 3);
    }
}

fn write_wide_csv(path: &std::path::Path, data_columns: usize) -> (Vec<String>, Vec<String>) {
    let mut headers = [
        "trivium-safe",
        "trivium-suspicious",
        "trivium-critical",
        "trivium-memo",
        "trivium-tags-json",
        "trivium-bookmarked",
        "Timestamp",
    ]
    .map(str::to_string)
    .to_vec();
    headers.extend((1..data_columns).map(|position| format!("Column {}", position + 1)));
    let timestamp = "2015-03-22T14:33:53.237Z";
    let mut row = ["safe", "", "", "original data", "", "", timestamp]
        .map(str::to_string)
        .to_vec();
    row.resize(headers.len(), "wide value".into());
    let mut writer = csv::Writer::from_path(path).unwrap();
    writer.write_record(&headers).unwrap();
    writer.write_record(&row).unwrap();
    writer.flush().unwrap();
    drop(writer);
    (headers, row)
}

#[test]
fn nearby_preserves_source_columns_at_the_derived_limit_and_exports_reimportable_results() {
    use trivium_engine::import::csv::MAX_CSV_COLUMNS;

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let path = root.path().join("wide.csv");
    let data_columns = MAX_CSV_COLUMNS - 6 - 1;
    let (headers, row) = write_wide_csv(&path, data_columns);
    assert_eq!(headers.len(), MAX_CSV_COLUMNS - 1);
    let source = create_project(
        &store,
        CreateProjectPayload {
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: Some(false),
            import_options: None,
        },
    )
    .unwrap();
    let column_id = common::id(&common::column_ids(&store, source.meta.id), "Timestamp");
    let result = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: source.meta.id,
            row_index: 0,
            column_id,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(result.meta.columns.len(), MAX_CSV_COLUMNS);
    assert_eq!(result.meta.total_records, 1);
    let cells = common::rows(&store, result.meta.id).remove(0);
    assert_eq!(result.meta.columns[0].label, "Source row");
    assert_eq!(
        common::cell_text(&cells, &result.meta.columns[0].id),
        Some("1")
    );
    for (column, (header, value)) in result.meta.columns[1..]
        .iter()
        .zip(headers.iter().zip(&row))
    {
        assert_eq!(&column.label, header);
        assert_eq!(common::cell_text(&cells, &column.id), Some(value.as_str()));
    }

    for (include_annotations, restore_annotations) in [(false, false), (true, true)] {
        let destination = root
            .path()
            .join(format!("nearby-export-{include_annotations}.csv"));
        let exported = export_project(
            &store,
            ExportProjectPayload {
                project_id: result.meta.id,
                destination: destination.to_string_lossy().into_owned(),
                allow_overwrite: false,
                scope: Some("all".into()),
                spec: QuerySpec::default(),
                columns: None,
                row_indices: None,
                include_annotations: Some(include_annotations),
            },
        )
        .unwrap();
        assert_eq!(exported.rows, 1);
        assert_eq!(
            exported.columns.len(),
            MAX_CSV_COLUMNS + if include_annotations { 6 } else { 0 }
        );
        let imported = create_project(
            &store,
            CreateProjectPayload {
                path: destination.to_string_lossy().into(),
                description: None,
                delimiter: None,
                restore_annotations: Some(restore_annotations),
                import_options: None,
            },
        )
        .unwrap();
        assert_eq!(imported.meta.total_records, 1);
        assert_eq!(imported.meta.columns.len(), exported.columns.len());
        let imported_row = common::rows(&store, imported.meta.id).remove(0);
        let trace = imported
            .meta
            .columns
            .iter()
            .find(|column| column.label == "Source row")
            .unwrap();
        assert_eq!(common::cell_text(&imported_row, &trace.id), Some("1"));
    }

    let result_column_id = common::id(&common::column_ids(&store, result.meta.id), "Timestamp");
    let before = store.try_all().unwrap().len();
    let error = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: result.meta.id,
            row_index: 0,
            column_id: result_column_id,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("4097") && error.to_string().contains("4096"),
        "{error}"
    );
    assert_eq!(store.try_all().unwrap().len(), before);
    assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);
}

#[test]
fn nearby_rejects_a_source_at_the_import_limit_before_creating_a_result() {
    use trivium_engine::import::csv::MAX_CSV_COLUMNS;

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let path = root.path().join("wide.csv");
    let (headers, _) = write_wide_csv(&path, MAX_CSV_COLUMNS);
    assert_eq!(headers.len(), MAX_CSV_COLUMNS + 6);
    let source = create_project(
        &store,
        CreateProjectPayload {
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: Some(false),
            import_options: None,
        },
    )
    .unwrap();
    let column_id = common::id(&common::column_ids(&store, source.meta.id), "Timestamp");
    let error = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: source.meta.id,
            row_index: 0,
            column_id,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("4103") && error.to_string().contains("4096"),
        "{error}"
    );
    assert_eq!(store.try_all().unwrap().len(), 1);
    assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);
}

#[test]
fn nearby_json_keeps_results_exportable_at_the_derived_column_limit() {
    use trivium_engine::import::jsonl::MAX_JSON_COLUMNS;

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let write_source = |path: &std::path::Path, columns: usize| {
        let mut record = serde_json::Map::new();
        record.insert("time".into(), serde_json::json!("2026-01-01T00:00:00Z"));
        for index in 1..columns {
            record.insert(format!("k{index}"), serde_json::json!(index));
        }
        fs::write(path, format!("{}\n", serde_json::Value::Object(record))).unwrap();
    };
    let path = root.path().join("wide.jsonl");
    write_source(&path, MAX_JSON_COLUMNS - 1);
    let source = create_project(&store, common::import_payload(&path)).unwrap();
    assert_eq!(source.meta.columns.len(), MAX_JSON_COLUMNS - 1);
    let column_id = common::id(&common::column_ids(&store, source.meta.id), "/time");
    let result = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: source.meta.id,
            row_index: 0,
            column_id,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(result.meta.columns.len(), MAX_JSON_COLUMNS);
    let destination = root.path().join("nearby-export.csv");
    let exported = export_project(
        &store,
        ExportProjectPayload {
            project_id: result.meta.id,
            destination: destination.to_string_lossy().into_owned(),
            allow_overwrite: false,
            scope: Some("all".into()),
            spec: QuerySpec::default(),
            columns: None,
            row_indices: None,
            include_annotations: Some(false),
        },
    )
    .unwrap();
    assert_eq!(exported.rows, 1);
    assert_eq!(exported.columns.len(), MAX_JSON_COLUMNS);
    let imported = create_project(
        &store,
        CreateProjectPayload {
            path: destination.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: Some(false),
            import_options: None,
        },
    )
    .unwrap();
    assert_eq!(imported.meta.total_records, 1);
    assert_eq!(imported.meta.columns.len(), MAX_JSON_COLUMNS);

    let overflow_path = root.path().join("overflow.jsonl");
    write_source(&overflow_path, MAX_JSON_COLUMNS);
    let overflow = create_project(&store, common::import_payload(&overflow_path)).unwrap();
    assert_eq!(overflow.meta.columns.len(), MAX_JSON_COLUMNS);
    let column_id = common::id(&common::column_ids(&store, overflow.meta.id), "/time");
    let before = store.try_all().unwrap().len();
    let error = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: overflow.meta.id,
            row_index: 0,
            column_id,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("4097") && error.to_string().contains("4096"),
        "{error}"
    );
    assert_eq!(store.try_all().unwrap().len(), before);
    assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);
}

#[test]
fn chosen_timestamp_column_controls_the_entire_source_and_pre_epoch_values() {
    let case = Case::new();
    let mut payload = case.payload();
    payload.column_id = case.columns["time2"].clone();
    let result = open_nearby_csv(&case.store, payload, &JobContext::none()).unwrap();
    let mut csv = csv::Reader::from_path(result.meta.source_path.unwrap()).unwrap();
    assert_eq!(
        csv.records()
            .map(|r| r.unwrap()[0].to_owned())
            .collect::<Vec<_>>(),
        (1..=10).map(|i| i.to_string()).collect::<Vec<_>>()
    );
}

#[test]
fn nearby_json_preserves_nested_fields_large_numbers_and_source_text() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
    let path = root.path().join("source.jsonl");
    let original = concat!(
        "{\"time\":\"2026-12-03T12:00:00.000000002Z\",\"payload\":{\"id\":18446744073709551615,\"text\":\"  <raw>\\r\\nexact  \"},\"decimal\":1.2300}\n",
        "{\"time\":\"2026-12-03T12:00:00.000000001Z\",\"payload\":{\"id\":9007199254740993,\"text\":\"second\"},\"decimal\":1.2300000000000000001}\n",
    );
    fs::write(&path, original).unwrap();
    let source = create_project(&store, common::import_payload(&path)).unwrap();
    let column = source
        .meta
        .columns
        .iter()
        .find(|column| column.source == "/time")
        .unwrap();
    let result = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            expected_datetime_formats: Default::default(),
            project_id: source.meta.id,
            row_index: 0,
            column_id: column.id.clone(),
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap();
    let before = common::rows(&store, source.meta.id);
    let after = common::rows(&store, result.meta.id);
    assert_eq!(after.len(), 2);
    for (row, original_row) in after.iter().zip([1, 0]) {
        for column in &source.meta.columns {
            let copied = result
                .meta
                .columns
                .iter()
                .find(|copied| copied.label == column.label)
                .unwrap();
            assert_eq!(
                row.cells[&copied.id].text, before[original_row].cells[&column.id].text,
                "{}",
                column.source
            );
        }
    }
    assert_eq!(fs::read_to_string(path).unwrap(), original);
}

#[test]
fn invalid_nearby_inputs_do_not_create_cases_or_staging_files() {
    let case = Case::new();
    for outcome in ["minutes", "column", "row", "missing", "invalid"] {
        let mut payload = case.payload();
        match outcome {
            "minutes" => payload.minutes = 0,
            "column" => payload.column_id = "not-a-column".into(),
            "row" => payload.row_index = 10,
            "missing" => payload.row_index = 6,
            "invalid" => payload.row_index = 7,
            _ => unreachable!(),
        }
        assert!(
            open_nearby_csv(&case.store, payload, &JobContext::none()).is_err(),
            "{outcome}"
        );
        // Early failures may not need to create the staging root at all.
        assert_eq!(case.store.try_all().unwrap().len(), 1);
        if case.store.staging_root().exists() {
            assert_eq!(case.store.staging_root().read_dir().unwrap().count(), 0);
        }
    }
}

#[test]
fn cancellation_and_annotation_failure_remove_an_imported_nearby_case() {
    let case = Case::new();
    for fail_save in [false, true] {
        let guard = jobs::queue_job(JobKind::Analysis, Some(case.id)).unwrap();
        let id = guard.id();
        let store = case.store.clone();
        let source = case.id;
        save_flags(
            &store.database_path(&source),
            &HashMap::from([(
                0,
                FlagEntry {
                    flag: "critical".into(),
                    memo: None,
                    tags: vec![],
                    bookmarked: false,
                },
            )]),
        )
        .unwrap();
        let progress = Arc::new(move |event: jobs::JobProgress| {
            if event.message.as_deref() != Some("Copying annotations") {
                return;
            }
            if fail_save {
                let result = store
                    .try_all()
                    .unwrap()
                    .into_iter()
                    .find(|m| m.id != source)
                    .unwrap();
                fs::remove_file(store.database_path(&result.id)).unwrap();
            } else {
                jobs::request_cancel(id);
            }
        });
        let error = open_nearby_csv(
            &case.store,
            case.payload(),
            &JobContext::with_job(guard, Some(progress)),
        )
        .unwrap_err();
        if !fail_save {
            assert_eq!(error.to_string(), "Cancelled.");
        }
        case.assert_only_source();
    }
}

#[test]
fn nearby_only_decodes_annotations_in_the_selected_time_window() {
    let case = Case::new();
    let path = case.store.database_path(&case.id);
    let mut flags = HashMap::new();
    for row in [0, 2] {
        flags.insert(
            row,
            FlagEntry {
                flag: "critical".into(),
                memo: None,
                tags: vec![],
                bookmarked: false,
            },
        );
    }
    save_flags(&path, &flags).unwrap();
    rusqlite::Connection::open(path)
        .unwrap()
        .execute("UPDATE annotations SET entry='invalid' WHERE row_id=2", [])
        .unwrap();
    let mut payload = case.payload();
    payload.column_id.make_ascii_uppercase();
    let result = open_nearby_csv(&case.store, payload, &JobContext::none()).unwrap();
    assert_eq!(
        load_flags(&case.store.database_path(&result.meta.id))
            .unwrap()
            .len(),
        1
    );
}
