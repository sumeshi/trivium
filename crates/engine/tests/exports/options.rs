//! F27 export options: filtered scope, visible columns, and sort reflection.

use trivium_engine::annotation::AnnotationPatch;
use std::path::{Path, PathBuf};
use std::{fs, io::Write};
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::import::csv::MAX_CSV_COLUMNS;
use trivium_engine::ops::export::{export_project, ExportProjectPayload};
use trivium_engine::ops::flags::{update_annotation, UpdateAnnotationPayload};
use trivium_engine::ops::projects::CreateProjectPayload;
use trivium_engine::ops::rows::{QueryRowsPayload, QuerySpec};
use trivium_engine::ops::{projects, rows};
use trivium_engine::store::ProjectsStore;

use crate::common;

fn temp_root() -> PathBuf {
    let root = std::env::temp_dir().join(format!("trivium-export-{}", Uuid::new_v4()));
    fs::create_dir_all(&root).expect("failed to create temp dir");
    root
}

fn write_fixture(root: &Path) -> PathBuf {
    let path = root.join("events.csv");
    let text = "ts,eventid,msg\n\
                2024-01-01T00:00:01,9223372036854775807,max row\n\
                2024-01-01T00:00:02,9223372036854775806,neighbor row\n\
                2024-01-01T00:00:03,5,small row\n";
    fs::write(&path, text).expect("failed to write fixture");
    path
}

fn create(store: &ProjectsStore, root: &Path) -> uuid::Uuid {
    let path = write_fixture(root);
    let summary = projects::create_project(
        store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().to_string(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .expect("failed to create project");
    summary.meta.id
}

fn run_export(store: &ProjectsStore, root: &Path, payload: ExportProjectPayload) -> String {
    let destination = root.join("export.csv");
    export_project(
        store,
        ExportProjectPayload {
            allow_overwrite: true,
            destination: destination.to_string_lossy().to_string(),
            ..payload
        },
    )
    .expect("export failed");
    fs::read_to_string(&destination).expect("failed to read export")
}

#[test]
fn export_applies_the_import_width_to_the_final_annotation_prefix() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("wide.csv");
    let destination = root.path().join("export.csv");
    let annotations = [
        "trivium-safe",
        "trivium-suspicious",
        "trivium-critical",
        "trivium-memo",
        "trivium-tags-json",
        "trivium-bookmarked",
    ];
    let mut csv = csv::Writer::from_path(&source).unwrap();
    csv.write_record(
        annotations
            .map(str::to_owned)
            .into_iter()
            .chain((0..MAX_CSV_COLUMNS).map(|index| format!("field {index}"))),
    )
    .unwrap();
    csv.write_record(
        ["0", "0", "0", "", "[]", "0"]
            .into_iter()
            .chain(std::iter::repeat_n("evidence", MAX_CSV_COLUMNS)),
    )
    .unwrap();
    csv.flush().unwrap();
    drop(csv);

    let import = |path: &Path| {
        projects::create_project(
            &store,
            CreateProjectPayload {
                path: path.to_string_lossy().into(),
                description: None,
                delimiter: None,
                restore_annotations: Some(true),
                import_options: None,
            },
        )
        .unwrap()
        .meta
    };
    let project = import(&source);
    assert_eq!(project.columns.len(), MAX_CSV_COLUMNS + annotations.len());
    let export = |columns, include_annotations| {
        export_project(
            &store,
            ExportProjectPayload {
                project_id: project.id,
                destination: destination.to_string_lossy().into(),
                allow_overwrite: true,
                scope: Some("all".into()),
                spec: QuerySpec::default(),
                columns,
                row_indices: None,
                include_annotations: Some(include_annotations),
            },
        )
    };
    for include_annotations in [false, true] {
        export(None, include_annotations).unwrap();
        let roundtrip_source = root
            .path()
            .join(format!("roundtrip-{include_annotations}.csv"));
        fs::copy(&destination, &roundtrip_source).unwrap();
        let roundtrip = import(&roundtrip_source);
        assert_eq!(roundtrip.total_records, 1);
        assert_eq!(
            roundtrip.columns.len(),
            MAX_CSV_COLUMNS + annotations.len() * (1 + usize::from(include_annotations))
        );
        let published = fs::read(&destination).unwrap();

        let columns = project.columns[1..]
            .iter()
            .map(|column| column.id.clone())
            .collect();
        let error = export(Some(columns), include_annotations)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!(
                "Exported CSV header has {} data columns; the limit is {MAX_CSV_COLUMNS}",
                MAX_CSV_COLUMNS + annotations.len() - 1
            )),
            "{error}"
        );
        assert!(error.contains("Select fewer columns"), "{error}");
        assert_eq!(fs::read(&destination).unwrap(), published);
    }
}

#[test]
fn default_scope_exports_every_row() {
    let root = temp_root();
    let store = ProjectsStore::new(root.clone()).expect("failed to create store");
    let id = create(&store, &root);

    let exported = run_export(
        &store,
        &root,
        ExportProjectPayload {
            allow_overwrite: false,
            project_id: id,
            destination: String::new(),
            scope: None,
            spec: QuerySpec {
                filters: QueryFilters::default(),
                sort_key: None,
                sort_direction: None,
            },
            columns: None,
            row_indices: None,
            include_annotations: None,
        },
    );
    let lines: Vec<&str> = exported.lines().collect();
    assert_eq!(lines.len(), 4, "header plus every data row");
    assert!(lines[0].starts_with("trivium-safe,"));

    let _ = fs::remove_dir_all(root);
}

#[test]
fn filtered_scope_row_count_matches_query_total() {
    let root = temp_root();
    let store = ProjectsStore::new(root.clone()).expect("failed to create store");
    let id = create(&store, &root);

    let query = rows::query_project_rows(
        &store,
        QueryRowsPayload {
            project_id: id,
            spec: QuerySpec {
                filters: QueryFilters {
                    search: Some("max row".to_string()),
                    ..Default::default()
                },
                sort_key: None,
                sort_direction: None,
            },
            offset: None,
            limit: None,
        },
    )
    .expect("query failed");

    let exported = run_export(
        &store,
        &root,
        ExportProjectPayload {
            allow_overwrite: false,
            project_id: id,
            destination: String::new(),
            scope: Some("filtered".to_string()),
            spec: QuerySpec {
                filters: QueryFilters {
                    search: Some("max row".to_string()),
                    ..Default::default()
                },
                sort_key: None,
                sort_direction: None,
            },
            columns: None,
            row_indices: None,
            include_annotations: None,
        },
    );
    let lines: Vec<&str> = exported.lines().collect();
    assert_eq!(
        lines.len() - 1,
        query.total_filtered_rows,
        "filtered export row count must equal total_filtered_rows"
    );
    assert!(
        exported.contains("max row") && !exported.contains("neighbor row"),
        "only the matching row must be exported"
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn columns_option_limits_output_columns() {
    let root = temp_root();
    let store = ProjectsStore::new(root.clone()).expect("failed to create store");
    let id = create(&store, &root);
    let ids = common::column_ids(&store, id);
    let msg_id = common::id(&ids, "msg");

    let exported = run_export(
        &store,
        &root,
        ExportProjectPayload {
            allow_overwrite: false,
            project_id: id,
            destination: String::new(),
            scope: None,
            spec: QuerySpec {
                filters: QueryFilters::default(),
                sort_key: None,
                sort_direction: None,
            },
            columns: Some(vec![msg_id]),
            row_indices: None,
            include_annotations: None,
        },
    );
    let header = exported.lines().next().expect("export must have a header");
    assert_eq!(
        header.split(',').collect::<Vec<_>>(),
        vec![
            "trivium-safe",
            "trivium-suspicious",
            "trivium-critical",
            "trivium-memo",
            "trivium-tags-json",
            "trivium-bookmarked",
            "msg"
        ],
        "only the requested column plus derived trivium columns must remain"
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn input_flag_and_memo_columns_survive_export_with_annotations() {
    let root = temp_root();
    let store = ProjectsStore::new(root.clone()).expect("failed to create store");
    let path = root.join("annotated.csv");
    let text = "flag,memo,msg\n\
                safe,original memo one,first message\n\
                review,original memo two,second message\n\
                hold,original memo three,third message\n";
    fs::write(&path, text).expect("failed to write fixture");

    let summary = projects::create_project(
        &store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().to_string(),
            description: None,
            delimiter: None,
            restore_annotations: None,
        },
    )
    .expect("failed to create project");
    let id = summary.meta.id;

    update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index: 0,
            patch: AnnotationPatch {
                flag: Some("safe".to_string()),
                memo: Some(Some("investigated".to_string())),
                tags: Some(vec!["alpha".to_string()]),
                ..Default::default()
            },
        },
    )
    .expect("failed to annotate row");

    let exported = run_export(
        &store,
        &root,
        ExportProjectPayload {
            allow_overwrite: false,
            project_id: id,
            destination: String::new(),
            scope: None,
            spec: QuerySpec {
                filters: QueryFilters::default(),
                sort_key: None,
                sort_direction: None,
            },
            columns: None,
            row_indices: None,
            include_annotations: None,
        },
    );
    let mut csv = csv::Reader::from_reader(exported.as_bytes());
    let headers = csv.headers().expect("export headers").clone();
    let records = csv
        .records()
        .collect::<Result<Vec<_>, _>>()
        .expect("export records");
    assert_eq!(
        headers.iter().collect::<Vec<_>>(),
        vec![
            "trivium-safe",
            "trivium-suspicious",
            "trivium-critical",
            "trivium-memo",
            "trivium-tags-json",
            "trivium-bookmarked",
            "flag",
            "memo",
            "msg"
        ],
        "input flag/memo columns must coexist with the trivium annotation columns"
    );

    let first: Vec<&str> = records[0].iter().collect();
    assert_eq!(
        first,
        vec![
            "1",
            "0",
            "0",
            "investigated",
            r#"["alpha"]"#,
            "0",
            "safe",
            "original memo one",
            "first message"
        ],
        "user tags are a separate column and must not be copied into the memo"
    );

    let second: Vec<&str> = records[1].iter().collect();
    assert_eq!(second[6], "review", "unannotated input flag must be kept");
    assert_eq!(
        second[7], "original memo two",
        "unannotated input memo must be kept"
    );
    assert_eq!(second[8], "second message");

    let third: Vec<&str> = records[2].iter().collect();
    assert_eq!(third[6], "hold");
    assert_eq!(third[7], "original memo three");
    assert_eq!(third[8], "third message");

    let _ = fs::remove_dir_all(root);
}

#[test]
fn sort_options_reflect_exported_row_order() {
    let root = temp_root();
    let store = ProjectsStore::new(root.clone()).expect("failed to create store");
    let id = create(&store, &root);
    let ids = common::column_ids(&store, id);
    let event_id = common::id(&ids, "eventid");

    let build_payload = |direction: &str| ExportProjectPayload {
        allow_overwrite: false,
        project_id: id,
        destination: String::new(),
        scope: None,
        spec: QuerySpec {
            filters: QueryFilters::default(),
            sort_key: Some(event_id.clone()),
            sort_direction: Some(direction.to_string()),
        },
        columns: None,
        row_indices: None,
        include_annotations: None,
    };

    let asc = run_export(&store, &root, build_payload("asc"));
    let asc_lines: Vec<&str> = asc.lines().collect();
    assert!(
        asc_lines[1].contains("small row"),
        "ascending export must start with the smallest eventid"
    );

    let desc = run_export(&store, &root, build_payload("desc"));
    let desc_lines: Vec<&str> = desc.lines().collect();
    assert!(
        desc_lines[1].contains("max row"),
        "descending export must start with i64::MAX"
    );

    let _ = fs::remove_dir_all(root);
}

#[test]
fn unknown_output_columns_never_silently_drop_requested_data_or_replace_a_destination() {
    let root = temp_root();
    let store = ProjectsStore::new(root.clone()).unwrap();
    let id = create(&store, &root);
    let ids = common::column_ids(&store, id);
    let valid = common::id(&ids, "msg");
    let existing = root.join("existing.csv");
    fs::write(&existing, b"keep existing output").unwrap();
    let fresh = root.join("not-created").join("new.csv");
    for columns in [
        vec!["unknown-column".to_string()],
        vec![valid.clone(), "unknown-column".to_string()],
    ] {
        for include_annotations in [true, false] {
            for destination in [&existing, &fresh] {
                let error = export_project(
                    &store,
                    ExportProjectPayload {
                        project_id: id,
                        destination: destination.to_string_lossy().into(),
                        allow_overwrite: true,
                        scope: Some("all".into()),
                        spec: QuerySpec::default(),
                        columns: Some(columns.clone()),
                        row_indices: None,
                        include_annotations: Some(include_annotations),
                    },
                )
                .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains("Unknown export column 'unknown-column'"),
                    "{error}"
                );
                assert_eq!(fs::read(&existing).unwrap(), b"keep existing output");
                assert!(
                    !fresh.parent().unwrap().exists(),
                    "reject before creating output directories"
                );
                assert!(fs::read_dir(&root).unwrap().all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".trivium-export-")));
            }
        }
    }
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn export_with_annotations_rejects_a_record_too_large_to_reimport() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("large.csv");
    let mut file = fs::File::create(&source).unwrap();
    file.write_all(b"id,event\na,").unwrap();
    let block = vec![b'x'; 1024 * 1024];
    for _ in 0..62 {
        file.write_all(&block).unwrap();
    }
    file.write_all(b"\nz,small\n").unwrap();
    drop(file);
    let project = projects::create_project(
        &store,
        CreateProjectPayload {
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: None,
        },
    )
    .unwrap()
    .meta;
    update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: project.id,
            row_index: 0,
            patch: AnnotationPatch {
                memo: Some(Some("x".repeat(3 * 1024 * 1024))),
                ..Default::default()
            },
        },
    )
    .unwrap();

    let destination = root.path().join("existing.csv");
    let existing = b"keep existing output";
    fs::write(&destination, existing).unwrap();
    let sorted = QuerySpec {
        sort_key: Some(project.columns[0].id.clone()),
        sort_direction: Some("desc".into()),
        ..Default::default()
    };
    for spec in [QuerySpec::default(), sorted] {
        let error = export_project(
            &store,
            ExportProjectPayload {
                project_id: project.id,
                destination: destination.to_string_lossy().into_owned(),
                allow_overwrite: true,
                scope: Some("all".into()),
                spec,
                columns: None,
                row_indices: None,
                include_annotations: None,
            },
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("67108864-byte import limit"),
            "{error}"
        );
        assert_eq!(fs::read(&destination).unwrap(), existing);
        assert!(fs::read_dir(root.path()).unwrap().all(|entry| !entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".trivium-export-")));
    }
}
