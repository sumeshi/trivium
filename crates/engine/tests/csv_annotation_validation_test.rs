//! Restored annotation booleans must never guess an investigation result.
use std::{fs, path::Path};

use trivium_engine::{
    annotation::AnnotationPatch,
    import::{
        csv::{BatchLimits, CsvImporter, DEFAULT_BATCH_ROWS},
        options::{ImportIssueAction, ImportOptions},
    },
    jobs::JobContext,
    ops::{
        export::{export_project, ExportProjectPayload},
        flags::{update_annotation, UpdateAnnotationPayload},
        import_preview::{preview_import, PreviewImportPayload},
        projects::{create_project, load_project, CreateProjectPayload, ProjectRequest},
    },
    store::ProjectsStore,
};

const HEADERS: [&str; 5] = [
    "value",
    "trivium-safe",
    "trivium-suspicious",
    "trivium-critical",
    "trivium-bookmarked",
];

fn payload(path: &Path, restore: bool) -> CreateProjectPayload {
    CreateProjectPayload {
        import_options: None,
        path: path.to_string_lossy().into(),
        description: None,
        delimiter: None,
        restore_annotations: Some(restore),
    }
}

fn preview_payload(request: &CreateProjectPayload) -> PreviewImportPayload {
    PreviewImportPayload {
        path: request.path.clone(),
        restore_annotations: request.restore_annotations,
        delimiter: request.delimiter.clone(),
        import_options: request.import_options.clone(),
    }
}

fn write_csv(path: &Path, rows: &[[&str; 5]]) {
    let mut writer = csv::Writer::from_path(path).unwrap();
    writer.write_record(HEADERS).unwrap();
    for row in rows {
        writer.write_record(row).unwrap();
    }
    writer.flush().unwrap();
}

fn assert_no_case(store: &ProjectsStore) {
    assert!(store.try_all().unwrap().is_empty());
    assert_eq!(fs::read_dir(store.staging_root()).unwrap().count(), 0);
}

#[test]
fn restoring_without_recognized_columns_warns_without_inventing_row_issues() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("typo.csv");
    fs::write(&path, "name,trivium-critical \nAlice,1\n").unwrap();
    let request = payload(&path, true);
    let preview = preview_import(preview_payload(&request)).unwrap();
    let project = create_project(&store, request).unwrap();
    let report = project.meta.import_report.unwrap();
    assert_eq!(preview.warnings, report.warnings);
    assert!(report.warnings[0].contains("No Trivium annotation columns"));
    assert_eq!(report.issue_count, 0);
    assert_eq!(report.repaired_records, 0);
    assert_eq!(report.skipped_records, 0);
    assert_eq!(report.imported_records, 1);
    let ordinary = create_project(&store, payload(&path, false)).unwrap();
    assert!(ordinary.meta.import_report.unwrap().warnings.is_empty());
}

#[test]
fn partial_restoration_names_suffixed_columns_kept_as_data_in_preview_and_import() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("partial.csv");
    fs::write(
        &path,
        concat!(
            "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo_2,trivium-tags-json,event\n",
            "0,0,1,real memo,[],click\n"
        ),
    )
    .unwrap();
    for recover in [false, true] {
        let mut request = payload(&path, true);
        request.import_options = Some(ImportOptions {
            recover,
            ..Default::default()
        });
        let preview = preview_import(preview_payload(&request)).unwrap();
        let project = create_project(&store, request).unwrap();
        let report = project.meta.import_report.unwrap();
        assert_eq!(preview.warnings, report.warnings);
        assert_eq!(report.warnings.len(), 1);
        assert!(report.warnings[0].contains("trivium-memo_2"));
        assert_eq!(report.issue_count, 0);
        let rows = common::rows(&store, project.meta.id);
        assert_eq!(rows[0].flag, "critical");
        assert_eq!(rows[0].memo, None);
        assert_eq!(common::cell_text(&rows[0], "c000004"), Some("real memo"));
    }
    let ordinary = create_project(&store, payload(&path, false)).unwrap();
    assert!(ordinary.meta.import_report.unwrap().warnings.is_empty());

    fs::write(
        &path,
        "event,trivium-memo_2,trivium-bookmarked_3,trivium-safe_02,trivium-memo_2\nclick,real memo,1,1,old memo\n",
    )
    .unwrap();
    let project = create_project(&store, payload(&path, true)).unwrap();
    let warnings = project.meta.import_report.unwrap().warnings;
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0].matches("trivium-memo_2").count(), 1);
    assert!(warnings[0].contains("trivium-bookmarked_3"));
    assert!(!warnings[0].contains("trivium-safe_02"));
}

#[test]
fn data_only_export_warns_about_original_notes_and_can_omit_them_by_source_id() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("notes.csv");
    fs::write(&path, concat!(
        "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo_2,trivium-tags-json,trivium-bookmarked,name,trivium-memo\n",
        "0,0,0,old note,[],0,Alice,source data\n"
    )).unwrap();
    let project = create_project(&store, payload(&path, true)).unwrap();
    assert!(project.meta.import_report.unwrap().warnings.is_empty());
    let project_id = project.meta.id;
    update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id,
            row_index: 0,
            patch: AnnotationPatch {
                memo: Some(None),
                ..Default::default()
            },
        },
    )
    .unwrap();
    assert_eq!(common::rows(&store, project_id)[0].memo, None);
    let loaded = load_project(&store, ProjectRequest { project_id }).unwrap();
    assert_eq!(loaded.annotation_source_columns, loaded.columns[..6]);
    assert_eq!(loaded.possible_annotation_columns, loaded.columns[7..]);
    let export = |path: &Path, columns| {
        export_project(
            &store,
            ExportProjectPayload {
                project_id,
                destination: path.to_string_lossy().into_owned(),
                allow_overwrite: false,
                scope: None,
                spec: Default::default(),
                columns,
                row_indices: None,
                include_annotations: Some(false),
            },
        )
        .unwrap()
    };
    let full = root.path().join("full.csv");
    assert!(export(&full, None).warnings[0].contains("Original Trivium annotation columns"));
    assert!(fs::read_to_string(full).unwrap().contains("old note"));
    let partial = root.path().join("partial.csv");
    let mut columns = loaded.columns.clone();
    columns.remove(5); // Omit only the bookmark column.
    export(&partial, Some(columns));
    for recover in [false, true] {
        let mut request = payload(&partial, true);
        request.import_options = Some(ImportOptions {
            recover,
            ..Default::default()
        });
        let preview = preview_import(preview_payload(&request));
        let imported = create_project(&store, request);
        for error in [preview.unwrap_err(), imported.unwrap_err()] {
            let message = error.to_string();
            assert!(
                message.contains("multiple possible") && message.contains("trivium-memo"),
                "{message}"
            );
        }
    }
    let ordinary = create_project(&store, payload(&partial, false)).unwrap();
    let rows = common::rows(&store, ordinary.meta.id);
    assert_eq!(rows[0].memo, None);
    assert_eq!(common::cell_text(&rows[0], "c000004"), Some("old note"));
    assert_eq!(common::cell_text(&rows[0], "c000007"), Some("source data"));
    let filtered = root.path().join("filtered.csv");
    assert!(
        export(&filtered, Some(loaded.columns[6..].to_vec())).warnings[0]
            .contains("may contain older Trivium annotations")
    );
    let output = fs::read_to_string(filtered).unwrap();
    assert!(output.contains("Alice,source data"));
    assert!(!output.contains("old note"));
}

#[test]
fn boolean_spellings_restore_consistently_without_altering_source_cells() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("booleans.csv");
    let rows = [
        ["safe", "1", "false", "0", "true"],
        ["suspicious", " FALSE ", "TrUe", "", "0"],
        ["critical", "0", "0", " true ", " FALSE "],
        ["unflagged", "", " 0 ", "false", "1"],
        ["unflagged", "false", "FALSE", " 0 ", " 0 "],
        ["unflagged", "", "", "", ""],
    ];
    write_csv(&path, &rows);
    let bytes = fs::read(&path).unwrap();
    let project = create_project(&store, payload(&path, true)).unwrap();
    assert_eq!(project.meta.flagged_records, 3);
    let loaded = load_project(
        &store,
        ProjectRequest {
            project_id: project.meta.id,
        },
    )
    .unwrap();

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    assert_eq!(loaded.annotation_source_columns, loaded.columns[1..]);
    assert_eq!(loaded_rows.len(), rows.len());
    for (index, ((row, expected), bookmark)) in loaded_rows
        .iter()
        .zip(rows.iter())
        .zip([true, false, false, true, false, false])
        .enumerate()
    {
        assert_eq!(row.row_index, index);
        assert_eq!(row.flag, if index < 3 { expected[0] } else { "" });
        assert_eq!(row.bookmarked, bookmark);
        for (column, value) in loaded.columns_meta.iter().zip(expected) {
            assert_eq!(row.cells[&column.id].text.as_deref(), Some(*value));
        }
    }
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn partial_annotation_headers_must_identify_one_source_column_when_restore_is_enabled() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("duplicate.csv");
    fs::write(&path, "id,trivium-critical,trivium-critical\na,0,1\n").unwrap();
    for recover in [false, true] {
        let mut request = payload(&path, true);
        request.import_options = Some(trivium_engine::import::options::ImportOptions {
            recover,
            ..Default::default()
        });
        let error = create_project(&store, request).unwrap_err().to_string();
        assert!(
            error.contains("trivium-critical") && error.contains("columns 2 and 3"),
            "{error}"
        );
        assert_no_case(&store);
    }
    let id = create_project(&store, payload(&path, false))
        .unwrap()
        .meta
        .id;
    let loaded = load_project(&store, ProjectRequest { project_id: id }).unwrap();
    let rows = common::rows(&store, id);
    assert!(rows[0].flag.is_empty());
    for (column, expected) in loaded.columns_meta.iter().zip(["a", "0", "1"]) {
        assert_eq!(common::cell_text(&rows[0], &column.id), Some(expected));
    }

    fs::write(&path, "id,trivium-critical,trivium-critical_2\na,1,0\n").unwrap();
    let error = create_project(&store, payload(&path, true))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("multiple possible") && error.contains("trivium-critical"),
        "{error}"
    );

    // Unrelated names are ordinary data, even with partial annotation headers.
    fs::write(
        &path,
        "id,trivium-critical,trivium-critical_02,trivium-safe_2\na,1,0,1\n",
    )
    .unwrap();
    let legacy = create_project(&store, payload(&path, true)).unwrap();
    assert_eq!(common::rows(&store, legacy.meta.id)[0].flag, "critical");

    // A complete leading export block can identify the real flag even when
    // two ordinary data columns both have its canonical name.
    fs::write(&path, concat!(
        "trivium-safe,trivium-suspicious,trivium-critical_2,trivium-memo,trivium-tags-json,trivium-bookmarked,trivium-critical,trivium-critical\n",
        "0,0,1,recovered,[],0,0,0\n",
    )).unwrap();
    let restored = create_project(&store, payload(&path, true)).unwrap();
    let rows = common::rows(&store, restored.meta.id);
    assert_eq!(rows[0].flag, "critical");
    assert_eq!(rows[0].memo.as_deref(), Some("recovered"));

    fs::write(
        &path,
        concat!(
            "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,trivium-critical\n",
            "0,0,0,original,[],0,1\n",
        ),
    )
    .unwrap();
    let error = create_project(&store, payload(&path, true))
        .unwrap_err()
        .to_string();
    assert!(error.contains("columns 3 and 7"), "{error}");
}

#[test]
fn unknown_annotation_booleans_fail_atomically_but_ordinary_import_keeps_raw_data() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("invalid.csv");
    for column in 1..HEADERS.len() {
        for value in ["banana", "-1", "2", "0.0", "null"] {
            let store =
                ProjectsStore::new(root.path().join(format!("case-{column}-{value}"))).unwrap();
            let mut invalid = ["invalid", "0", "0", "0", "0"];
            invalid[column] = value;
            write_csv(&path, &[["valid", "0", "0", "0", "0"], invalid]);
            let bytes = fs::read(&path).unwrap();
            let error = create_project(&store, payload(&path, true))
                .unwrap_err()
                .to_string();
            assert!(error.contains("CSV record 2 (line 3)"), "{error}");
            assert!(
                error.contains(HEADERS[column]) && error.contains(value),
                "{error}"
            );
            assert!(error.contains(&format!("column {}", column + 1)), "{error}");
            assert_no_case(&store);
            let project = create_project(&store, payload(&path, false)).unwrap();
            assert_eq!(project.meta.flagged_records, 0);
            let loaded = load_project(
                &store,
                ProjectRequest {
                    project_id: project.meta.id,
                },
            )
            .unwrap();

            let loaded_rows = common::rows(&store, loaded.project.meta.id);
            let row = &loaded_rows[1];
            assert_eq!(row.flag, "");
            assert!(!row.bookmarked);
            assert_eq!(
                row.cells[&loaded.columns_meta[column].id].text.as_deref(),
                Some(value)
            );
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }
}

#[test]
fn contradictory_flags_are_rejected_instead_of_picking_a_precedence() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("conflicting.csv");
    for enabled in [[1, 2], [1, 3], [2, 3]] {
        let mut invalid = ["invalid", "0", "0", "0", "0"];
        invalid[enabled[0]] = "1";
        invalid[enabled[1]] = "TRUE";
        write_csv(&path, &[["valid", "0", "0", "0", "0"], invalid]);
        let bytes = fs::read(&path).unwrap();
        let error = create_project(&store, payload(&path, true))
            .unwrap_err()
            .to_string();
        assert!(error.contains("CSV record 2 (line 3)"), "{error}");
        assert!(error.contains("Conflicting flag annotations"), "{error}");
        assert!(
            error.contains(HEADERS[enabled[0]]) && error.contains(HEADERS[enabled[1]]),
            "{error}"
        );
        assert!(
            error.contains("\"1\"") && error.contains("\"TRUE\""),
            "{error}"
        );
        assert_no_case(&store);
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn invalid_annotations_after_a_written_batch_leave_no_partial_case() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("late-error.csv");
    let mut writer = csv::Writer::from_path(&path).unwrap();
    writer.write_record(HEADERS).unwrap();
    for _ in 0..DEFAULT_BATCH_ROWS {
        writer.write_record(["valid", "0", "0", "0", "0"]).unwrap();
    }
    writer
        .write_record(["invalid", "not-a-boolean", "0", "0", "0"])
        .unwrap();
    writer.flush().unwrap();
    drop(writer);
    let bytes = fs::read(&path).unwrap();
    let error = create_project(&store, payload(&path, true))
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!(
            "CSV record {} (line {})",
            DEFAULT_BATCH_ROWS + 1,
            DEFAULT_BATCH_ROWS + 2
        )),
        "{error}"
    );
    assert_no_case(&store);
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn recovery_keeps_a_missing_tags_field_as_null_and_rejects_invalid_present_tags() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("short-tags.csv");
    fs::write(
        &path,
        b"id,trivium-critical,trivium-tags-json\ngood,0,[]\nmissing,1\nempty,0,\ninvalid,0,broken\n",
    )
    .unwrap();
    let mut request = payload(&path, true);
    request.import_options = Some(ImportOptions {
        recover: true,
        ..Default::default()
    });
    let project = create_project(&store, request).unwrap();
    let report = project.meta.import_report.unwrap();
    assert_eq!(report.source_records, 4);
    assert_eq!(report.imported_records, 2);
    assert_eq!(report.repaired_records, 1);
    assert_eq!(report.skipped_records, 2);
    assert_eq!(report.issues[0].source_record, Some(3));
    assert_eq!(report.issues[0].action, ImportIssueAction::Repaired);
    assert_eq!(report.issues[1].source_record, Some(4));
    assert_eq!(report.issues[2].source_record, Some(5));
    assert!(report.issues[1..].iter().all(|issue| {
        issue.action == ImportIssueAction::Skipped && issue.reason.contains("trivium-tags-json")
    }));
    let rows = common::rows(&store, project.meta.id);
    assert_eq!(common::cell_text(&rows[1], "c000001"), Some("missing"));
    assert_eq!(common::cell_text(&rows[1], "c000003"), None);
    assert_eq!(rows[1].flag, "critical");
    assert!(rows[1].tags.is_empty());
}

#[test]
fn recovery_schema_and_diagnostics_ignore_columns_only_on_skipped_annotation_rows() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("bad-wide-annotation.csv");
    fs::write(
        &path,
        b"id,trivium-critical\nfirst,0\nbad,2,phantom\nlast,0\n",
    )
    .unwrap();
    let options = ImportOptions {
        recover: true,
        ..Default::default()
    };
    let mut request = payload(&path, true);
    request.import_options = Some(options.clone());
    let project = create_project(&store, request).unwrap();
    assert_eq!(project.meta.columns.len(), 2);
    let report = project.meta.import_report.unwrap();
    assert_eq!(report.source_records, 3);
    assert_eq!(report.imported_records, 2);
    assert_eq!(report.repaired_records, 0);
    assert_eq!(report.skipped_records, 1);
    assert_eq!(report.generated_columns, 0);
    assert_eq!(report.issue_count, 1);
    assert_eq!(report.issues[0].source_record, Some(3));
    assert_eq!(report.issues[0].action, ImportIssueAction::Skipped);
    let rows = common::rows(&store, project.meta.id);
    assert_eq!(common::cell_text(&rows[0], "c000001"), Some("first"));
    assert_eq!(common::cell_text(&rows[1], "c000001"), Some("last"));

    let job = JobContext::none();
    let mut importer =
        CsvImporter::open_with_options(&path, None, BatchLimits::default(), &options, true, &job)
            .unwrap();
    assert_eq!(importer.columns().len(), 2);
    assert_eq!(importer.next_batch(&job).unwrap().unwrap().height(), 2);
    assert!(importer.next_batch(&job).unwrap().is_none());
    assert_eq!(importer.into_summary().report.issues, report.issues);

    let mut ordinary = payload(&path, false);
    ordinary.import_options = Some(options);
    let ordinary = create_project(&store, ordinary).unwrap();
    assert_eq!(ordinary.meta.columns.len(), 3);
    let rows = common::rows(&store, ordinary.meta.id);
    assert_eq!(common::cell_text(&rows[1], "c000003"), Some("phantom"));
}

#[test]
fn reordering_a_colliding_trivium_export_cannot_turn_source_data_into_a_flag() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("source.csv");
    fs::write(&path, b"id,trivium-critical\nalpha,1\n").unwrap();
    let source = create_project(&store, payload(&path, false)).unwrap();
    let exported = root.path().join("export.csv");
    export_project(
        &store,
        ExportProjectPayload {
            project_id: source.meta.id,
            destination: exported.to_string_lossy().into_owned(),
            allow_overwrite: false,
            scope: None,
            spec: Default::default(),
            columns: None,
            row_indices: None,
            include_annotations: Some(true),
        },
    )
    .unwrap();
    let restored = create_project(&store, payload(&exported, true)).unwrap();
    assert!(common::rows(&store, restored.meta.id)[0].flag.is_empty());

    let reordered = root.path().join("reordered.csv");
    let mut reader = csv::Reader::from_path(&exported).unwrap();
    let headers = reader.headers().unwrap().clone();
    let mut writer = csv::Writer::from_path(&reordered).unwrap();
    for row in std::iter::once(Ok(headers)).chain(reader.records()) {
        let row = row.unwrap();
        writer
            .write_record([6, 7, 0, 1, 2, 3, 4, 5].map(|index| row.get(index).unwrap()))
            .unwrap();
    }
    writer.flush().unwrap();
    let case_count = store.try_all().unwrap().len();
    for recover in [false, true] {
        let mut request = payload(&reordered, true);
        request.import_options = Some(ImportOptions {
            recover,
            ..Default::default()
        });
        let error = create_project(&store, request).unwrap_err().to_string();
        assert!(
            error.contains("multiple possible") && error.contains("trivium-critical"),
            "{error}"
        );
        assert_eq!(store.try_all().unwrap().len(), case_count);
    }
    let ordinary = create_project(&store, payload(&reordered, false)).unwrap();
    let rows = common::rows(&store, ordinary.meta.id);
    assert!(rows[0].flag.is_empty());
    assert_eq!(common::cell_text(&rows[0], "c000002"), Some("1"));
    assert_eq!(common::cell_text(&rows[0], "c000005"), Some("0"));
}

mod common;
