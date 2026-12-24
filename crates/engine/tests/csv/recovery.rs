//! Recovery is explicit, bounded, and preserves source values and positions.
use polars::prelude::DataFrame;
use std::{fs, path::Path};
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::{
    import::{
        csv::{BatchLimits, CsvImportSummary, CsvImporter, MAX_CSV_COLUMNS},
        options::{ImportIssueAction, ImportOptions, TextEncoding},
        text_encoding::prepare_source,
    },
    jobs::JobContext,
    project_io::{INTERNAL_ORIGINAL, INTERNAL_ROW_ID, INTERNAL_SOURCE_RECORD},
};

fn read(
    path: &Path,
    options: &ImportOptions,
    limits: BatchLimits,
) -> Result<(DataFrame, CsvImportSummary), String> {
    let job = JobContext::none();
    let mut importer = CsvImporter::open_with_options(path, None, limits, options, false, &job)
        .map_err(|e| e.to_string())?;
    let mut frame: Option<DataFrame> = None;
    while let Some(batch) = importer.next_batch(&job).map_err(|e| e.to_string())? {
        if let Some(frame) = frame.as_mut() {
            frame.vstack_mut(&batch).unwrap();
        } else {
            frame = Some(batch);
        }
    }
    Ok((frame.unwrap_or_default(), importer.into_summary()))
}

fn limits() -> BatchLimits {
    BatchLimits {
        max_rows: 1,
        max_bytes: 1,
        read_buffer: 3,
    }
}
fn recovery() -> ImportOptions {
    ImportOptions {
        recover: true,
        ..ImportOptions::default()
    }
}

#[test]
fn closing_quote_suffix_never_merges_evidence_and_recovery_resumes_at_the_next_record() {
    use trivium_engine::ops::import_preview::{preview_import, PreviewImportPayload};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("closing-quote.csv");
    let body = b"id,text,other\r\n\r\n1,\"escaped \"\"q\"\"\",x\r\n2,\"bad\r\nline\"suffix,\"other\r\nfield\"\r\n3,bare\"quote,y\r\n";
    fs::write(&path, body).unwrap();
    for recover in [false, true] {
        let options = ImportOptions {
            recover,
            ..Default::default()
        };
        let preview = preview_import(PreviewImportPayload {
            path: path.to_string_lossy().into(),
            delimiter: None,
            import_options: Some(options.clone()),
            restore_annotations: None,
        });
        let result = read(&path, &options, limits());
        if recover {
            let preview = preview.unwrap();
            assert_eq!(preview.rows.len(), 2);
            assert!(preview
                .warnings
                .iter()
                .any(|w| w.contains("closing quote") && w.contains("line 4")));
            let (frame, summary) = result.unwrap();
            assert_eq!(summary.report.skipped_records, 1);
            assert_eq!(summary.report.issues[0].source_record, Some(4));
            let lines: Vec<_> = frame
                .column(INTERNAL_SOURCE_RECORD)
                .unwrap()
                .i64()
                .unwrap()
                .no_null_iter()
                .collect();
            assert_eq!(lines, [3, 7]);
            let text = frame.column("c000002").unwrap().str().unwrap();
            assert_eq!(text.get(0), Some("escaped \"q\""));
            assert_eq!(text.get(1), Some("bare\"quote"));
        } else {
            let preview_error = preview.unwrap_err().to_string();
            let error = result.err().unwrap();
            assert!(
                preview_error.contains("closing quote") && preview_error.contains("line 4"),
                "{preview_error}"
            );
            assert_eq!(preview_error, error);
        }
    }
    // Even a wider malformed first record cannot establish a headerless schema.
    fs::write(&path, b"\"bad\"x,2,3\nok,kept\n").unwrap();
    let options = ImportOptions {
        recover: true,
        has_headers: false,
        ..Default::default()
    };
    let (_, summary) = read(&path, &options, limits()).unwrap();
    assert_eq!(summary.columns.len(), 2);
    assert_eq!(summary.report.skipped_records, 1);
    // With headers enabled the invalid schema must be rejected.
    assert!(read(&path, &recovery(), limits()).is_err());
    assert!(preview_import(PreviewImportPayload {
        path: path.to_string_lossy().into(),
        delimiter: None,
        import_options: Some(recovery()),
        restore_annotations: None,
    })
    .is_err());
}

#[test]
fn headerless_keeps_first_record_and_generates_stable_source_names() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("headerless.csv");
    let source = b"00123,first\n00456,second\n";
    fs::write(&path, source).unwrap();
    let options = ImportOptions {
        has_headers: false,
        ..ImportOptions::default()
    };
    let (frame, summary) = read(&path, &options, limits()).unwrap();
    assert_eq!(summary.rows, 2);
    assert_eq!(summary.columns[0].label, "column 1");
    assert_eq!(summary.columns[0].source, "column 1");
    assert_eq!(
        frame.column("c000001").unwrap().str().unwrap().get(0),
        Some("00123")
    );
    assert_eq!(
        frame
            .column(INTERNAL_SOURCE_RECORD)
            .unwrap()
            .i64()
            .unwrap()
            .no_null_iter()
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(summary.report.generated_columns, 2);
    assert_eq!(summary.report.imported_records, 2);
    assert_eq!(summary.report.has_headers, Some(false));
    assert_eq!(fs::read(&path).unwrap(), source);
}

#[test]
fn unequal_records_require_recovery_and_missing_is_distinct_from_empty() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("unequal.csv");
    let source = "name,note\nalice,\"line1\nline2\"\nbob\ncarol,,tail\n";
    fs::write(&path, source).unwrap();
    assert!(read(&path, &ImportOptions::default(), limits()).is_err());
    let (frame, summary) = read(&path, &recovery(), limits()).unwrap();
    assert_eq!(summary.columns.len(), 3);
    assert_eq!(summary.columns[2].label, "column 3");
    assert_eq!(summary.rows, 3);
    let note = frame.column("c000002").unwrap().str().unwrap();
    assert_eq!(note.get(0), Some("line1\nline2"));
    assert_eq!(note.get(1), None);
    assert_eq!(note.get(2), Some(""));
    assert_eq!(
        frame.column("c000003").unwrap().str().unwrap().get(2),
        Some("tail")
    );
    let originals = frame.column(INTERNAL_ORIGINAL).unwrap().str().unwrap();
    assert_eq!(
        serde_json::from_str::<Vec<String>>(originals.get(1).unwrap()).unwrap(),
        vec!["bob"]
    );
    assert_eq!(
        frame
            .column(INTERNAL_ROW_ID)
            .unwrap()
            .i64()
            .unwrap()
            .no_null_iter()
            .collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(
        frame
            .column(INTERNAL_SOURCE_RECORD)
            .unwrap()
            .i64()
            .unwrap()
            .no_null_iter()
            .collect::<Vec<_>>(),
        vec![2, 4, 5]
    );
    assert_eq!(summary.report.source_records, 3);
    assert_eq!(summary.report.imported_records, 3);
    assert_eq!(summary.report.repaired_records, 2);
    assert_eq!(summary.report.generated_columns, 1);
    assert_eq!(summary.report.skipped_records, 0);
    assert_eq!(fs::read_to_string(&path).unwrap(), source);
}

#[test]
fn invalid_utf8_is_skipped_at_a_complete_csv_record_boundary_only() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("encoding.csv");
    let source = b"name,note\nfirst,valid\ninvalid,\"bad\xff\nmultiline\"\nlast,valid\n";
    fs::write(&path, source).unwrap();
    assert!(read(&path, &ImportOptions::default(), limits()).is_err());
    let (frame, summary) = read(&path, &recovery(), limits()).unwrap();
    assert_eq!(summary.rows, 2);
    assert_eq!(summary.report.source_records, 3);
    assert_eq!(summary.report.skipped_records, 1);
    assert_eq!(
        frame
            .column(INTERNAL_SOURCE_RECORD)
            .unwrap()
            .i64()
            .unwrap()
            .no_null_iter()
            .collect::<Vec<_>>(),
        vec![2, 5]
    );
    assert_eq!(
        frame
            .column(INTERNAL_ROW_ID)
            .unwrap()
            .i64()
            .unwrap()
            .no_null_iter()
            .collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(summary.report.issues[0].source_record, Some(3));
    assert_eq!(summary.report.issues[0].action, ImportIssueAction::Skipped);
    assert_eq!(fs::read(&path).unwrap(), source);
}

#[test]
fn unknown_quoted_tail_is_reported_without_guessing_new_record_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("tail.csv");
    fs::write(
        &path,
        "name,note\nfirst,valid\nbroken,\"open\nlooks,like another row\n",
    )
    .unwrap();
    assert!(read(&path, &ImportOptions::default(), limits()).is_err());
    let (frame, summary) = read(&path, &recovery(), limits()).unwrap();
    assert_eq!(frame.height(), 1);
    assert_eq!(summary.report.imported_records, 1);
    assert_eq!(summary.report.source_records, 1);
    assert_eq!(summary.report.skipped_records, 0);
    assert!(summary.report.unreadable_tail);
    assert_eq!(summary.report.issues[0].source_record, Some(3));
    assert_eq!(
        summary.report.issues[0].action,
        ImportIssueAction::UnreadableTail
    );
}

#[test]
fn every_invalid_record_prevents_an_empty_success_and_issue_examples_are_bounded() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("invalid.csv");
    fs::write(&path, b"value\n\xff\n").unwrap();
    assert!(read(&path, &recovery(), limits())
        .err()
        .unwrap()
        .contains("No readable CSV records"));
    let mut source = b"value\nvalid\n".to_vec();
    for _ in 0..100 {
        source.extend_from_slice(b"\xff\n");
    }
    fs::write(&path, source).unwrap();
    let (_, summary) = read(&path, &recovery(), limits()).unwrap();
    assert_eq!(summary.report.skipped_records, 100);
    assert_eq!(summary.report.issue_count, 100);
    assert_eq!(summary.report.issues.len(), 30);
}

#[test]
fn invalid_utf8_does_not_bypass_the_column_limit_in_recovery() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("wide.csv");
    let mut source = b"value\n\xff".to_vec();
    source.extend(std::iter::repeat_n(b',', MAX_CSV_COLUMNS));
    source.push(b'\n');
    fs::write(&path, source).unwrap();
    let error = read(&path, &recovery(), limits()).err().unwrap();
    assert!(error.contains("4097 data columns"), "{error}");
    assert!(error.contains("No columns were discarded"));
}

#[test]
fn recovery_reopens_headerless_input_without_losing_the_first_readable_row() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("headerless.csv");
    fs::write(&path, b"\xff\nfirst,001\nsecond\n").unwrap();
    let options = ImportOptions {
        has_headers: false,
        ..recovery()
    };
    let (frame, summary) = read(&path, &options, limits()).unwrap();
    assert_eq!(summary.rows, 2);
    assert_eq!(summary.report.skipped_records, 1);
    assert_eq!(summary.report.repaired_records, 1);
    assert_eq!(
        frame.column("c000001").unwrap().str().unwrap().get(0),
        Some("first")
    );
    assert_eq!(
        frame.column("c000002").unwrap().str().unwrap().get(0),
        Some("001")
    );
    assert_eq!(
        frame
            .column(INTERNAL_SOURCE_RECORD)
            .unwrap()
            .i64()
            .unwrap()
            .no_null_iter()
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
}

#[test]
fn empty_headers_have_names_without_rewriting_their_source_identity() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("headers.csv");
    fs::write(&path, ",same,same\n1,2,3\n").unwrap();
    let (_, summary) = read(&path, &ImportOptions::default(), limits()).unwrap();
    assert_eq!(summary.columns[0].label, "column 1");
    assert_eq!(summary.columns[0].source, "");
    assert_ne!(summary.columns[1].id, summary.columns[2].id);
    assert_eq!(summary.report.generated_columns, 1);
    assert_eq!(summary.report.repaired_records, 0);
}

#[test]
fn only_one_encoding_marker_is_removed_and_literal_bom_characters_survive() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("bom.csv");
    let text = "\u{feff}first,value\nsecond,value\n";
    let mut utf8 = vec![0xEF, 0xBB, 0xBF];
    utf8.extend_from_slice(text.as_bytes());
    let mut utf16 = vec![0xFF, 0xFE];
    for unit in text.encode_utf16() {
        utf16.extend_from_slice(&unit.to_le_bytes());
    }
    for bytes in [utf8, utf16] {
        fs::write(&path, &bytes).unwrap();
        let source = prepare_source(
            &path,
            &root.path().join("decoded.csv"),
            TextEncoding::Auto,
            &JobContext::none(),
        )
        .unwrap();
        for recover in [false, true] {
            let options = ImportOptions {
                has_headers: false,
                recover,
                ..ImportOptions::default()
            };
            let (frame, _) = read(&source.path, &options, limits()).unwrap();
            assert_eq!(
                frame.column("c000001").unwrap().str().unwrap().get(0),
                Some("\u{feff}first")
            );
        }
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn bom_and_quoted_first_field_allow_multiline_records_in_recovery() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("bom-quoted.csv");
    let mut source = vec![0xEF, 0xBB, 0xBF];
    source.extend_from_slice(b"\"header\ncontinued\",value\nfirst,\"quoted\nvalue\"\n");
    fs::write(&path, source).unwrap();
    let (frame, summary) = read(&path, &recovery(), limits()).unwrap();
    assert_eq!(summary.rows, 1);
    assert_eq!(summary.columns[0].label, "header\ncontinued");
    assert_eq!(
        frame.column("c000002").unwrap().str().unwrap().get(0),
        Some("quoted\nvalue")
    );
    assert!(!summary.report.unreadable_tail);
}

#[test]
fn recovered_case_persists_diagnostics_and_roundtrips_annotations_through_csv() {
    use sha2::{Digest, Sha256};
    use trivium_engine::{
        ops::{
            export::{export_project, ExportProjectPayload},
            flags::{update_annotation, UpdateAnnotationPayload},
            projects::{create_project, load_project, CreateProjectPayload, ProjectRequest},
            rows::QuerySpec,
        },
        store::ProjectsStore,
    };
    let root = tempfile::tempdir().unwrap();
    let cases = root.path().join("cases");
    let source = root.path().join("recovered.csv");
    let bytes = b"name,note\nfirst,ok\n\xff,invalid\nlast,,extra\n";
    fs::write(&source, bytes).unwrap();
    let store = ProjectsStore::new(cases.clone()).unwrap();
    let project = create_project(
        &store,
        CreateProjectPayload {
            path: source.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: Some(recovery()),
            preview_token: None,
        },
    )
    .unwrap();
    let report = project.meta.import_report.clone().unwrap();
    assert_eq!(report.encoding, "utf-8");
    assert_eq!(report.imported_records, 2);
    assert_eq!(report.skipped_records, 1);
    assert_eq!(report.repaired_records, 1);
    assert_eq!(report.generated_columns, 1);
    assert_eq!(
        project.meta.source_sha256.as_deref(),
        Some(format!("{:x}", Sha256::digest(bytes)).as_str())
    );
    let id = project.meta.id;
    drop(store);
    let store = ProjectsStore::new(cases).unwrap();
    assert_eq!(
        store.try_find(&id).unwrap().unwrap().import_report.as_ref(),
        Some(&report)
    );
    let journal_path = store
        .project_dir(&id)
        .join(trivium_engine::import::diagnostics::ISSUES_FILE);
    let journal = fs::read_to_string(journal_path).unwrap();
    let skipped = journal
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|issue| issue["action"] == "skipped")
        .unwrap();
    assert_eq!(skipped["sourceRecord"], 3);
    assert_eq!(
        skipped["preview"],
        serde_json::json!({"text": "�,invalid", "truncated": false})
    );
    let note = "Sender: <alice@example.test>\n<CommandLine>whoami</CommandLine>";
    update_annotation(
        &store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index: 1,
            patch: AnnotationPatch {
                flag: Some("critical".into()),
                memo: Some(Some(note.into())),
                tags: Some(vec!["review,comma".into(), "日本語".into()]),
                bookmarked: Some(true),
                ..Default::default()
            },
        },
    )
    .unwrap();
    let exported = root.path().join("exported.csv");
    export_project(
        &store,
        ExportProjectPayload {
            allow_overwrite: false,
            project_id: id,
            destination: exported.to_string_lossy().into(),
            scope: None,
            spec: QuerySpec::default(),
            columns: None,
            row_indices: None,
            include_annotations: Some(true),
        },
    )
    .unwrap();
    let restored = create_project(
        &store,
        CreateProjectPayload {
            path: exported.to_string_lossy().into(),
            description: None,
            delimiter: None,
            restore_annotations: Some(true),
            import_options: None,
            preview_token: None,
        },
    )
    .unwrap();
    let loaded = load_project(
        &store,
        ProjectRequest {
            project_id: restored.meta.id,
        },
    )
    .unwrap();

    let loaded_rows = common::rows(&store, loaded.project.meta.id);
    assert_eq!(loaded_rows.len(), 2);
    assert_eq!(loaded_rows[1].flag, "critical");
    assert_eq!(loaded_rows[1].memo.as_deref(), Some(note));
    assert_eq!(loaded_rows[1].tags, ["review,comma", "日本語"]);
    assert!(loaded_rows[1].bookmarked);
    assert_eq!(restored.meta.import_report.unwrap().skipped_records, 0);
    assert_eq!(fs::read(&source).unwrap(), bytes);
}

#[test]
fn csv_export_and_reimport_keep_trailing_nulls_distinct_from_empty_text() {
    use trivium_engine::{
        ops::{
            export::{export_project, ExportProjectPayload},
            projects::{create_project, CreateProjectPayload},
            rows::QuerySpec,
        },
        store::ProjectsStore,
    };

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("no-headers.csv");
    fs::write(&source, "absent\nempty,\nnonempty,x\n").unwrap();
    let import = |path: &Path, has_headers, recover, restore_annotations| {
        create_project(
            &store,
            CreateProjectPayload {
                path: path.to_string_lossy().into(),
                description: None,
                delimiter: None,
                restore_annotations: Some(restore_annotations),
                import_options: Some(ImportOptions {
                    has_headers,
                    recover,
                    ..Default::default()
                }),
                preview_token: None,
            },
        )
    };
    let project = import(&source, false, true, false).unwrap().meta;
    let ids = common::column_ids(&store, project.id);
    let id = common::id(&ids, "column 1");
    let optional = common::id(&ids, "column 2");
    let export =
        |destination: &Path, annotated, sorted: bool, columns, row_indices: Option<Vec<usize>>| {
            export_project(
                &store,
                ExportProjectPayload {
                    project_id: project.id,
                    destination: destination.to_string_lossy().into(),
                    allow_overwrite: false,
                    scope: Some(
                        if row_indices.is_some() {
                            "selected"
                        } else {
                            "all"
                        }
                        .into(),
                    ),
                    spec: QuerySpec {
                        sort_key: sorted.then(|| id.clone()),
                        sort_direction: sorted.then(|| "desc".into()),
                        ..Default::default()
                    },
                    columns,
                    row_indices,
                    include_annotations: Some(annotated),
                },
            )
            .unwrap()
        };

    for annotated in [false, true] {
        let destination = root.path().join(format!("export-{annotated}.csv"));
        let result = export(&destination, annotated, annotated, None, None);
        assert_eq!(result.rows, 3);
        assert!(result
            .warnings
            .iter()
            .any(|warning| warning.contains("Recover readable records")));
        assert!(
            import(&destination, true, false, false).is_err(),
            "unmarked strict import still requires uniform width"
        );
        let restored = import(&destination, true, !annotated, annotated)
            .unwrap()
            .meta;
        let restored_ids = common::column_ids(&store, restored.id);
        let label = common::id(&restored_ids, "column 1");
        let value = common::id(&restored_ids, "column 2");
        let rows = common::rows(&store, restored.id);
        let mut expected = vec![
            ("absent", "null", None),
            ("empty", "string", Some("")),
            ("nonempty", "string", Some("x")),
        ];
        if annotated {
            expected.reverse();
            let job = JobContext::none();
            let mut streaming = CsvImporter::open_with_options(
                &destination,
                None,
                BatchLimits::default(),
                &ImportOptions::default(),
                true,
                &job,
            )
            .unwrap();
            let frame = streaming.next_batch(&job).unwrap().unwrap();
            let values: Vec<_> = frame
                .column(&value)
                .unwrap()
                .str()
                .unwrap()
                .iter()
                .collect();
            assert_eq!(values, [Some("x"), Some(""), None]);
            assert!(streaming.next_batch(&job).unwrap().is_none());
        }
        for (row, (name, kind, text)) in rows.iter().zip(expected) {
            assert_eq!(common::cell_text(row, &label), Some(name));
            assert_eq!(row.cells[&value].kind, kind);
            assert_eq!(common::cell_text(row, &value), text);
        }
        assert_eq!(rows.len(), 3);
    }

    for (name, columns) in [
        ("interior.csv", vec![optional.clone(), id.clone()]),
        ("all-null.csv", vec![optional]),
    ] {
        let destination = root.path().join(name);
        let result = export(&destination, false, false, Some(columns), Some(vec![0]));
        assert!(
            result
                .warnings
                .iter()
                .any(|warning| warning.contains("exported as empty")),
            "{name}"
        );
        assert_eq!(
            import(&destination, true, false, false)
                .unwrap()
                .meta
                .total_records,
            1
        );
    }

    let complete = "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,id,note";
    let damaged = root.path().join("damaged-annotations.csv");
    for (header, row) in [
        (complete, "0,0,0,,[]"),
        (complete, "0,0,0,,[],0,id,note,extra"),
        ("id,event,note", "12,click"),
    ] {
        fs::write(&damaged, format!("{header}\n{row}\n")).unwrap();
        assert!(import(&damaged, true, false, true)
            .unwrap_err()
            .to_string()
            .contains("line 2 has"));
    }
}

use crate::common;
