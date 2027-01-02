//! Exercise decoding/recovery through the same staged import and saved-case API as the GUI.
use crate::common;
use std::{fs, path::Path};

use serde_json::json;
use sha2::{Digest, Sha256};
use trivium_engine::{
    error::AppError,
    import::{
        csv::{BatchLimits, CsvImporter},
        jsonl::{JsonImporter, RecordFormat},
        options::{ImportOptions, TextEncoding},
    },
    jobs::JobContext,
    models::ProjectSummary,
    ops::{
        import_preview::{preview_import, PreviewImportPayload},
        projects::{create_project, list_projects, CreateProjectPayload},
        rows::QuerySpec,
    },
    project_io::{read_original_records, read_project_dataframe, INTERNAL_SOURCE_RECORD},
    store::ProjectsStore,
};

fn payload(path: &Path, options: Option<ImportOptions>) -> CreateProjectPayload {
    CreateProjectPayload {
        import_options: options,
        ..common::import_payload(path)
    }
}

fn text(
    store: &ProjectsStore,
    project: &ProjectSummary,
    column: usize,
    row: usize,
) -> Option<String> {
    let rows = common::query(store, project.meta.id, QuerySpec::default()).rows;
    rows[row].cells[&project.meta.columns[column].id]
        .text
        .clone()
}

#[test]
fn preview_and_import_project_csv_by_source_position_before_storage() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("wide.csv");
    let duplicate = "x".repeat(120);
    let mut headers = [duplicate.clone(), String::new(), duplicate.clone()]
        .into_iter()
        .chain((3..24).map(|i| format!("col{i}")))
        .collect::<Vec<_>>();
    headers[22] = "User".into();
    headers[23] = "User ".into();
    let row = (0..24).map(|i| format!("value{i}")).collect::<Vec<_>>();
    fs::write(&path, format!("{}\n{}\n", headers.join(","), row.join(","))).unwrap();
    let preview = |options| {
        preview_import(PreviewImportPayload {
            path: path.to_string_lossy().into_owned(),
            delimiter: None,
            import_options: options,
            restore_annotations: None,
        })
        .unwrap()
    };
    let sample = preview(None);
    assert_eq!(sample.columns.len(), 20);
    assert_eq!(sample.column_sources, headers);
    assert_eq!(sample.column_labels[&22], "User (column 23)");
    assert!(sample.column_labels[&23].ends_with("(column 24)"));
    let last_only = ImportOptions {
        excluded_columns: headers[..23].iter().cloned().enumerate().collect(),
        ..Default::default()
    };
    assert_eq!(
        preview(Some(last_only)).rows,
        [vec![Some("value23".into())]]
    );
    let options = ImportOptions {
        expected_columns: sample.column_sources.clone(),
        excluded_columns: sample
            .column_sources
            .into_iter()
            .enumerate()
            .filter(|(i, _)| ![2, 23].contains(i))
            .collect(),
        ..Default::default()
    };
    assert_eq!(
        preview(Some(options.clone())).rows,
        [vec![Some("value2".into()), Some("value23".into())]]
    );
    let meta = create_project(&store, payload(&path, Some(options.clone())))
        .unwrap()
        .meta;
    assert_eq!(meta.columns.len(), 2);
    assert_eq!(meta.columns[0].source, duplicate);
    assert_eq!(meta.columns[0].source_position, Some(3));
    assert_eq!(meta.columns[0].source_occurrence, Some(2));
    assert_eq!(meta.columns[1].source_position, None);
    assert_eq!(meta.columns[1].label, sample.column_labels[&23]);
    assert_eq!(meta.columns[1].source, "User ");
    assert_eq!(meta.columns[1].id, "c000002");
    assert_eq!(meta.columns[1].order, 1);
    let report = meta.import_report.unwrap();
    assert_eq!(report.excluded_column_count, Some(22));
    assert_eq!(report.generated_columns, 0);
    assert_eq!(report.issue_count, 0);
    let frame = read_project_dataframe(&store.project_dir(&meta.id).join("data.parquet")).unwrap();
    assert_eq!(
        frame.get_column_names(),
        ["c000001", "c000002", INTERNAL_SOURCE_RECORD]
    );
    for (column, expected) in meta.columns.iter().zip(["value2", "value23"]) {
        assert_eq!(
            frame.column(&column.id).unwrap().str().unwrap().get(0),
            Some(expected)
        );
    }

    let reopened = store.try_find(&meta.id).unwrap().unwrap();
    assert_eq!(reopened.columns, meta.columns);

    let mut changed = headers.clone();
    changed[23] = "User".into();
    for schema in [changed.join(","), format!("{},extra", headers.join(","))] {
        fs::write(&path, format!("{schema}\n")).unwrap();
        let error = create_project(&store, payload(&path, Some(options.clone()))).unwrap_err();
        assert!(error.to_string().contains("column selection"));
    }
    fs::write(&path, "changed,b\n1,2\n").unwrap();
    assert!(create_project(&store, payload(&path, Some(options))).is_err());
    for excluded in [vec![0, 1], vec![0, 0], vec![99]] {
        let options = ImportOptions {
            excluded_columns: excluded
                .into_iter()
                .map(|i| (i, if i == 0 { "changed" } else { "b" }.into()))
                .collect(),
            ..Default::default()
        };
        assert!(create_project(&store, payload(&path, Some(options))).is_err());
    }
    common::assert_staging_empty(&store);
    assert_eq!(list_projects(&store).unwrap().projects.len(), 1);
}

#[test]
fn recovery_checks_header_width_again_at_import() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("expanded.csv");
    let options = ImportOptions {
        recover: true,
        expected_columns: vec!["user".into(), "column 2".into()],
        expected_header_width: Some(1),
        excluded_columns: vec![(1, "column 2".into())],
        ..Default::default()
    };
    fs::write(&path, "user,column 2\nalice,important\n").unwrap();
    assert!(create_project(&store, payload(&path, Some(options.clone()))).is_err());
    fs::write(&path, "user\nalice,junk,late\n").unwrap();
    let project = create_project(&store, payload(&path, Some(options))).unwrap();
    assert_eq!(text(&store, &project, 1, 0).as_deref(), Some("late"));
}

#[test]
fn excluding_csv_fields_preserves_original_width_checks_and_recovery() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("no-header.csv");
    fs::write(&path, "a,ignored,1\nb,unused\nc,hidden,3,late\n").unwrap();
    let mut options = ImportOptions {
        has_headers: false,
        expected_header_width: Some(0),
        expected_columns: vec!["column 1".into(), "column 2".into(), "column 3".into()],
        excluded_columns: vec![(1, "column 2".into())],
        ..Default::default()
    };
    let changed = root.path().join("wider.csv");
    fs::write(&changed, "a,ignored,1,extra\n").unwrap();
    assert!(create_project(&store, payload(&changed, Some(options.clone()))).is_err());
    assert!(create_project(&store, payload(&path, Some(options.clone()))).is_err());
    options.recover = true;
    let project = create_project(&store, payload(&path, Some(options))).unwrap();
    assert_eq!(project.meta.columns[1].label, "column 3");
    assert_eq!(text(&store, &project, 1, 1), None);
    assert_eq!(text(&store, &project, 2, 2).as_deref(), Some("late"));
    let report = project.meta.import_report.unwrap();
    assert_eq!(report.repaired_records, 2);
    assert_eq!(report.generated_columns, 3);
}

#[test]
fn projected_json_keeps_unseen_fields_and_prunes_nested_values_from_parent_cells() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("events.jsonl");
    let mut rows = vec![
        r#"{"event":{"a/b":"omitted","keep":null},"id":1}"#,
        r#"{"event":"scalar","id":2}"#,
    ];
    rows.extend(std::iter::repeat_n(r#"{"id":3}"#, 18));
    rows.push(r#"{"id":4,"late":true}"#);
    rows.push("bad skipped content");
    fs::write(&path, rows.join("\n")).unwrap();
    let options = ImportOptions {
        recover: true,
        excluded_columns: vec![(0, "/event/a~1b".into())],
        ..Default::default()
    };
    let preview = preview_import(PreviewImportPayload {
        path: path.to_string_lossy().into_owned(),
        delimiter: None,
        import_options: Some(options.clone()),
        restore_annotations: None,
    })
    .unwrap();
    assert_eq!(preview.columns, ["event/keep", "id", "event"]);
    assert_eq!(preview.rows[0][2].as_deref(), Some(r#"{"keep":null}"#));
    assert_eq!(preview.missing_columns[&1], [0]);
    let options = ImportOptions {
        expected_columns: preview.column_sources,
        ..options
    };
    let job = JobContext::none();
    let direct = JsonImporter::open_with_options(
        &path,
        RecordFormat::JsonLines,
        Default::default(),
        &options,
        &job,
    )
    .unwrap()
    .write_batches(&job, |_, _| Ok(()))
    .unwrap();
    assert!(direct.report.recover);
    assert_eq!(direct.report.excluded_column_count, Some(1));
    let project = create_project(&store, payload(&path, Some(options))).unwrap();
    let dir = store.project_dir(&project.meta.id);
    assert_eq!(text(&store, &project, 2, 0), preview.rows[0][2]);
    assert_eq!(text(&store, &project, 3, 20).as_deref(), Some("true"));
    assert_eq!(
        read_original_records(&dir).unwrap()[0],
        json!({"event":{"keep":null},"id":1})
    );
    let issues =
        fs::read_to_string(dir.join(trivium_engine::import::diagnostics::ISSUES_FILE)).unwrap();
    assert!(!issues.contains("bad skipped content"));
    let report = project.meta.import_report.unwrap();
    assert_eq!(report.skipped_records, 1);
    assert_eq!(report.recover, direct.report.recover);
    assert_eq!(
        report.excluded_column_count,
        direct.report.excluded_column_count
    );
}

#[test]
fn omitted_and_partial_options_stay_strict_with_headers_and_auto_encoding() {
    let omitted: CreateProjectPayload = serde_json::from_str(r#"{"path":"input.csv"}"#).unwrap();
    assert!(omitted.import_options.is_none());
    let partial: CreateProjectPayload =
        serde_json::from_str(r#"{"path":"input.csv","importOptions":{"recover":true}}"#).unwrap();
    assert_eq!(
        partial.import_options.unwrap(),
        ImportOptions {
            recover: true,
            ..Default::default()
        }
    );
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("ragged.csv");
    fs::write(&path, "A,B\n1,2\n3\n").unwrap();
    assert!(create_project(&store, payload(&path, None)).is_err());
    common::assert_no_partial_case(&store);
}

#[test]
fn unicode_bom_decodes_for_all_formats_without_changing_source_identity() {
    for (name, source, encoding, prefix) in [
        (
            "events.json",
            r#"[{"message":"日本語 😀"}]"#,
            TextEncoding::Utf16Le,
            vec![0xff, 0xfe],
        ),
        (
            "events.ndjson",
            "{\"message\":\"日本語 😀\"}\n",
            TextEncoding::Utf16Be,
            vec![0xfe, 0xff],
        ),
        (
            "events.csv",
            "message\r\n日本語 😀\r\n",
            TextEncoding::Utf32Le,
            vec![0xff, 0xfe, 0, 0],
        ),
        (
            "wide.json",
            r#"{"message":"日本語 😀"}"#,
            TextEncoding::Utf32Be,
            vec![0, 0, 0xfe, 0xff],
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let store = ProjectsStore::new(root.path().join("cases")).unwrap();
        let path = root.path().join(name);
        let mut bytes = prefix;
        match encoding {
            TextEncoding::Utf16Le => bytes.extend(source.encode_utf16().flat_map(u16::to_le_bytes)),
            TextEncoding::Utf16Be => bytes.extend(source.encode_utf16().flat_map(u16::to_be_bytes)),
            TextEncoding::Utf32Le => {
                bytes.extend(source.chars().flat_map(|c| (c as u32).to_le_bytes()))
            }
            TextEncoding::Utf32Be => {
                bytes.extend(source.chars().flat_map(|c| (c as u32).to_be_bytes()))
            }
            _ => unreachable!(),
        }
        fs::write(&path, &bytes).unwrap();
        let project = create_project(&store, payload(&path, None)).unwrap();
        assert_eq!(
            text(&store, &project, 0, 0).as_deref(),
            Some("日本語 😀"),
            "{name}"
        );
        assert_eq!(
            project.meta.source_sha256,
            Some(format!("{:x}", Sha256::digest(&bytes)))
        );
        assert_eq!(project.meta.source_size, Some(bytes.len() as u64));
        assert_eq!(fs::read(path).unwrap(), bytes);
        let report = project.meta.import_report.as_ref().unwrap();
        assert!(report.bom);
        assert_ne!(report.encoding, "auto");
        assert_eq!(report.imported_records, 1);
        assert_eq!(report.skipped_records, 0);
        assert!(!store
            .project_dir(&project.meta.id)
            .join("decoded-source")
            .exists());
        assert_eq!(
            list_projects(&store).unwrap().projects[0]
                .meta
                .import_report,
            project.meta.import_report
        );
    }
}

#[test]
fn explicit_legacy_encoding_is_required_and_never_rewrites_input() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("legacy.csv");
    let bytes = b"message\nPrice \x80, caf\xe9\n";
    // Use a separator absent from the source value.
    fs::write(&path, bytes).unwrap();
    let mut args = payload(&path, None);
    args.delimiter = Some(";".into());
    assert!(create_project(&store, args).is_err());
    let mut args = payload(
        &path,
        Some(ImportOptions {
            encoding: TextEncoding::Windows1252,
            ..Default::default()
        }),
    );
    args.delimiter = Some(";".into());
    let project = create_project(&store, args).unwrap();
    assert_eq!(
        text(&store, &project, 0, 0).as_deref(),
        Some("Price €, café")
    );
    assert_eq!(
        project.meta.import_report.as_ref().unwrap().encoding,
        "windows-1252"
    );
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn recovered_report_survives_reopen_and_ids_remain_dense() {
    let root = tempfile::tempdir().unwrap();
    let cases = root.path().join("cases");
    let store = ProjectsStore::new(cases.clone()).unwrap();
    let path = root.path().join("partial.jsonl");
    fs::write(
        &path,
        "{\"message\":\"first\"}\ninvalid\n{\"message\":\"second\"}\n",
    )
    .unwrap();
    let project = create_project(
        &store,
        payload(
            &path,
            Some(ImportOptions {
                recover: true,
                ..Default::default()
            }),
        ),
    )
    .unwrap();
    let report = project.meta.import_report.clone().unwrap();
    assert_eq!(
        (
            report.source_records,
            report.imported_records,
            report.skipped_records
        ),
        (3, 2, 1)
    );
    assert_eq!(report.issues[0].source_record, Some(2));
    drop(store);
    let store = ProjectsStore::new(cases).unwrap();
    let saved = list_projects(&store).unwrap().projects.remove(0);
    assert_eq!(saved.meta.import_report, Some(report));
    let rows = common::query(&store, saved.meta.id, QuerySpec::default()).rows;
    assert_eq!(
        rows.iter().map(|row| row.row_index).collect::<Vec<_>>(),
        vec![0, 1]
    );
    assert_eq!(text(&store, &saved, 0, 1).as_deref(), Some("second"));
}

#[test]
fn malformed_encoding_and_incompatible_headerless_restore_publish_nothing() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("broken.json");
    fs::write(&path, [0xff, 0xfe, b'{', 0, 0x00, 0xd8]).unwrap();
    assert!(create_project(&store, payload(&path, None)).is_err());
    common::assert_no_partial_case(&store);
    let path = root.path().join("no-header.csv");
    fs::write(&path, "1,2\n").unwrap();
    for recover in [false, true] {
        let options = ImportOptions {
            has_headers: false,
            recover,
            ..Default::default()
        };
        let direct = CsvImporter::open_with_options(
            &path,
            None,
            BatchLimits::default(),
            &options,
            true,
            &JobContext::none(),
        )
        .err()
        .expect("restoring without a header must fail");
        let mut args = payload(&path, Some(options));
        args.restore_annotations = Some(true);
        let preview = preview_import(PreviewImportPayload {
            path: args.path.clone(),
            delimiter: args.delimiter.clone(),
            import_options: args.import_options.clone(),
            restore_annotations: args.restore_annotations,
        })
        .unwrap_err();
        let project = create_project(&store, args).unwrap_err();
        assert!(matches!(preview, AppError::InvalidInput(_)));
        assert!(matches!(direct, AppError::InvalidImportSource(_)));
        assert!(matches!(project, AppError::InvalidImportSource(_)));
        assert!(project.to_string().contains("requires a header row"));
        assert_eq!(direct.to_string(), project.to_string());
        assert_eq!(preview.to_string(), project.to_string());
        common::assert_no_partial_case(&store);
    }
}
