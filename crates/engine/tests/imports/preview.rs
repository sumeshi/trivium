//! Preview samples use the actual parsers/encodings without creating a case.
use std::{fs, path::Path};

use tempfile::TempDir;
use trivium_engine::{
    error::AppError,
    import::{
        jsonl::MAX_JSON_COLUMNS,
        options::{ImportOptions, TextEncoding},
    },
    jobs::{queue_job, request_cancel, JobContext, JobKind},
    ops::{
        import_preview::{
            preview_import, preview_import_with_job, ImportPreview, PreviewImportPayload,
            MAX_PREVIEW_BYTES,
        },
        projects::{create_project, CreateProjectPayload},
        rows::{query_project_rows, QueryRowsPayload},
    },
    store::ProjectsStore,
};

fn payload(path: &Path, options: ImportOptions) -> PreviewImportPayload {
    PreviewImportPayload {
        path: path.to_string_lossy().into_owned(),
        delimiter: None,
        import_options: Some(options),
        restore_annotations: None,
    }
}

fn sample(name: &str, bytes: impl AsRef<[u8]>, options: ImportOptions) -> (TempDir, ImportPreview) {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(name);
    let source = bytes.as_ref();
    fs::write(&path, source).unwrap();
    let result = preview_import(payload(&path, options)).unwrap();
    assert_eq!(
        fs::read(path).unwrap(),
        source,
        "preview never rewrites source bytes"
    );
    assert_eq!(
        fs::read_dir(root.path()).unwrap().count(),
        1,
        "preview creates no case or intermediate files"
    );
    (root, result)
}

fn preview_failure(name: &str, bytes: impl AsRef<[u8]>, options: ImportOptions) -> AppError {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(name);
    let source = bytes.as_ref();
    fs::write(&path, source).unwrap();
    let error = preview_import(payload(&path, options)).unwrap_err();
    assert!(matches!(error, AppError::InvalidImportSource(_)), "{error}");
    assert_eq!(fs::read(&path).unwrap(), source);
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    error
}

#[test]
fn empty_csv_warns_without_rejecting_a_header_only_file_or_a_partial_sample() {
    for input in ["", "\r\n\n", "\u{feff}"] {
        for has_headers in [false, true] {
            let (_, result) = sample(
                "blank.csv",
                input,
                ImportOptions {
                    has_headers,
                    ..Default::default()
                },
            );
            assert_eq!(result.warnings, ["The CSV data has no readable columns."]);
        }
    }
    let (_, headers) = sample("header.csv", "a,b\n", ImportOptions::default());
    assert!(headers.rows.is_empty() && headers.warnings.is_empty());
    let (_, bounded) = sample(
        "bounded.csv",
        format!("{}a,b\n", "\n".repeat(MAX_PREVIEW_BYTES)),
        ImportOptions::default(),
    );
    assert!(bounded.truncated);
    assert!(!bounded
        .warnings
        .iter()
        .any(|message| message.contains("no readable columns")));
}

#[test]
fn only_excluding_a_restored_annotation_needs_a_preview_notice() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("annotations.csv");
    let header = "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,id";
    let bad_rows = "invalid,0,0,,[],0,discard\n".repeat(8);
    fs::write(&path, format!("{header}\n{bad_rows}0,0,0,note,[],0,1\n")).unwrap();
    for (restore, excluded, notice) in [
        (true, vec![(3, "trivium-memo")], true),
        (false, vec![(3, "trivium-memo")], false),
        (true, vec![(6, "id")], false),
        (true, vec![], false),
    ] {
        let preview = preview_import(serde_json::from_value(serde_json::json!({
            "path":path,"restore_annotations":restore,"importOptions":{"recover":true,"excludedColumns":excluded}
        })).unwrap()).unwrap();
        assert_eq!(
            preview
                .warnings
                .iter()
                .any(|s| s.contains("Annotations are restored")),
            notice
        );
    }
}

#[test]
fn restoring_annotations_in_csv_preview_matches_recovered_rows_and_diagnostics() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("annotations.csv");
    fs::write(
        &path,
        concat!(
            "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,id\r\n",
            "0,0,0,,[],0,\"keep\r\nthis\"\r\n",
            "0,0,private-flag,,[],0,excluded,phantom\r\n",
            "0,0,1,without-tags\r\n",
            "0,0,0,,\"\"\"private-tag\"\"\",0,invalid-tags\r\n",
            "0,0,0,,[],0,last\r\n",
        ),
    )
    .unwrap();
    let options = ImportOptions {
        recover: true,
        ..Default::default()
    };
    let omitted = preview_import(payload(&path, options.clone())).unwrap();
    assert_eq!(omitted.rows.len(), 5);
    assert_eq!(omitted.columns[7], "column 8");
    let options = ImportOptions {
        excluded_columns: vec![
            (2, "trivium-critical".into()),
            (4, "trivium-tags-json".into()),
        ],
        ..options
    };
    let request = serde_json::from_value(serde_json::json!({
        "path": path,
        "restore_annotations": true,
        "importOptions": options,
    }))
    .unwrap();
    let preview = preview_import(request).unwrap();
    assert_eq!(
        preview.columns,
        [
            "trivium-safe",
            "trivium-suspicious",
            "trivium-memo",
            "trivium-bookmarked",
            "id"
        ]
    );
    assert!(!preview.truncated);

    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let imported = create_project(
        &store,
        CreateProjectPayload {
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: Some(true),
            import_options: Some(options),
            preview_token: None,
        },
    )
    .unwrap()
    .meta;
    let page = query_project_rows(
        &store,
        QueryRowsPayload {
            project_id: imported.id,
            spec: Default::default(),
            offset: None,
            limit: None,
        },
    )
    .unwrap();
    let imported_rows: Vec<Vec<_>> = page
        .rows
        .iter()
        .map(|row| {
            imported
                .columns
                .iter()
                .map(|column| row.cells[&column.id].text.clone())
                .collect()
        })
        .collect();
    assert_eq!(preview.rows, imported_rows);
    assert_eq!(preview.rows.len(), 3);
    assert!(preview.rows[1][3].is_none());
    let journal = store
        .project_dir(&imported.id)
        .join(trivium_engine::import::diagnostics::ISSUES_FILE);
    assert!(!fs::read_to_string(journal).unwrap().contains("private-"));
    let report = imported.import_report.unwrap();
    assert_eq!(report.skipped_records, 2);
    for issue in report
        .issues
        .iter()
        .filter(|issue| issue.reason.starts_with("Invalid restored annotation"))
    {
        assert!(!issue.reason.contains("private-"));
        assert!(preview.warnings.contains(&format!(
            "CSV line {}: {}",
            issue.source_record.unwrap(),
            issue.reason
        )));
    }
}

#[test]
fn strict_annotation_preview_stops_and_ambiguous_headers_fail_before_sampling() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("annotations.csv");
    let request = || PreviewImportPayload {
        restore_annotations: Some(true),
        ..payload(&path, ImportOptions::default())
    };
    fs::write(&path, concat!("trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,id\n", "0,0,0,,[],0,keep\n0,0,2,,[],0,excluded\n0,0,0,,[],0,last\n")).unwrap();
    let error = preview_import(request()).unwrap_err();
    assert!(matches!(error, AppError::InvalidImportSource(_)));
    assert!(error
        .to_string()
        .contains("Invalid annotation at CSV record 2 (line 3)"));

    fs::write(&path, concat!("trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked,trivium-critical\n","0,0,0,,[],0,1\n")).unwrap();
    let error = preview_import(request()).unwrap_err().to_string();
    assert!(error.contains("Cannot restore annotations") && error.contains("columns 3 and 7"));
}

#[test]
fn recoverable_csv_quote_errors_count_against_the_sample_scan_limit_not_the_row_limit() {
    for (bad_rows, truncated) in [(21, false), (200, true)] {
        let text = format!(
            "name,id\n{}valid,2\n",
            "\"broken\"suffix,1\n".repeat(bad_rows)
        );
        let (_, preview) = sample(
            "sample.csv",
            text,
            ImportOptions {
                recover: true,
                ..Default::default()
            },
        );
        assert_eq!(preview.truncated, truncated);
        assert_eq!(preview.warnings.len(), 8);
        if truncated {
            assert!(preview.rows.is_empty());
        } else {
            assert_eq!(preview.rows, [vec![Some("valid".into()), Some("2".into())]]);
        }
    }
}

#[test]
fn strict_preview_marks_rows_omitted_after_an_invalid_record() {
    for (name, text, warning) in [
        (
            "sample.csv",
            "name\nfirst\n\"broken\"suffix\nlast\n",
            "CSV record starting on line 3",
        ),
        (
            "sample.json",
            r#"[{"name":"first"},42,{"name":"last"}]"#,
            "JSON array element 2",
        ),
    ] {
        let strict = preview_failure(name, text, ImportOptions::default());
        assert!(strict.to_string().contains(warning), "{name}: {strict}");

        let (_, recovered) = sample(
            name,
            text,
            ImportOptions {
                recover: true,
                ..Default::default()
            },
        );
        assert_eq!(
            recovered.rows,
            [vec![Some("first".into())], vec![Some("last".into())]],
            "{name}"
        );
        assert!(!recovered.truncated, "{name} scanned all rows");
    }
}

#[test]
fn tab_candidate_does_not_change_the_selected_comma_parser() {
    let (_root, result) = sample(
        "events.csv",
        "name\tvalue\nalpha\tone\nbeta\ttwo\n",
        ImportOptions::default(),
    );
    assert_eq!(result.suggested_delimiter.as_deref(), Some("\t"));
    assert_eq!(result.columns, ["name\tvalue"]);
    assert_eq!(result.rows[0], [Some("alpha\tone".into())]);
    assert!(!result.truncated);
}

#[test]
fn quoted_delimiters_and_multiline_fields_are_not_used_as_candidate_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("quoted.csv");
    fs::write(
        &path,
        "name;value\n\"alpha;inside\";\"one\ntwo\"\nbeta;\"three;four\"\n",
    )
    .unwrap();
    let mut args = payload(&path, ImportOptions::default());
    args.delimiter = Some(";".into());
    let result = preview_import(args).unwrap();
    assert_eq!(result.suggested_delimiter, None);
    assert_eq!(result.columns, ["name", "value"]);
    assert_eq!(
        result.rows[0],
        [Some("alpha;inside".into()), Some("one\ntwo".into())]
    );
    assert!(!result.truncated);
}

#[test]
fn headerless_first_row_is_data_and_empty_cells_remain_distinct_from_missing() {
    let (_root, result) = sample(
        "headerless.csv",
        "00123,\n00456\n",
        ImportOptions {
            has_headers: false,
            recover: true,
            ..Default::default()
        },
    );
    assert_eq!(result.columns, ["column 1", "column 2"]);
    assert_eq!(
        result.rows,
        [
            vec![Some("00123".into()), Some("".into())],
            vec![Some("00456".into()), None]
        ]
    );
    assert!(
        result
            .warnings
            .iter()
            .any(|warning| warning.contains("field counts")),
        "headerless unequal records must also warn that strict import rejects them"
    );
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("ragged.csv");
    fs::write(&path, b"name,value\nfirst,\nsecond\nthird,ok\n").unwrap();
    for restore_annotations in [None, Some(false), Some(true)] {
        let error = preview_import(PreviewImportPayload {
            restore_annotations,
            ..payload(&path, ImportOptions::default())
        })
        .unwrap_err();
        assert!(matches!(error, AppError::InvalidImportSource(_)));
        assert!(
            error.to_string().contains(
                "Failed to parse the CSV data: CSV record at line 3 has 1 fields; expected 2."
            ),
            "{error}"
        );
    }
}

#[test]
fn csv_preview_enforces_the_import_width_with_the_same_annotation_allowance() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("wide.csv");
    let data_headers = (0..4096)
        .map(|index| format!("field {index}"))
        .collect::<Vec<_>>()
        .join(",");
    let annotations = "trivium-safe,trivium-suspicious,trivium-critical,trivium-memo,trivium-tags-json,trivium-bookmarked";
    for prefix in ["", &format!("{annotations},")] {
        fs::write(&path, format!("{prefix}{data_headers}\n")).unwrap();
        let preview = preview_import(payload(&path, ImportOptions::default())).unwrap();
        assert_eq!(preview.columns.len(), 20);
        assert!(preview.truncated);
        fs::write(&path, format!("{prefix}{data_headers},extra\n")).unwrap();
        let error = preview_import(payload(&path, ImportOptions::default())).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("CSV header at line 1 has 4097 data columns"),
            "{error}"
        );
    }
    let wide_row = "x,".repeat(4096);
    fs::write(&path, format!("id\nvalid\n{wide_row}x\n")).unwrap();
    let error = preview_import(payload(
        &path,
        ImportOptions {
            recover: true,
            ..Default::default()
        },
    ))
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("CSV record at line 3 has 4097 data columns"),
        "{error}"
    );
}

#[test]
fn csv_recovery_preview_checks_raw_width_before_skipping_corrupt_rows() {
    use trivium_engine::import::csv::MAX_CSV_COLUMNS;

    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("wide.csv");
    for bad_field in [b"\xff".as_slice(), b"\"bad\"suffix".as_slice()] {
        let mut source = b"id,detail\nfirst,good\n".to_vec();
        source.extend_from_slice(bad_field);
        source.extend_from_slice(&b",x".repeat(MAX_CSV_COLUMNS - 1));
        let recover = || {
            payload(
                &path,
                ImportOptions {
                    recover: true,
                    ..Default::default()
                },
            )
        };
        for extra in [0, 1, 100] {
            let mut bytes = source.clone();
            bytes.extend_from_slice(&b",x".repeat(extra));
            bytes.extend_from_slice(b"\nlast,good\n");
            fs::write(&path, bytes).unwrap();
            let result = preview_import(recover());
            if extra > 0 {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains("line 3") && error.contains("limit") && error.contains("4096"),
                    "{error}"
                );
            } else {
                let result = result.unwrap();
                assert_eq!(result.rows.len(), 2);
                assert_eq!(result.rows[1][0].as_deref(), Some("last"));
                assert_eq!(result.warnings.len(), 1);
                assert!(!result.truncated);
            }
        }
    }
}

#[test]
fn explicit_utf16le_keeps_a_nul_delimiter_after_the_overlapping_bom() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("nul-delimited.csv");
    let mut bytes = vec![0xFF, 0xFE];
    bytes.extend("\0id\nx\0y\n".encode_utf16().flat_map(u16::to_le_bytes));
    fs::write(&path, &bytes).unwrap();
    let options = ImportOptions {
        encoding: TextEncoding::Utf16Le,
        ..Default::default()
    };
    let preview = preview_import(PreviewImportPayload {
        delimiter: Some("\0".into()),
        ..payload(&path, options.clone())
    })
    .unwrap();
    assert_eq!(preview.encoding, "utf-16le");
    assert!(preview.bom);
    assert_eq!(preview.columns, ["column 1", "id"]);
    assert_eq!(preview.rows, [vec![Some("x".into()), Some("y".into())]]);

    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let imported = create_project(
        &store,
        CreateProjectPayload {
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: Some("\0".into()),
            import_options: Some(options),
            restore_annotations: None,
            preview_token: None,
        },
    )
    .unwrap()
    .meta;
    assert_eq!(imported.total_records, 1);
    assert_eq!(imported.columns[0].source, "");
    assert_eq!(imported.columns[1].source, "id");
    assert_eq!(fs::read(&path).unwrap(), bytes);
}

#[test]
fn an_unclosed_csv_tail_is_fatal_strictly_and_recovered_only_explicitly() {
    let source = "name,value\nfirst,complete\nbroken,\"incomplete\nstill part of this record\n";
    let error = preview_failure("unclosed.csv", source, ImportOptions::default());
    assert!(error
        .to_string()
        .contains("Unterminated quoted CSV field starting on line 3 (record starting on line 3)"));
    let (_root, result) = sample(
        "unclosed.csv",
        source,
        ImportOptions {
            recover: true,
            ..Default::default()
        },
    );
    assert_eq!(
        result.rows,
        [vec![Some("first".into()), Some("complete".into())]]
    );
    assert!(result.truncated);
    assert_eq!(result.warnings.len(), 1);
    assert!(result.warnings[0]
        .contains("Unterminated quoted CSV field starting on line 3 (record starting on line 3)"));
}

#[test]
fn source_prefix_and_display_limits_do_not_scan_or_return_the_remaining_data() {
    let mut source = b"name,value\nfirst,complete\nsecond,\"".to_vec();
    source.extend(vec![b'x'; MAX_PREVIEW_BYTES * 2]);
    source.extend_from_slice(b"\"\nlast,unread\n");
    let (_root, result) = sample("large.csv", &source, ImportOptions::default());
    assert_eq!(
        result.rows,
        [vec![Some("first".into()), Some("complete".into())]]
    );
    assert!(result.truncated);
    assert!(result.warnings.is_empty());

    let mut source = String::new();
    for index in 0..25 {
        source.push_str(&format!("h{index}{}", if index == 24 { '\n' } else { ',' }));
    }
    for _ in 0..25 {
        source.push_str(&(vec!["長".repeat(300); 25].join(",") + "\n"));
    }
    let (_root, result) = sample("wide.csv", source, ImportOptions::default());
    assert!(result.warnings.is_empty());
    assert!(result.columns.len() <= 20);
    assert!(result.rows.len() <= 20);
    assert!(result
        .rows
        .iter()
        .flatten()
        .flatten()
        .all(|value| value.chars().count() <= 200));
    assert!(
        result
            .rows
            .iter()
            .flatten()
            .flatten()
            .map(|value| value.chars().count())
            .sum::<usize>()
            <= 20_000
    );
    assert!(result.truncated);
}

#[test]
fn bom_unicode_and_explicit_legacy_encoding_preserve_values_without_replacement() {
    let mut bytes = vec![0xff, 0xfe];
    bytes.extend(
        "name,value\n日本語,😀\n"
            .encode_utf16()
            .flat_map(u16::to_le_bytes),
    );
    let (_root, result) = sample("utf16.csv", bytes, ImportOptions::default());
    assert_eq!(result.encoding, "utf-16le");
    assert!(result.bom);
    assert_eq!(result.rows[0], [Some("日本語".into()), Some("😀".into())]);

    let bytes = b"value\nPrice \x80\n";
    let automatic = preview_failure("legacy.csv", bytes, ImportOptions::default());
    assert!(
        automatic.to_string().contains("Invalid UTF-8"),
        "{automatic}"
    );
    let (_root, explicit) = sample(
        "legacy.csv",
        bytes,
        ImportOptions {
            encoding: TextEncoding::Windows1252,
            ..Default::default()
        },
    );
    assert_eq!(explicit.rows[0], [Some("Price €".into())]);
    assert_eq!(explicit.encoding, "windows-1252");
    assert!(!explicit.truncated);
}

#[test]
fn a_literal_bom_after_the_encoding_marker_is_not_stripped_again() {
    let (_root, result) = sample(
        "bom.csv",
        "\u{feff}\u{feff}name\nvalue\n",
        ImportOptions::default(),
    );
    assert_eq!(result.columns, ["\u{feff}name"]);
    assert_eq!(result.rows[0], [Some("value".into())]);
}

#[test]
fn preview_distinguishes_missing_keys_and_literal_looking_json_strings() {
    let source = r#"[{"k":null},{"k":"null"},{},{"k":""}]"#;
    let (_, preview) = sample("values.json", source, ImportOptions::default());
    assert_eq!(
        preview.rows,
        [
            vec![None],
            vec![Some("null".into())],
            vec![None],
            vec![Some("".into())]
        ]
    );
    assert_eq!(
        serde_json::to_value(preview).unwrap()["missingColumns"],
        serde_json::json!({"2":[0]})
    );
    let values = r#"{"k":null}
{"k":"42"}
{"k":42}
{"k":false}
{"k":"false"}
{"k":[1]}
{"k":"[1]"}"#;
    let (_, preview) = sample("values.jsonl", values, ImportOptions::default());
    let result = serde_json::to_value(preview).unwrap();
    assert!(result.get("missingColumns").is_none());
    assert_eq!(
        result["quotedColumns"],
        serde_json::json!({"1":[0],"4":[0],"6":[0]})
    );
}

#[test]
fn json_array_preview_and_recovery_count_the_outer_array_toward_the_depth_limit() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("nested.json");
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    for depth in [94, 95, 96] {
        let nested = format!(
            "{}{}1{}{}",
            "{\"a\":".repeat(32),
            "[".repeat(depth),
            "]".repeat(depth),
            "}".repeat(32)
        );
        fs::write(&path, format!("[{nested},{{\"after\":true}}]")).unwrap();
        for recover in [false, true] {
            let options = ImportOptions {
                recover,
                ..Default::default()
            };
            let preview = preview_import(payload(&path, options.clone()));
            let result = create_project(
                &store,
                CreateProjectPayload {
                    path: path.to_string_lossy().into_owned(),
                    description: None,
                    delimiter: None,
                    restore_annotations: None,
                    import_options: Some(options),
                    preview_token: None,
                },
            );
            if depth == 94 {
                let preview = preview.unwrap();
                assert!(preview.warnings.is_empty());
                assert_eq!(preview.rows.len(), 2);
                assert_eq!(result.unwrap().meta.total_records, 2);
            } else if recover {
                let preview = preview.unwrap();
                assert!(preview.warnings[0].contains("recursion limit exceeded"));
                assert_eq!(preview.rows, [vec![Some("true".into())]]);
                let report = result.unwrap().meta.import_report.unwrap();
                assert_eq!((report.skipped_records, report.imported_records), (1, 1));
            } else {
                let error = preview.unwrap_err();
                assert!(matches!(error, AppError::InvalidImportSource(_)));
                assert!(error.to_string().contains("recursion limit exceeded"));
                assert!(result
                    .unwrap_err()
                    .to_string()
                    .contains("recursion limit exceeded"));
            }
        }
    }
}

#[test]
fn json_preview_uses_source_pointers_and_exact_number_text() {
    let (_root, result) = sample(
        "mixed.json",
        r#"[{"payload":"legacy","n":9007199254740993},{"payload":{"url":"https://example.test"},"n":1e+400}]"#,
        ImportOptions::default(),
    );
    assert_eq!(result.columns, ["payload", "n", "payload/url"]);
    assert_eq!(
        result.rows[0],
        [Some("legacy".into()), Some("9007199254740993".into()), None]
    );
    assert_eq!(
        result.rows[1][0].as_deref(),
        Some(r#"{"url":"https://example.test"}"#)
    );
    assert_eq!(result.rows[1][1].as_deref(), Some("1e+400"));
}

#[test]
fn json_preview_keeps_numeric_object_keys_separate_from_array_positions() {
    let object = r#"{"a/b":{"~":{"0":"from object"}}}"#;
    let array = r#"{"a/b":{"~":["from array"]}}"#;
    for (name, source) in [
        ("events.json", format!("[{object},{array}]")),
        ("events.jsonl", format!("{object}\n{array}")),
    ] {
        let (_root, preview) = sample(name, source, ImportOptions::default());
        assert_eq!(preview.columns, ["a~1b/~0/0", "a~1b/~0"]);
        assert_eq!(
            preview.rows,
            [
                vec![
                    Some("from object".into()),
                    Some(r#"{"0":"from object"}"#.into())
                ],
                vec![None, Some(r#"["from array"]"#.into())]
            ]
        );
    }
}

fn assert_json_schema_limit(name: &str, source: &str, expected: &str) {
    assert!(source.len() < MAX_PREVIEW_BYTES);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join(name);
    fs::write(&path, source).unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    for recover in [false, true] {
        let options = ImportOptions {
            recover,
            ..Default::default()
        };
        let preview_error = preview_import(payload(&path, options.clone()))
            .unwrap_err()
            .to_string();
        let import_error = create_project(
            &store,
            CreateProjectPayload {
                path: path.to_string_lossy().into_owned(),
                description: None,
                delimiter: None,
                import_options: Some(options),
                restore_annotations: None,
                preview_token: None,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(preview_error.contains(expected), "{name}: {preview_error}");
        assert_eq!(preview_error, import_error, "{name}, recover = {recover}");
    }
}

#[test]
fn json_preview_enforces_the_distinct_column_limit_across_sampled_records() {
    let first: serde_json::Map<String, serde_json::Value> = (0..MAX_JSON_COLUMNS - 1)
        .map(|index| (format!("key{index}"), serde_json::json!(index)))
        .collect();
    let first = serde_json::to_string(&first).unwrap();
    let second = r#"{"key0":5,"last_key":6}"#;
    let third = r#"{"overflow_key":7}"#;
    for (name, valid, invalid, record) in [
        (
            "wide.json",
            format!("[{first},{second}]"),
            format!("[{first},{second},{third}]"),
            3,
        ),
        (
            "wide.jsonl",
            format!("{first}\n\n{second}\n"),
            format!("{first}\n\n{second}\n{third}\n"),
            4,
        ),
    ] {
        let (_, preview) = sample(name, valid, ImportOptions::default());
        assert_eq!(preview.rows.len(), 2);
        assert_eq!(preview.columns.len(), 20);
        assert!(preview.truncated);
        assert!(preview.warnings.is_empty());
        assert_json_schema_limit(
            name,
            &invalid,
            &format!(
                "JSON record {record} exceeds the limit of {MAX_JSON_COLUMNS} flattened columns"
            ),
        );
    }
}

#[test]
fn json_preview_charges_escaped_paths_to_the_same_byte_limit_as_import() {
    let parent = "a~/".repeat(2_000);
    let child_fields: serde_json::Map<String, serde_json::Value> = (0..850)
        .map(|index| (format!("field{index}"), serde_json::json!(0)))
        .collect();
    let source = serde_json::json!({ (parent): child_fields }).to_string();
    assert_json_schema_limit(
        "paths.json",
        &source,
        "JSON record 1 exceeds the 8388608-byte limit for total flattened column paths",
    );
}

#[test]
fn json_sample_boundaries_are_not_parse_errors() {
    let large = "x".repeat(MAX_PREVIEW_BYTES);
    for json in [
        format!(r#"{{"a":"{large}"}}"#),
        format!(r#"[{{"a":1}},{{"a":"{large}"}}]"#),
    ] {
        let (_, result) = sample("large.json", json, ImportOptions::default());
        assert!(result.truncated);
        assert!(result.warnings.is_empty());
    }
    for json in [
        r#"{"a":"#.to_owned(),
        format!("[invalid,{large}]"),
        format!(r#"[{{"n":1.x}},"{large}"]"#),
    ] {
        let error = preview_failure("broken.json", json, ImportOptions::default());
        assert!(
            error.to_string().contains("Failed to parse JSON"),
            "{error}"
        );
    }
    let large = "x".repeat(MAX_PREVIEW_BYTES);
    let single = preview_failure(
        "recovered.json",
        r#"{"a":"#,
        ImportOptions {
            recover: true,
            ..Default::default()
        },
    );
    assert!(single.to_string().contains("Failed to parse JSON"));
    for json in [
        format!("[invalid,{large}]"),
        format!(r#"[{{"n":1.x}},"{large}"]"#),
    ] {
        let (_, result) = sample(
            "recovered.json",
            json,
            ImportOptions {
                recover: true,
                ..Default::default()
            },
        );
        assert!(result.truncated);
        assert!(!result.warnings.is_empty());
    }
}

#[test]
fn numbers_cut_by_the_sample_limit_are_truncated_and_complete_files_fail() {
    let start = r#"[{"n":1},{"n":"#;
    for number in ["-", "0.", "1e", "1E+", "1e-"] {
        let padding = " ".repeat(MAX_PREVIEW_BYTES - start.len() - number.len());
        let prefix = format!("{start}{padding}{number}");
        let (_, result) = sample(
            "split.json",
            format!("{prefix}2}}]"),
            ImportOptions::default(),
        );
        assert!(result.truncated);
        assert_eq!(result.rows, [vec![Some("1".into())]]);
        assert!(
            result.warnings.is_empty(),
            "{number}: {:?}",
            result.warnings
        );

        let error = preview_failure("broken.json", prefix, ImportOptions::default());
        assert!(
            error.to_string().contains("Failed to parse JSON"),
            "{number}: {error}"
        );
    }
}

#[test]
fn invalid_json_records_are_visible_as_warnings_and_recovery_is_explicit() {
    let bytes = "{\"name\":\"first\"}\n{\"name\":\"discarded\",\"name\":\"duplicate\"}\n{\"name\":\"last\"}\n";
    let strict = preview_failure("data.jsonl", bytes, ImportOptions::default());
    assert!(strict.to_string().contains("Duplicate JSON key"));
    let (_root, recovered) = sample(
        "data.jsonl",
        bytes,
        ImportOptions {
            recover: true,
            ..Default::default()
        },
    );
    assert_eq!(
        recovered.rows,
        [vec![Some("first".into())], vec![Some("last".into())]]
    );
    assert!(recovered
        .warnings
        .iter()
        .any(|warning| warning.contains("JSONL line 2")));

    let prefix = "[{\"name\":\"first\"},{\"name\":";
    let strict = preview_failure("incomplete.json", prefix, ImportOptions::default());
    assert!(strict.to_string().contains("Failed to parse JSON"));
    let (_root, recovered) = sample(
        "incomplete.json",
        prefix,
        ImportOptions {
            recover: true,
            ..Default::default()
        },
    );
    assert_eq!(recovered.rows, [vec![Some("first".into())]]);
    assert!(recovered.truncated);
    assert!(!recovered.warnings.is_empty());
}

#[test]
fn preview_honors_cancel_and_rejects_directories_without_creating_files() {
    let root = tempfile::tempdir().unwrap();
    assert!(preview_import(payload(root.path(), ImportOptions::default())).is_err());
    let guard = queue_job(JobKind::Load, None).unwrap();
    request_cancel(guard.id());
    let job = JobContext::with_job(guard, None);
    let error = preview_import_with_job(
        payload(
            &root.path().join("not-opened.csv"),
            ImportOptions::default(),
        ),
        &job,
    )
    .unwrap_err();
    assert_eq!(error.to_string(), "Cancelled.");
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn preview_and_import_keep_the_selected_filename_and_read_the_approved_source() {
    use trivium_engine::ops::import_preview::preview_import_from_path_with_job;
    use trivium_engine::{
        ops::projects::{create_project_from_path_with_job, CreateProjectPayload},
        store::ProjectsStore,
    };

    let root = tempfile::tempdir().unwrap();
    let selected = root.path().join("events.json");
    let source = root.path().join("source-data");
    fs::write(&source, br#"[{"id":"kept"}]"#).unwrap();
    let job = JobContext::none();
    let preview = preview_import_from_path_with_job(
        &payload(&selected, ImportOptions::default()),
        &source,
        false,
        &job,
    )
    .unwrap();
    assert_eq!(preview.rows, [vec![Some("kept".to_owned())]]);
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let project = create_project_from_path_with_job(
        &store,
        &CreateProjectPayload {
            path: selected.to_str().unwrap().into(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: None,
            preview_token: None,
        },
        &source,
        &job,
    )
    .unwrap();
    assert_eq!(
        project.meta.source_file_name.as_deref(),
        Some("events.json")
    );
    assert_eq!(project.meta.source_format.as_deref(), Some("json"));
    assert_eq!(project.meta.total_records, 1);
    assert_eq!(project.meta.columns[0].label, "id");
    assert_eq!(
        Path::new(project.meta.source_path.as_ref().unwrap()),
        source.canonicalize().unwrap()
    );
}

#[test]
fn preview_and_import_recover_matching_records_after_invalid_encoding() {
    use trivium_engine::ops::projects::{create_project, CreateProjectPayload};
    use trivium_engine::store::ProjectsStore;
    let first = "{\"v\":\"日本語\"}\n";
    let last = "{\"v\":\"last\"}";
    let mut utf8 = first.as_bytes().to_vec();
    utf8.extend_from_slice(b"{\"v\":\"\xff\"}\n");
    utf8.extend_from_slice(last.as_bytes());
    let mut utf16 = vec![0xff, 0xfe];
    for unit in first
        .encode_utf16()
        .chain([0xd800, 10])
        .chain(last.encode_utf16())
    {
        utf16.extend_from_slice(&unit.to_le_bytes());
    }
    let mut csv = "v\r日本語\r".as_bytes().to_vec();
    csv.extend_from_slice(b"\"first\rbroken\xff\"\rlast");
    for (name, bytes, bad_line) in [
        ("events.csv", csv, 3),
        ("events.jsonl", utf8, 2),
        ("events.NdJson", utf16, 2),
    ] {
        let options = ImportOptions {
            recover: true,
            ..Default::default()
        };
        let (root, preview) = sample(name, &bytes, options.clone());
        assert_eq!(
            preview.rows,
            [vec![Some("日本語".into())], vec![Some("last".into())]]
        );
        assert_eq!(preview.warnings.len(), 1);
        assert!(
            preview.warnings[0].contains(&format!("line {bad_line}")),
            "{:?}",
            preview.warnings
        );
        let store = ProjectsStore::new(root.path().join("cases")).unwrap();
        let import = create_project(
            &store,
            CreateProjectPayload {
                path: root.path().join(name).to_str().unwrap().into(),
                description: None,
                delimiter: None,
                restore_annotations: None,
                import_options: Some(options),
                preview_token: None,
            },
        )
        .unwrap();
        let imported_rows = common::rows(&store, import.meta.id);
        for (index, row) in imported_rows.iter().enumerate() {
            assert_eq!(
                common::cell_text(row, &import.meta.columns[0].id),
                preview.rows[index][0].as_deref()
            );
        }
        let report = import.meta.import_report.unwrap();
        assert_eq!(report.imported_records, preview.rows.len());
        assert_eq!(report.issues[0].source_record, Some(bad_line));
        let strict = preview_failure(name, bytes, ImportOptions::default());
        assert!(
            strict.to_string().contains(&format!("line {bad_line}")),
            "{name}: {strict}"
        );
    }
}

use crate::common;

#[test]
fn column_matching_uses_the_same_sample_without_display_rows() {
    use trivium_engine::ops::import_preview::preview_import_from_path_with_job;
    for (name, data, recover) in [
        ("plain.csv", "foo,,foo\n1,2,3\n", false),
        ("wide.csv", "a,b\n1,2\n3,4,5\n", true),
        ("events.jsonl", "{\"a\":1}\n{\"b\":2}\n", false),
        ("events.json", "[{\"a\":1},{\"b\":2}]", false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(name);
        fs::write(&path, data).unwrap();
        let request = payload(
            &path,
            ImportOptions {
                recover,
                ..Default::default()
            },
        );
        let columns =
            preview_import_from_path_with_job(&request, &path, true, &JobContext::none()).unwrap();
        assert!(columns.rows.is_empty() && columns.columns.is_empty());
        let preview = preview_import(request).unwrap();
        assert_eq!(columns.column_sources, preview.column_sources);
        assert_eq!(columns.column_schema, preview.column_schema);
    }
}

#[test]
fn complete_invalid_encodings_are_fatal_in_csv_json_and_jsonl_previews() {
    fn utf16le_with_invalid(text: &str) -> Vec<u8> {
        let mut bytes = vec![0xff, 0xfe];
        bytes.extend(text.encode_utf16().flat_map(u16::to_le_bytes));
        bytes.extend_from_slice(&0xd800u16.to_le_bytes());
        bytes.extend("x\n".encode_utf16().flat_map(u16::to_le_bytes));
        bytes
    }
    fn utf32le_with_invalid(text: &str) -> Vec<u8> {
        let mut bytes = vec![0xff, 0xfe, 0, 0];
        bytes.extend(text.chars().flat_map(|ch| (ch as u32).to_le_bytes()));
        bytes.extend_from_slice(&0x11_0000u32.to_le_bytes());
        bytes
    }
    let mut invalid_json = b"{\"value\":\"bad".to_vec();
    invalid_json.push(0xff);
    invalid_json.extend_from_slice(b"\"}");
    for (name, bytes, expected) in [
        (
            "bad.csv",
            b"value\nfirst\nsecond\xff\n".to_vec(),
            "Invalid UTF-8",
        ),
        ("bad.json", invalid_json, "Invalid utf-8 data"),
        (
            "bad.jsonl",
            b"{\"value\":\"first\"}\n{\"value\":\"\xff\"}\n".to_vec(),
            "Invalid UTF-8",
        ),
        (
            "bad16.csv",
            utf16le_with_invalid("value\n"),
            "Invalid utf-16le data",
        ),
        (
            "bad16.json",
            utf16le_with_invalid("{\"value\":\""),
            "Invalid utf-16le data",
        ),
        (
            "bad16.jsonl",
            utf16le_with_invalid("{\"value\":\"first\"}\n{\"value\":\""),
            "Invalid utf-16le data",
        ),
        (
            "bad32.csv",
            utf32le_with_invalid("value\n"),
            "Invalid utf-32le data",
        ),
        (
            "bad32.json",
            utf32le_with_invalid("{\"value\":\""),
            "Invalid utf-32le data",
        ),
        (
            "bad32.jsonl",
            utf32le_with_invalid("{\"value\":\"first\"}\n{\"value\":\""),
            "Invalid utf-32le data",
        ),
    ] {
        let error = preview_failure(name, bytes, ImportOptions::default());
        assert!(
            matches!(error, AppError::InvalidImportSource(_)),
            "{name}: {error}"
        );
        assert!(error.to_string().contains(expected), "{name}: {error}");
    }
    let mut truncated = b"value\nfirst\n".to_vec();
    truncated.extend(vec![b'x'; MAX_PREVIEW_BYTES]);
    truncated.extend_from_slice(b"\xff\n");
    let (_, preview) = sample("large.csv", truncated, ImportOptions::default());
    assert!(preview.truncated);
    assert_eq!(preview.rows, [vec![Some("first".into())]]);
}

#[test]
fn complete_jsonl_preview_rejects_all_invalid_files_beyond_the_sample_limit() {
    let mut bytes = String::new();
    for _ in 0..201 {
        bytes.push_str("not json\n");
    }
    let error = preview_failure(
        "invalid.jsonl",
        bytes,
        ImportOptions {
            recover: true,
            ..Default::default()
        },
    );
    assert!(
        error.to_string().contains("No readable JSON records"),
        "{error}"
    );
}

#[test]
fn complete_jsonl_preview_rejects_an_invalid_record_after_many_blank_lines() {
    let mut bytes = "\n".repeat(201);
    bytes.push_str("not json\n");
    let error = preview_failure(
        "leading-blank.jsonl",
        bytes,
        ImportOptions {
            recover: true,
            ..Default::default()
        },
    );
    assert!(
        error.to_string().contains("No readable JSON records"),
        "{error}"
    );
}

#[test]
fn preview_token_binds_import_to_the_previewed_snapshot_until_refreshed() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("events.csv");
    let original = b"value\nfirst\n";
    fs::write(&path, original).unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let create = |token: Option<String>| CreateProjectPayload {
        path: path.to_string_lossy().into_owned(),
        description: None,
        delimiter: None,
        restore_annotations: None,
        import_options: None,
        preview_token: token,
    };
    let first = preview_import(payload(&path, ImportOptions::default())).unwrap();
    assert!(!first.preview_token.is_empty());
    let imported = create_project(&store, create(Some(first.preview_token.clone()))).unwrap();
    assert_eq!(imported.meta.total_records, 1);

    // A same-length replacement keeping the original mtime still changes the
    // source identity/fingerprint and must be rejected until previewed again.
    let replacement = b"value\nother\n";
    assert_eq!(original.len(), replacement.len());
    let original_modified = fs::metadata(&path).unwrap().modified().unwrap();
    fs::write(&path, replacement).unwrap();
    let replacement_file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    replacement_file
        .set_times(fs::FileTimes::new().set_modified(original_modified))
        .unwrap();
    drop(replacement_file);

    let error = create_project(&store, create(Some(first.preview_token.clone()))).unwrap_err();
    assert!(matches!(error, AppError::InvalidImportSource(_)), "{error}");
    assert!(
        error.to_string().contains("changed since the preview"),
        "{error}"
    );
    assert_eq!(store.try_all().unwrap().len(), 1);
    assert_eq!(fs::read_dir(store.staging_root()).unwrap().count(), 0);

    let refreshed = preview_import(payload(&path, ImportOptions::default())).unwrap();
    assert_ne!(refreshed.preview_token, first.preview_token);
    let second = create_project(&store, create(Some(refreshed.preview_token))).unwrap();
    assert_eq!(second.meta.total_records, 1);
    assert_ne!(second.meta.source_sha256, imported.meta.source_sha256);

    // Callers that never previewed may omit the token without breaking the
    // existing import contract.
    fs::write(&path, b"value\nunbound\n").unwrap();
    let third = create_project(&store, create(None)).unwrap();
    assert_eq!(third.meta.total_records, 1);
    assert_eq!(store.try_all().unwrap().len(), 3);
}

#[test]
fn preview_token_changes_for_a_same_size_tail_edit() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("large.csv");
    let mut original = format!("value\n{}\n", "a".repeat(70_000)).into_bytes();
    fs::write(&path, &original).unwrap();
    let modified = fs::metadata(&path).unwrap().modified().unwrap();
    let first = preview_import(payload(&path, ImportOptions::default())).unwrap();

    let tail = original.len() - 2;
    original[tail] = b'b';
    fs::write(&path, &original).unwrap();
    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_times(fs::FileTimes::new().set_modified(modified))
        .unwrap();
    drop(file);

    let second = preview_import(payload(&path, ImportOptions::default())).unwrap();
    assert_ne!(first.preview_token, second.preview_token);
    assert_eq!(first.preview_token.len(), second.preview_token.len());
}

#[test]
fn preview_token_changes_for_a_same_size_middle_edit() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("large.csv");
    let mut original = format!("value\n{}\n", "a".repeat(200_000)).into_bytes();
    fs::write(&path, &original).unwrap();
    let modified = fs::metadata(&path).unwrap().modified().unwrap();
    let first = preview_import(payload(&path, ImportOptions::default())).unwrap();

    let middle = original.len() / 2;
    assert_eq!(original[middle], b'a');
    original[middle] = b'b';
    fs::write(&path, &original).unwrap();
    let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_times(fs::FileTimes::new().set_modified(modified))
        .unwrap();
    drop(file);

    let second = preview_import(payload(&path, ImportOptions::default())).unwrap();
    assert_ne!(first.preview_token, second.preview_token);
}
