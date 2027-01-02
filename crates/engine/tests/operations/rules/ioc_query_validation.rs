//! A nonempty expression without a predicate must never annotate every row.
use std::fs;
use trivium_engine::ops::rows::QueryFilters;

use trivium_engine::{
    annotation::AnnotationPatch,
    error::AppError,
    ioc::{load_ioc_entries, save_ioc_entries},
    models::IocEntry,
    ops::{
        bulk::{bulk_preview, bulk_update, BulkAnnotatePayload},
        export::{export_project, ExportProjectPayload},
        iocs::{
            export_iocs, import_iocs, save_iocs, ExportIocsPayload, ImportIocsPayload,
            SaveIocsPayload,
        },
        projects::{load_project, ProjectRequest},
        rows::{query_project_rows, QueryRowsPayload},
    },
    search::validate_search_query,
    storage::{load_flags, load_setting_bytes, project_revision, save_setting_bytes},
    store::ProjectsStore,
};
use uuid::Uuid;

use crate::common;

struct Fixture {
    root: tempfile::TempDir,
    store: ProjectsStore,
    id: Uuid,
}

impl Fixture {
    fn new() -> Self {
        Self::with_csv("command\npowershell -enc\nnotepad\ncmd\n")
    }

    fn with_csv(contents: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.csv");
        fs::write(&source, contents).unwrap();
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let id = common::import(&store, &source);
        common::annotate(
            &store,
            id,
            1,
            AnnotationPatch {
                flag: Some("safe".into()),
                memo: Some(Some("Sender: <alice@example.org>".into())),
                tags: Some(vec!["existing".into()]),
                bookmarked: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
        save_ioc_entries(&store.project_dir(&id), &[rule("notepad")], vec![].into()).unwrap();
        Self { root, store, id }
    }

    fn bulk(&self, query: &str) -> BulkAnnotatePayload {
        BulkAnnotatePayload {
            project_id: self.id,
            target: "filtered".into(),
            row_indices: None,
            spec: common::filtered(QueryFilters {
                search: Some(query.into()),
                ..Default::default()
            }),
            patch: AnnotationPatch {
                flag: Some("critical".into()),
                add_tags: vec!["ioc".into()],
                ..Default::default()
            },
        }
    }
}

fn rule(query: &str) -> IocEntry {
    IocEntry {
        flag: "critical".into(),
        tag: "review".into(),
        query: query.into(),
        pending_apply: false,
        cell: None,
    }
}

#[test]
fn search_validation_distinguishes_blank_input_from_empty_or_incomplete_expressions() {
    for query in [
        "",
        " \t\n",
        "\u{feff}",
        " \u{feff}\u{85} ",
        "powershell",
        "command:powershell|notepad",
        "one|||two",
        "one | -two",
        "command:\"powershell -enc\"",
        "-\"powershell -enc\"",
        "command:notepad|-\"powershell -enc\"",
        "\"|\"",
        "\"||\"",
        "\" \"",
        "command:\" \"",
        "\"-\"",
        "\"host:\"",
        "-",
        "OR",
        "one \"\" two",
        "\"unterminated phrase",
    ] {
        assert!(validate_search_query(query).is_ok(), "{query:?}");
    }
    for query in [
        "|",
        "||",
        "\"\"",
        "| || \"\"",
        "command:",
        "-command:",
        "command:\"\"",
        "-\"\"",
        "one -\"\"",
        "command: -\"powershell -enc\"",
        "|powershell",
        "powershell|",
        "@tag:%GG",
    ] {
        assert!(validate_search_query(query).is_err(), "{query:?}");
    }
}

#[test]
fn invalid_ioc_queries_cannot_replace_saved_rules_or_mutate_annotations() {
    let f = Fixture::new();
    let dir = f.store.project_dir(&f.id);
    let saved = load_setting_bytes(&dir, "iocs").unwrap().unwrap();
    let flags = serde_json::to_value(load_flags(&f.store.database_path(&f.id)).unwrap()).unwrap();
    let revision = project_revision(&dir).unwrap();
    for query in [
        "|",
        "||",
        "\"\"",
        r#"command:"" "powershell""#,
        r#"-command:"" "notepad""#,
        "command:",
        "-command:",
        "powershell|",
        "|powershell",
    ] {
        let error = save_iocs(
            &f.store,
            SaveIocsPayload {
                project_id: f.id,
                expected: load_ioc_entries(&f.store.project_dir(&f.id))
                    .unwrap()
                    .into(),
                entries: vec![rule("notepad"), rule(query)],
            },
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("IOC rule 2") && error.contains("Invalid search query"),
            "{error}"
        );

        let source = f.root.path().join("rules.csv");
        {
            let mut writer = csv::Writer::from_path(&source).unwrap();
            writer
                .write_record(["flag", "tag", "query", "column", "value"])
                .unwrap();
            writer
                .write_record(["safe", "multi\nline", "notepad", "", ""])
                .unwrap();
            writer
                .write_record(["critical", "invalid", query, "", ""])
                .unwrap();
            writer.flush().unwrap();
        }
        let error = import_iocs(
            &f.store,
            ImportIocsPayload {
                project_id: f.id,
                expected: load_ioc_entries(&f.store.project_dir(&f.id))
                    .unwrap()
                    .into(),
                path: source.to_string_lossy().into(),
            },
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("IOC CSV line 4") && error.contains("Invalid search query"),
            "{error}"
        );
        assert_eq!(load_setting_bytes(&dir, "iocs").unwrap().unwrap(), saved);
        assert_eq!(load_ioc_entries(&dir).unwrap()[0].query, "notepad");

        let error = bulk_preview(&f.store, f.bulk(query))
            .unwrap_err()
            .to_string();
        assert!(error.contains("Invalid search query"), "{error}");
        // Even with a real earlier preview token, syntax must fail before a
        // transaction can resolve a new all-row target or write annotations.
        let preview = bulk_preview(&f.store, f.bulk("notepad")).unwrap();
        let apply = f.bulk(query).with_preview(preview.preview_token);
        let error = bulk_update(&f.store, apply).unwrap_err().to_string();
        assert!(error.contains("Invalid search query"), "{error}");
        assert_eq!(
            serde_json::to_value(load_flags(&f.store.database_path(&f.id)).unwrap()).unwrap(),
            flags
        );
        assert_eq!(project_revision(&dir).unwrap(), revision);
    }
}

#[test]
fn ioc_query_size_checks_use_the_final_column_names() {
    const LIMIT: usize = 64 * 1024;
    let f = Fixture::with_csv("message_field,x\nnotepad,ok\ncmd,ok\n");
    let dir = f.store.project_dir(&f.id);
    let saved = load_setting_bytes(&dir, "iocs").unwrap().unwrap();
    let expected = load_ioc_entries(&dir).unwrap();
    let query = format!("x:{}", "a".repeat(LIMIT - 2));
    let error = save_iocs(
        &f.store,
        SaveIocsPayload {
            project_id: f.id,
            expected: expected.clone().into(),
            entries: vec![rule(&query)],
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("64 KiB"), "{error}");
    assert_eq!(load_setting_bytes(&dir, "iocs").unwrap().unwrap(), saved);

    let source = f.root.path().join("rules.csv");
    fs::write(
        &source,
        format!("flag,tag,query,column,value\ncritical,review,{query},,\n"),
    )
    .unwrap();
    let error = import_iocs(
        &f.store,
        ImportIocsPayload {
            project_id: f.id,
            expected: expected.into(),
            path: source.to_string_lossy().into(),
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("64 KiB"), "{error}");
    assert_eq!(load_setting_bytes(&dir, "iocs").unwrap().unwrap(), saved);

    // Expanding c000001 adds six bytes, then replacing c000002 removes six.
    let prefix = "c000001:ok c000002:";
    let value = "a".repeat(LIMIT - prefix.len());
    let destination = f.root.path().join("portable.csv");
    let export = |query: &str, allow_overwrite| {
        export_iocs(
            &f.store,
            ExportIocsPayload {
                project_id: f.id,
                entries: Some(vec![rule(query)]),
                destination: destination.to_string_lossy().into(),
                allow_overwrite,
            },
        )
    };
    export(&format!("{prefix}{value}"), false).unwrap();
    let (_, rows) = common::read_csv(&destination);
    assert_eq!(rows[0][2], format!("message_field:ok x:{value}"));

    let original = fs::read(&destination).unwrap();
    let error = export(&query, true).unwrap_err();
    assert!(error.to_string().contains("64 KiB"), "{error}");
    assert_eq!(fs::read(&destination).unwrap(), original);
}

#[test]
fn unknown_and_ambiguous_ioc_scopes_fail_before_saving_or_exporting() {
    let f = Fixture::with_csv(
        "command,Host Name,line,line\nnotepad,alpha,left,right\ncmd,beta,left,right\n",
    );
    let dir = f.store.project_dir(&f.id);
    let saved = load_setting_bytes(&dir, "iocs").unwrap().unwrap();
    let flags = serde_json::to_value(load_flags(&f.store.database_path(&f.id)).unwrap()).unwrap();
    let revision = project_revision(&dir).unwrap();
    let destination = f.root.path().join("existing-iocs.csv");
    fs::write(&destination, "existing output").unwrap();
    let mut valid = rule(r#""Host Name":alpha|beta @tag:review :notepad "hostname:literal""#);
    valid.tag = "z-valid".into();
    for (query, expected) in [
        ("hostname:alpha", "unknown query column \"hostname\""),
        (
            "command:notepad|-line:left",
            "Ambiguous search column: line",
        ),
    ] {
        let mut invalid = rule(query);
        invalid.tag = "a-invalid".into();
        let entries = vec![valid.clone(), invalid];
        for error in [
            save_iocs(
                &f.store,
                SaveIocsPayload {
                    project_id: f.id,
                    expected: load_ioc_entries(&f.store.project_dir(&f.id))
                        .unwrap()
                        .into(),
                    entries: entries.clone(),
                },
            )
            .unwrap_err(),
            export_iocs(
                &f.store,
                ExportIocsPayload {
                    project_id: f.id,
                    entries: Some(entries),
                    destination: destination.to_string_lossy().into(),
                    allow_overwrite: true,
                },
            )
            .unwrap_err(),
        ] {
            assert!(matches!(&error, AppError::InvalidIocRules(_)), "{error}");
            let error = error.to_string();
            assert!(
                error.starts_with("IOC rule 2:") && error.contains(expected),
                "{error}"
            );
        }
        assert_eq!(fs::read_to_string(&destination).unwrap(), "existing output");
        assert_eq!(load_setting_bytes(&dir, "iocs").unwrap().unwrap(), saved);
        assert_eq!(
            serde_json::to_value(load_flags(&f.store.database_path(&f.id)).unwrap()).unwrap(),
            flags
        );
        assert_eq!(project_revision(&dir).unwrap(), revision);
    }

    let entries = vec![rule("C000003:left"), valid.clone()];
    save_iocs(
        &f.store,
        SaveIocsPayload {
            project_id: f.id,
            expected: load_ioc_entries(&f.store.project_dir(&f.id))
                .unwrap()
                .into(),
            entries,
        },
    )
    .unwrap();
    assert_eq!(
        load_ioc_entries(&dir).unwrap().last().unwrap().query,
        valid.query
    );
    export_iocs(
        &f.store,
        ExportIocsPayload {
            project_id: f.id,
            entries: Some(vec![valid.clone()]),
            destination: destination.to_string_lossy().into(),
            allow_overwrite: true,
        },
    )
    .unwrap();
    let entries = import_iocs(
        &f.store,
        ImportIocsPayload {
            project_id: f.id,
            expected: load_ioc_entries(&f.store.project_dir(&f.id))
                .unwrap()
                .into(),
            path: destination.to_string_lossy().into(),
        },
    )
    .unwrap();
    assert_eq!(entries[0].query, valid.query);
}

#[test]
fn corrupt_queries_remain_editable_without_applying_or_blocking_case_load() {
    let f = Fixture::new();
    let dir = f.store.project_dir(&f.id);
    let invalid_queries = ["|", "||", "\"\"", "hostname:alpha"];
    let rules: Vec<_> = invalid_queries.into_iter().map(rule).collect();
    let saved = serde_json::to_vec(&rules).unwrap();
    save_setting_bytes(&dir, "iocs", &saved).unwrap();
    let flags = serde_json::to_value(load_flags(&f.store.database_path(&f.id)).unwrap()).unwrap();
    let loaded = load_project(&f.store, ProjectRequest { project_id: f.id }).unwrap();
    assert_eq!(
        loaded
            .iocs
            .iter()
            .map(|entry| entry.query.as_str())
            .collect::<Vec<_>>(),
        invalid_queries
    );
    assert_eq!(loaded.project.meta.flagged_records, 1);
    assert_eq!(
        common::rows(&f.store, f.id)
            .iter()
            .map(|row| row.flag.as_str())
            .collect::<Vec<_>>(),
        ["", "safe", ""]
    );
    assert!(save_iocs(
        &f.store,
        SaveIocsPayload {
            project_id: f.id,
            expected: load_ioc_entries(&f.store.project_dir(&f.id))
                .unwrap()
                .into(),
            entries: loaded.iocs
        }
    )
    .is_err());
    assert_eq!(load_setting_bytes(&dir, "iocs").unwrap().unwrap(), saved);
    assert_eq!(
        serde_json::to_value(load_flags(&f.store.database_path(&f.id)).unwrap()).unwrap(),
        flags
    );
}

#[test]
fn persisted_queries_and_exports_reject_nonempty_empty_filters_while_blank_search_keeps_all_rows() {
    let f = Fixture::new();
    for search in [None, Some(""), Some(" \t ")] {
        let response = common::query(
            &f.store,
            f.id,
            common::filtered(QueryFilters {
                search: search.map(str::to_string),
                ..Default::default()
            }),
        );
        assert_eq!(response.total_filtered_rows, 3);
    }
    for (query, expected) in [
        ("\" \"", vec![0]),
        ("command:\" \"", vec![0]),
        ("\"|\"", vec![]),
        ("\"||\"", vec![]),
    ] {
        let response = common::query(
            &f.store,
            f.id,
            common::filtered(QueryFilters {
                search: Some(query.into()),
                ..Default::default()
            }),
        );
        assert_eq!(
            response
                .rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            expected,
            "{query}"
        );
    }
    for query in ["|", "||", "\"\""] {
        let spec = common::filtered(QueryFilters {
            search: Some(query.into()),
            ..Default::default()
        });
        let error = query_project_rows(
            &f.store,
            QueryRowsPayload {
                project_id: f.id,
                spec: spec.clone(),
                offset: None,
                limit: None,
            },
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("Invalid search query"), "{error}");
        let destination = f.root.path().join("export.csv");
        fs::write(&destination, "existing output").unwrap();
        assert!(export_project(
            &f.store,
            ExportProjectPayload {
                project_id: f.id,
                destination: destination.to_string_lossy().into(),
                scope: Some("filtered".into()),
                spec,
                columns: None,
                row_indices: None,
                include_annotations: Some(true),
                allow_overwrite: true,
            }
        )
        .is_err());
        assert_eq!(fs::read_to_string(destination).unwrap(), "existing output");
    }
}
