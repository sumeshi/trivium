use std::{fs, path::Path};
use trivium_engine::annotation::AnnotationPatch;

use serde_json::Value;
use trivium_engine::{
    error::AppError,
    ioc::{load_ioc_entries, read_ioc_csv},
    models::{ExpectedIocs, IocCellMatch, IocEntry},
    ops::{
        flags::{update_annotation, UpdateAnnotationPayload},
        iocs::{
            export_iocs, import_iocs, save_iocs, ExportIocsPayload, ImportIocsPayload,
            SaveIocsPayload,
        },
        projects::create_project,
    },
    storage::{load_flags, load_setting_bytes, project_revision, save_setting_bytes},
    store::ProjectsStore,
};
use uuid::Uuid;

fn query_rule(tag: &str) -> IocEntry {
    IocEntry {
        flag: "critical".into(),
        tag: tag.into(),
        query: "powershell".into(),
        pending_apply: false,
        cell: None,
    }
}

fn cell_rule(tag: &str, column: &str, value: &str) -> IocEntry {
    IocEntry {
        flag: "suspicious".into(),
        tag: tag.into(),
        query: String::new(),
        pending_apply: false,
        cell: Some(IocCellMatch {
            kind: None,
            column: column.into(),
            value: value.into(),
        }),
    }
}

struct Fixture {
    root: tempfile::TempDir,
    store: ProjectsStore,
    id: Uuid,
    column: String,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.csv");
        let mut writer = csv::Writer::from_path(&source).unwrap();
        writer.write_record(["message"]).unwrap();
        for value in ["alpha|beta", "", "powershell"] {
            writer.write_record([value]).unwrap();
        }
        writer.flush().unwrap();
        drop(writer);
        let store = ProjectsStore::new(root.path().join("workspace")).unwrap();
        let meta = create_project(&store, crate::common::import_payload(&source))
            .unwrap()
            .meta;
        let column = meta
            .columns
            .iter()
            .find(|column| column.source == "message")
            .unwrap()
            .id
            .clone();
        update_annotation(
            &store,
            UpdateAnnotationPayload {
                project_id: meta.id,
                row_index: 2,
                patch: AnnotationPatch {
                    flag: Some("safe".into()),
                    memo: Some(Some("manual note".into())),
                    tags: Some(vec!["human".into()]),
                    bookmarked: Some(true),
                    ..Default::default()
                },
            },
        )
        .unwrap();
        let fixture = Self {
            root,
            store,
            id: meta.id,
            column,
        };
        fixture.save(vec![query_rule("original")]).unwrap();
        fixture
    }

    fn save(&self, entries: Vec<IocEntry>) -> Result<(), AppError> {
        save_iocs(
            &self.store,
            SaveIocsPayload {
                project_id: self.id,
                expected: trivium_engine::ioc::load_ioc_entries(&self.store.project_dir(&self.id))
                    .unwrap()
                    .into(),
                entries,
            },
        )
    }

    fn import(&self, path: &Path) -> Result<Vec<IocEntry>, AppError> {
        import_iocs(
            &self.store,
            ImportIocsPayload {
                project_id: self.id,
                expected: trivium_engine::ioc::load_ioc_entries(&self.store.project_dir(&self.id))
                    .unwrap()
                    .into(),
                path: path.to_string_lossy().into(),
            },
        )
    }

    fn export(&self, path: &Path, entries: Option<Vec<IocEntry>>) -> Result<(), AppError> {
        export_iocs(
            &self.store,
            ExportIocsPayload {
                project_id: self.id,
                destination: path.to_string_lossy().into(),
                entries,
                allow_overwrite: true,
            },
        )
    }

    fn rules_bytes(&self) -> Vec<u8> {
        load_setting_bytes(&self.store.project_dir(&self.id), "iocs")
            .unwrap()
            .unwrap()
    }

    fn annotations(&self) -> (Value, u64) {
        (
            serde_json::to_value(load_flags(&self.store.database_path(&self.id)).unwrap()).unwrap(),
            project_revision(&self.store.project_dir(&self.id)).unwrap(),
        )
    }
}

fn write_csv(path: &Path, headers: &[&str], rows: Vec<Vec<String>>) {
    let mut writer = csv::Writer::from_path(path).unwrap();
    writer.write_record(headers).unwrap();
    for row in rows {
        writer.write_record(row).unwrap();
    }
    writer.flush().unwrap();
}

fn cell_csv_row(entry: &IocEntry) -> Vec<String> {
    let cell = entry.cell.as_ref().unwrap();
    vec![
        entry.flag.clone(),
        entry.tag.clone(),
        entry.query.clone(),
        cell.column.clone(),
        cell.value.clone(),
    ]
}

#[test]
fn query_rules_export_and_import_with_the_current_five_column_header() {
    let f = Fixture::new();
    let before = f.annotations();
    let path = f.root.path().join("queries.csv");
    write_csv(
        &path,
        &["flag", "tag", "query", "column", "value"],
        vec![vec![
            "critical".into(),
            "\u{85}query\u{feff}".into(),
            "\u{feff} powershell \u{85}".into(),
            String::new(),
            String::new(),
        ]],
    );
    let imported = f.import(&path).unwrap();
    assert_eq!(imported.len(), 1);
    assert!(imported[0].cell.is_none());
    assert_eq!(imported[0].query, "powershell");
    assert!(imported[0].pending_apply);
    assert_eq!(
        serde_json::to_value(&imported[0]).unwrap()["pendingApply"],
        true
    );
    let project_dir = f.store.project_dir(&f.id);
    assert_eq!(load_ioc_entries(&project_dir).unwrap(), imported);
    f.save(imported.clone()).unwrap();
    assert_eq!(load_ioc_entries(&project_dir).unwrap(), imported);
    let output = f.root.path().join("query-export.csv");
    f.export(&output, None).unwrap();
    let mut csv = csv::Reader::from_path(&output).unwrap();
    assert_eq!(
        csv.headers().unwrap(),
        &csv::StringRecord::from(vec!["flag", "tag", "query", "column", "value"])
    );
    let csv_entries = read_ioc_csv(&output).unwrap();
    assert_eq!(
        csv_entries,
        [IocEntry {
            pending_apply: false,
            ..imported[0].clone()
        }]
    );
    assert!(serde_json::to_value(&csv_entries[0])
        .unwrap()
        .get("pendingApply")
        .is_none());
    assert_eq!(f.annotations(), before);
}

#[test]
fn cell_literals_survive_saved_rules_and_mixed_csv_roundtrips_without_auto_annotation() {
    let f = Fixture::new();
    let before = f.annotations();
    let entries = vec![
        query_rule("00-query"),
        cell_rule("01-empty", &f.column, ""),
        cell_rule("02-spaces", &f.column, " \t "),
        cell_rule(
            "03-literal",
            &f.column,
            "alpha|beta @tag:* <alice@example.org>, C:\\Windows\\System32\\cmd.exe \"quoted\"\r\n日本語  ",
        ),
    ];
    f.save(entries.clone()).unwrap();
    let expected = serde_json::to_value(&entries).unwrap();
    assert_eq!(
        serde_json::to_value(load_ioc_entries(&f.store.project_dir(&f.id)).unwrap()).unwrap(),
        expected
    );
    let output = f.root.path().join("mixed.csv");
    f.export(&output, None).unwrap();
    let mut csv = csv::Reader::from_path(&output).unwrap();
    assert_eq!(
        csv.headers().unwrap(),
        &csv::StringRecord::from(vec!["flag", "tag", "query", "column", "value"])
    );
    let mut csv_entries = entries.clone();
    for entry in &mut csv_entries {
        if let Some(cell) = &mut entry.cell {
            cell.column = "message".into();
        }
    }
    assert_eq!(
        serde_json::to_value(read_ioc_csv(&output).unwrap()).unwrap(),
        serde_json::to_value(csv_entries).unwrap()
    );
    let mut imported_entries = entries;
    for entry in &mut imported_entries {
        entry.pending_apply = true;
    }
    assert_eq!(f.import(&output).unwrap(), imported_entries);

    assert_eq!(
        f.annotations(),
        before,
        "definitions must not apply flags, notes, tags, bookmarks, or annotation revisions"
    );
    let meta = f.store.try_find(&f.id).unwrap().unwrap();
    assert_eq!(meta.flagged_records, 1);
}

#[test]
fn invalid_cell_definitions_preserve_saved_rules_annotations_and_existing_output() {
    let f = Fixture::new();
    let saved = f.rules_bytes();
    let annotations = f.annotations();
    let output = f.root.path().join("existing.csv");
    let source = f.root.path().join("invalid.csv");
    fs::write(&output, b"existing export\n").unwrap();
    let mut ambiguous = cell_rule("both", &f.column, "literal");
    ambiguous.query = "powershell".into();
    for invalid in [
        cell_rule("missing", "not-a-project-column", "literal"),
        cell_rule("blank", " \t ", "literal"),
        ambiguous,
    ] {
        assert!(f.save(vec![query_rule("valid"), invalid.clone()]).is_err());
        assert_eq!(f.rules_bytes(), saved);
        assert!(f.export(&output, Some(vec![invalid.clone()])).is_err());
        assert_eq!(fs::read(&output).unwrap(), b"existing export\n");
        write_csv(
            &source,
            &["flag", "tag", "query", "column", "value"],
            vec![cell_csv_row(&invalid)],
        );
        assert!(f.import(&source).is_err());
        assert_eq!(f.rules_bytes(), saved);
        assert_eq!(f.annotations(), annotations);
    }
}

#[test]
fn noncanonical_csv_headers_do_not_replace_saved_rules() {
    let f = Fixture::new();
    let saved = f.rules_bytes();
    let source = f.root.path().join("invalid-headers.csv");
    for headers in [
        vec!["flag", "tag", "query"],
        vec!["severity", "label", "value"],
        vec!["flag", "tag", "query", "column"],
        vec!["flag", "tag", "query", "value"],
        vec!["flag", "tag", "query", "column", "COLUMN", "value"],
        vec!["flag", "tag", "query", "value", "column"],
        vec!["flag", "tag", "query", " COLUMN ", "value"],
        vec!["severity", "label", "query", "column", "value"],
    ] {
        let mut row = vec!["critical".into(), "valid-query".into(), "powershell".into()];
        row.resize(headers.len(), String::new());
        write_csv(&source, &headers, vec![row]);
        assert!(f.import(&source).is_err(), "{headers:?}");
        assert_eq!(f.rules_bytes(), saved);
    }
    for query in ["", " ", "\u{feff}", "\u{85}\u{feff} "] {
        write_csv(
            &source,
            &["flag", "tag", "query", "column", "value"],
            vec![vec![
                "critical".into(),
                "blank-cell".into(),
                query.into(),
                String::new(),
                String::new(),
            ]],
        );
        assert!(f.import(&source).is_err(), "blank query {query:?}");
        assert_eq!(f.rules_bytes(), saved);
    }
}

#[test]
fn unreadable_saved_ioc_rules_do_not_block_project_load_and_can_be_replaced() {
    let f = Fixture::new();
    let dir = f.store.project_dir(&f.id);
    let request = || trivium_engine::ops::projects::ProjectRequest { project_id: f.id };
    save_setting_bytes(&dir, "iocs", b"{not json").unwrap();

    let loaded = trivium_engine::ops::projects::load_project(&f.store, request()).unwrap();
    assert!(loaded.iocs.is_empty());
    let error = loaded.ioc_error.unwrap();
    assert!(error.message.contains("Import or save new rules"));
    let save = |expected| {
        save_iocs(
            &f.store,
            SaveIocsPayload {
                project_id: f.id,
                expected,
                entries: vec![query_rule("recovered-save")],
            },
        )
    };
    assert!(save(ExpectedIocs::Rules(vec![])).is_err());
    assert_eq!(f.rules_bytes(), b"{not json");
    save_setting_bytes(&dir, "iocs", b"another broken value").unwrap();
    assert!(save(ExpectedIocs::Unreadable(error.revision)).is_err());
    assert_eq!(f.rules_bytes(), b"another broken value");
    let revision = || {
        trivium_engine::ops::projects::load_project(&f.store, request())
            .unwrap()
            .ioc_error
            .unwrap()
            .revision
    };
    save(ExpectedIocs::Unreadable(revision())).unwrap();
    let loaded = trivium_engine::ops::projects::load_project(&f.store, request()).unwrap();
    assert_eq!(loaded.iocs.len(), 1);
    assert!(loaded.ioc_error.is_none());

    save_setting_bytes(&dir, "iocs", b"not even json").unwrap();
    let source = f.root.path().join("recovery.csv");
    std::fs::write(
        &source,
        "flag,tag,query,column,value\nsafe,recovered-import,beta,,\n",
    )
    .unwrap();
    let imported = import_iocs(
        &f.store,
        ImportIocsPayload {
            project_id: f.id,
            expected: ExpectedIocs::Unreadable(revision()),
            path: source.to_string_lossy().into(),
        },
    )
    .unwrap();
    assert_eq!(imported.len(), 1);
    let loaded = trivium_engine::ops::projects::load_project(&f.store, request()).unwrap();
    assert_eq!(loaded.iocs.len(), 1);
    assert!(loaded.ioc_error.is_none());
}

#[test]
fn empty_ioc_sets_require_explicit_deletion_and_cannot_replace_csv_files() {
    let f = Fixture::new();
    let path = f.root.path().join("rules.csv");
    let before = f.rules_bytes();
    fs::write(&path, "flag,tag,query,column,value\n").unwrap();
    let error = f.import(&path).unwrap_err();
    assert!(error.to_string().contains("no rules"), "{error}");
    assert_eq!(f.rules_bytes(), before);

    f.export(&path, None).unwrap();
    let original = fs::read(&path).unwrap();
    f.save(vec![]).unwrap();
    assert!(load_ioc_entries(&f.store.project_dir(&f.id))
        .unwrap()
        .is_empty());
    let error = f.export(&path, None).unwrap_err();
    assert!(error.to_string().contains("no rules"), "{error}");
    assert_eq!(fs::read(&path).unwrap(), original);
}

#[test]
fn unrecognized_cell_headers_do_not_silently_erase_saved_rules() {
    let f = Fixture::new();
    let before = f.rules_bytes();
    let annotations = f.annotations();
    let source = f.root.path().join("misspelled-cell-headers.csv");
    // A blank query must not erase rules; a valid query must not silently
    // discard the unrecognized literal criteria and become broader.
    for query in ["", "powershell"] {
        write_csv(
            &source,
            &["flag", "tag", "query", "colum", "valeu"],
            vec![vec![
                "critical".into(),
                "review".into(),
                query.into(),
                "message".into(),
                "powershell".into(),
            ]],
        );
        let error = f.import(&source).unwrap_err().to_string();
        assert!(
            error.contains("column 4") && error.contains("\"column\""),
            "{error}"
        );
        assert_eq!(f.rules_bytes(), before);
        assert_eq!(f.annotations(), annotations);
    }
}

#[test]
fn missing_csv_columns_do_not_silently_erase_saved_rules() {
    let f = Fixture::new();
    let before = f.rules_bytes();
    let annotations = f.annotations();
    let source = f.root.path().join("incomplete-query-headers.csv");
    for headers in [vec!["flag"], vec!["flag", "tag"]] {
        let mut row = vec!["critical".into()];
        row.resize(headers.len(), "review".into());
        write_csv(&source, &headers, vec![row]);
        let error = f.import(&source).unwrap_err().to_string();
        assert!(error.contains("flag,tag,query,column,value"), "{error}");
        assert_eq!(f.rules_bytes(), before);
        assert_eq!(f.annotations(), annotations);
    }
}

#[test]
fn cell_value_budget_counts_utf8_bytes_and_preserves_the_last_valid_rules() {
    let f = Fixture::new();
    let allowed = format!("{}a", "界".repeat(21_845));
    assert_eq!(allowed.len(), 65_536);
    f.save(vec![cell_rule("boundary", &f.column, &allowed)])
        .unwrap();
    assert_eq!(
        load_ioc_entries(&f.store.project_dir(&f.id)).unwrap()[0]
            .cell
            .as_ref()
            .unwrap()
            .value,
        allowed
    );
    let saved = f.rules_bytes();
    let invalid = cell_rule("over-budget", &f.column, &"界".repeat(21_846));
    assert!(f.save(vec![invalid.clone()]).is_err());
    let source = f.root.path().join("oversized.csv");
    write_csv(
        &source,
        &["flag", "tag", "query", "column", "value"],
        vec![cell_csv_row(&invalid)],
    );
    assert!(f.import(&source).is_err());
    let output = f.root.path().join("existing.csv");
    fs::write(&output, b"existing export\n").unwrap();
    assert!(f.export(&output, Some(vec![invalid])).is_err());
    assert_eq!(fs::read(&output).unwrap(), b"existing export\n");
    assert_eq!(f.rules_bytes(), saved);
}
