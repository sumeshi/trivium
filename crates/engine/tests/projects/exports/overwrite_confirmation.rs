//! Every existing output requires explicit overwrite consent; managed storage
//! and source evidence are protected.

use std::{fs, path::Path};
use trivium_engine::{
    error::AppError,
    models::IocEntry,
    ops::{
        diff::{diff_projects, DiffProjectsPayload},
        export::{export_project, ExportProjectPayload},
        iocs::{export_iocs, ExportIocsPayload},
        preset::{save_preset, SavePresetPayload},
        rows::QuerySpec,
    },
    store::ProjectsStore,
};
use uuid::Uuid;

fn create(store: &ProjectsStore, path: &Path) -> Uuid {
    fs::write(path, "id,message\n0,original source\n").unwrap();
    crate::common::import(store, path)
}

fn output(
    kind: &str,
    store: &ProjectsStore,
    first: Uuid,
    second: Uuid,
    destination: &Path,
    allow_overwrite: bool,
) -> Result<(), AppError> {
    let destination = destination.to_string_lossy().into_owned();
    match kind {
        "CSV" => export_project(
            store,
            ExportProjectPayload {
                project_id: first,
                destination,
                allow_overwrite,
                scope: None,
                spec: QuerySpec::default(),
                columns: None,
                row_indices: None,
                include_annotations: None,
            },
        )
        .map(|_| ()),
        "IOC" => export_iocs(
            store,
            ExportIocsPayload {
                project_id: first,
                entries: Some(vec![IocEntry {
                    flag: "safe".into(),
                    tag: "review".into(),
                    query: "original".into(),
                    cell: None,
                    pending_apply: false,
                }]),
                destination,
                allow_overwrite,
            },
        ),
        "Preset" => save_preset(
            store,
            SavePresetPayload {
                patterns: Vec::new(),
                project_id: first,
                name: None,
                condition: None,
                filters: None,
                hidden_columns: Vec::new(),
                sort_key: None,
                sort_direction: None,
                column_order: None,
                column_widths: None,
                destination,
                allow_overwrite,
            },
        ),
        "Diff" => diff_projects(
            store,
            DiffProjectsPayload {
                project_id_a: first,
                project_id_b: second,
                key_columns: vec!["c000001".into()],
                destination: Some(destination),
                allow_overwrite,
            },
        )
        .map(|_| ()),
        _ => unreachable!(),
    }
}

#[test]
fn every_output_confirms_existing_files_and_honors_explicit_consent() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    let first_source = root.path().join("a.csv");
    let second_source = root.path().join("b.csv");
    let third_source = root.path().join("c.csv");
    let first = create(&store, &first_source);
    let second = create(&store, &second_source);
    create(&store, &third_source);
    for kind in ["CSV", "IOC", "Preset", "Diff"] {
        let destination = root.path().join(format!("existing-{kind}.out"));
        fs::write(&destination, b"previous output").unwrap();
        let error = output(kind, &store, first, second, &destination, false).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("Overwrite confirmation required:"),
            "{kind}: {error}"
        );
        assert!(error
            .to_string()
            .contains(destination.to_string_lossy().as_ref()));
        assert_eq!(fs::read(&destination).unwrap(), b"previous output");
        output(kind, &store, first, second, &destination, true).unwrap();
        assert_ne!(
            fs::read(&destination).unwrap(),
            b"previous output",
            "{kind}"
        );

        let fresh = root.path().join(format!("new-{kind}.out"));
        output(kind, &store, first, second, &fresh, false).unwrap();
        assert!(fresh.is_file(), "new output needs no overwrite consent");

        let managed = store.project_dir(&first).join("data.parquet");
        let before = fs::read(&managed).unwrap();
        let error = output(kind, &store, first, second, &managed, true).unwrap_err();
        assert!(
            error.to_string().contains("managed case storage"),
            "{kind}: {error}"
        );
        assert_eq!(fs::read(&managed).unwrap(), before);
    }
}

#[test]
fn source_evidence_is_never_replaced_even_with_consent() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    let first_source = root.path().join("a.csv");
    let second_source = root.path().join("b.csv");
    let third_source = root.path().join("c.csv");
    let first = create(&store, &first_source);
    let second = create(&store, &second_source);
    create(&store, &third_source);
    for kind in ["CSV", "IOC", "Preset", "Diff"] {
        for source in [&first_source, &third_source] {
            let before = fs::read(source).unwrap();
            for consent in [false, true] {
                let error = output(kind, &store, first, second, source, consent).unwrap_err();
                assert!(
                    error.to_string().contains("original evidence file"),
                    "{kind}: {error}"
                );
                assert_eq!(fs::read(source).unwrap(), before, "{kind}");
            }
        }
    }
}

#[test]
fn locked_case_blocks_overwrites_but_not_new_files() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    let original = root.path().join("original.csv");
    let first = create(&store, &original);
    let second = create(&store, &root.path().join("other.csv"));
    let before = fs::read(&original).unwrap();
    let fresh = root.path().join("new.csv");
    let db = rusqlite::Connection::open(store.database_path(&first)).unwrap();
    db.execute_batch("PRAGMA locking_mode=EXCLUSIVE; BEGIN EXCLUSIVE;")
        .unwrap();

    output("CSV", &store, second, first, &fresh, true).unwrap();
    let error = output("CSV", &store, second, first, &original, true).unwrap_err();
    assert!(matches!(error, AppError::InvalidInput(_)), "{error}");
    assert_eq!(fs::read(&original).unwrap(), before);

    drop(db);
    output("CSV", &store, second, first, &fresh, true).unwrap();
    assert!(output("CSV", &store, second, first, &original, true).is_err());
}

#[test]
fn source_evidence_remains_protected_when_case_metadata_id_is_mismatched() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    let first_source = root.path().join("a.csv");
    let second_source = root.path().join("b.csv");
    let first = create(&store, &first_source);
    let second = create(&store, &second_source);
    let db = rusqlite::Connection::open(store.database_path(&first)).unwrap();
    db.execute(
        "UPDATE project_state SET metadata=json_set(metadata,'$.id',?1) WHERE singleton=1",
        [Uuid::new_v4().to_string()],
    )
    .unwrap();
    drop(db);

    let before = fs::read(&first_source).unwrap();
    let error = output("CSV", &store, second, first, &first_source, true).unwrap_err();
    assert!(
        error.to_string().contains("original evidence file"),
        "{error}"
    );
    assert_eq!(fs::read(&first_source).unwrap(), before);
}

#[test]
fn source_evidence_remains_protected_when_case_schema_is_unreadable() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    let first_source = root.path().join("a.csv");
    let second_source = root.path().join("b.csv");
    let first = create(&store, &first_source);
    let second = create(&store, &second_source);

    for version in [2, 0] {
        let db = rusqlite::Connection::open(store.database_path(&first)).unwrap();
        db.pragma_update(None, "user_version", version).unwrap();
        drop(db);
        let before = fs::read(&first_source).unwrap();
        let error = output("CSV", &store, second, first, &first_source, true).unwrap_err();
        assert!(
            error.to_string().contains("original evidence file"),
            "schema version {version}: {error}"
        );
        assert_eq!(fs::read(&first_source).unwrap(), before);
    }
}

#[cfg(unix)]
#[test]
fn managed_export_guard_skips_symlinked_directories() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    let first_source = root.path().join("a.csv");
    let second_source = root.path().join("b.csv");
    let first = create(&store, &first_source);
    let second = create(&store, &second_source);
    let destination = root.path().join("existing.csv");
    fs::write(&destination, b"previous output").unwrap();
    let outside = root.path().join("outside");
    fs::create_dir(&outside).unwrap();
    fs::hard_link(&destination, outside.join("destination-alias.csv")).unwrap();
    std::os::unix::fs::symlink(&outside, store.project_dir(&first).join("escape")).unwrap();

    output("CSV", &store, second, first, &destination, true).unwrap();
    assert_ne!(fs::read(&destination).unwrap(), b"previous output");
}

#[test]
fn existing_aliases_require_consent_and_managed_aliases_remain_blocked() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("store")).unwrap();
    let source = root.path().join("source.csv");
    let id = create(&store, &source);
    let before = fs::read(&source).unwrap();
    let alias = root.path().join("source-alias.csv");
    fs::hard_link(&source, &alias).unwrap();
    for consent in [false, true] {
        let error = output("CSV", &store, id, id, &alias, consent).unwrap_err();
        assert!(
            error.to_string().contains("original evidence file"),
            "{error}"
        );
        assert_eq!(fs::read(&source).unwrap(), before);
        assert_eq!(fs::read(&alias).unwrap(), before);
    }
    #[cfg(unix)]
    {
        let symlink = root.path().join("source-symlink.csv");
        std::os::unix::fs::symlink(&source, &symlink).unwrap();
        for consent in [false, true] {
            let error = output("CSV", &store, id, id, &symlink, consent).unwrap_err();
            assert!(
                error.to_string().contains("original evidence file"),
                "{error}"
            );
            assert_eq!(fs::read(&source).unwrap(), before);
            assert_eq!(fs::read(&symlink).unwrap(), before);
        }
    }

    let ordinary = root.path().join("ordinary.csv");
    fs::write(&ordinary, b"previous ordinary output").unwrap();
    let ordinary_alias = root.path().join("ordinary-alias.csv");
    fs::hard_link(&ordinary, &ordinary_alias).unwrap();
    assert!(output("CSV", &store, id, id, &ordinary_alias, false)
        .unwrap_err()
        .to_string()
        .starts_with("Overwrite confirmation required:"));
    output("CSV", &store, id, id, &ordinary_alias, true).unwrap();
    assert_eq!(fs::read(&ordinary).unwrap(), b"previous ordinary output");
    assert_ne!(
        fs::read(&ordinary_alias).unwrap(),
        b"previous ordinary output"
    );

    let managed = store.project_dir(&id).join("data.parquet");
    let managed_alias = root.path().join("managed-alias.csv");
    fs::hard_link(&managed, &managed_alias).unwrap();
    assert!(output("CSV", &store, id, id, &managed_alias, true)
        .unwrap_err()
        .to_string()
        .contains("managed case storage"));
}

#[test]
fn missing_overwrite_option_defaults_to_false_for_every_payload() {
    let id = Uuid::new_v4();
    let value = serde_json::json!({"projectId":id,"destination":"existing.csv"});
    assert!(
        !serde_json::from_value::<ExportProjectPayload>(value.clone())
            .unwrap()
            .allow_overwrite
    );
    assert!(
        !serde_json::from_value::<ExportIocsPayload>(value.clone())
            .unwrap()
            .allow_overwrite
    );
    assert!(
        !serde_json::from_value::<SavePresetPayload>(value)
            .unwrap()
            .allow_overwrite
    );
    assert!(
        !serde_json::from_value::<DiffProjectsPayload>(serde_json::json!({
            "projectIdA":id,"projectIdB":id,"keyColumns":["c000001"],"destination":"existing.csv",
        }))
        .unwrap()
        .allow_overwrite
    );
}
