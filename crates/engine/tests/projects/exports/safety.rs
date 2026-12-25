//! Output transactions protect evidence and all active case storage, including aliases.
use crate::common;
use std::{fs, path::PathBuf};
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::{
    ops::{self, export::ExportProjectPayload, projects::CreateProjectPayload, rows::QuerySpec},
    store::ProjectsStore,
};

#[test]
fn spreadsheet_formula_candidates_keep_source_values_and_notes_on_csv_roundtrip() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.csv");
    let values = [
        "=1+1",
        "+SUM(A1:A2)",
        "-42",
        "@SUM(1,2)",
        "\t=1+1",
        "\r=1+1",
    ];
    {
        let mut writer = csv::Writer::from_path(&source).unwrap();
        writer.write_record(["=source header"]).unwrap();
        for value in values {
            writer.write_record([value]).unwrap();
        }
        writer.flush().unwrap();
    }
    let source_bytes = fs::read(&source).unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let project =
        ops::projects::create_project(&store, crate::common::import_payload(&source)).unwrap();
    for (row_index, value) in values.iter().enumerate() {
        ops::flags::update_annotation(
            &store,
            ops::flags::UpdateAnnotationPayload {
                project_id: project.meta.id,
                row_index,
                patch: AnnotationPatch {
                    memo: Some(Some((*value).into())),
                    ..Default::default()
                },
            },
        )
        .unwrap();
    }
    for include_annotations in [false, true] {
        let destination = root
            .path()
            .join(format!("export-{include_annotations}.csv"));
        ops::export::export_project(
            &store,
            ExportProjectPayload {
                allow_overwrite: false,
                project_id: project.meta.id,
                destination: destination.to_string_lossy().into(),
                scope: None,
                spec: QuerySpec::default(),
                columns: None,
                row_indices: None,
                include_annotations: Some(include_annotations),
            },
        )
        .unwrap();
        let mut reader = csv::Reader::from_path(&destination).unwrap();
        let header = reader.headers().unwrap().clone();
        let data = header
            .iter()
            .position(|value| value == "=source header")
            .unwrap();
        let memo = header.iter().position(|value| value == "trivium-memo");
        assert_eq!(memo.is_some(), include_annotations);
        let records: Vec<_> = reader.records().map(Result::unwrap).collect();
        assert_eq!(records.len(), values.len());
        for (record, expected) in records.iter().zip(values) {
            assert_eq!(&record[data], expected);
            if let Some(memo) = memo {
                assert_eq!(&record[memo], expected);
            }
        }
        let restored = ops::projects::create_project(
            &store,
            CreateProjectPayload {
                restore_annotations: Some(include_annotations),
                ..common::import_payload(&destination)
            },
        )
        .unwrap();
        let source_column = &restored
            .meta
            .columns
            .iter()
            .find(|column| column.source == "=source header")
            .unwrap()
            .id;
        let page = ops::rows::query_project_rows(
            &store,
            ops::rows::QueryRowsPayload {
                project_id: restored.meta.id,
                spec: QuerySpec::default(),
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        assert_eq!(page.rows.len(), values.len());
        for (row, expected) in page.rows.iter().zip(values) {
            assert_eq!(row.cells[source_column].text.as_deref(), Some(expected));
            if include_annotations {
                assert_eq!(row.memo.as_deref(), Some(expected));
            }
        }
    }
    assert_eq!(fs::read(&source).unwrap(), source_bytes);
}

#[test]
fn export_preserves_managed_files_and_aliases_and_supports_annotation_only_output() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.csv");
    fs::write(&source, b"seq,msg\n0,first\n1,last\n").unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let create = || crate::common::import(&store, &source);
    let first = create();
    let other = create();
    let payload = |destination: PathBuf, columns: Option<Vec<String>>| ExportProjectPayload {
        allow_overwrite: false,
        project_id: first,
        destination: destination.to_string_lossy().into(),
        scope: None,
        spec: QuerySpec::default(),
        columns,
        row_indices: None,
        include_annotations: Some(true),
    };
    let other_data = store.project_dir(&other).join("data.parquet");
    let data_before = fs::read(&other_data).unwrap();
    for destination in [
        store.project_dir(&first).join("data.parquet"),
        other_data.clone(),
        store.project_dir(&first).join("project.sqlite"),
        store.project_dir(&first).join("project.sqlite-wal"),
        store.staging_root().join("future").join("new.csv"),
        store
            .project_dir(&first)
            .join("new")
            .join("..")
            .join("future.csv"),
    ] {
        let error = ops::export::export_project(&store, payload(destination, None)).unwrap_err();
        assert!(
            error.to_string().contains("managed case storage"),
            "{error}"
        );
    }
    assert_eq!(fs::read(&other_data).unwrap(), data_before);
    let hardlink = root.path().join("data-alias.csv");
    fs::hard_link(&other_data, &hardlink).unwrap();
    assert!(
        ops::export::export_project(&store, payload(hardlink.clone(), None))
            .unwrap_err()
            .to_string()
            .contains("managed case storage")
    );
    assert_eq!(fs::read(&hardlink).unwrap(), data_before);
    let source_bytes = fs::read(&source).unwrap();
    let evidence_alias = root.path().join("evidence-alias.csv");
    fs::hard_link(&source, &evidence_alias).unwrap();
    for allow_overwrite in [false, true] {
        let mut request = payload(evidence_alias.clone(), None);
        request.allow_overwrite = allow_overwrite;
        let error = ops::export::export_project(&store, request).unwrap_err();
        assert!(
            error.to_string().contains("original evidence file"),
            "{error}"
        );
        assert_eq!(fs::read(&source).unwrap(), source_bytes);
        assert_eq!(fs::read(&evidence_alias).unwrap(), source_bytes);
    }
    #[cfg(unix)]
    {
        let alias = root.path().join("case-alias");
        std::os::unix::fs::symlink(store.project_dir(&other), &alias).unwrap();
        assert!(ops::export::export_project(
            &store,
            payload(alias.join("new").join("out.csv"), None)
        )
        .unwrap_err()
        .to_string()
        .contains("managed case storage"));
    }
    let output = root.path().join("annotations.csv");
    fs::write(&output, b"previous destination").unwrap();
    let mut overwrite = payload(output.clone(), Some(Vec::new()));
    overwrite.allow_overwrite = true;
    let result = ops::export::export_project(&store, overwrite).unwrap();
    assert_eq!(result.rows, 2);
    assert_eq!(result.columns.len(), 6);
    assert_eq!(
        csv::Reader::from_path(&output).unwrap().records().count(),
        2
    );
    assert!(fs::read_dir(root.path()).unwrap().all(|entry| !entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".trivium-export-")));
}

#[cfg(unix)]
#[test]
fn import_and_overwrite_require_lossless_resolved_paths() {
    use std::os::unix::{ffi::OsStrExt, fs::symlink};
    let (root, store) = common::workspace();
    let real = root
        .path()
        .join(std::ffi::OsStr::from_bytes(b"legacy-\xff"));
    let alias = root.path().join("input");
    fs::create_dir(&real).unwrap();
    symlink(real, &alias).unwrap();
    let source = alias.join("events.csv");
    fs::write(&source, "id\n1\n").unwrap();
    let error =
        trivium_engine::export::write_export_file(&store, &source, true, b"replace").unwrap_err();
    assert!(error.to_string().contains("UTF-8"), "{error}");
    assert_eq!(fs::read_to_string(&source).unwrap(), "id\n1\n");
    let error = ops::projects::create_project(&store, common::import_payload(&source)).unwrap_err();
    assert!(error.to_string().contains("UTF-8"), "{error}");
    assert!(ops::projects::list_projects(&store)
        .unwrap()
        .projects
        .is_empty());
}
