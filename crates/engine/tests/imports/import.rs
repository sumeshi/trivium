//! CSV import: configurable delimiters and delimiter option parsing.

use std::{fs, path::Path};

use trivium_engine::error::AppError;
use trivium_engine::import::csv;
use trivium_engine::models::ProjectSummary;
use trivium_engine::ops::projects::{create_project, CreateProjectPayload};
use trivium_engine::project_io::read_project_dataframe;
use trivium_engine::store::ProjectsStore;

fn fixture_text(separator: char) -> String {
    let header = ["ts", "EventID", "host", "user", "proc", "path", "msg"];
    let rows: [[&str; 7]; 3] = [
        [
            "2024-01-01T00:00:01",
            "4624",
            "WS01",
            "alice",
            "explorer",
            "C:/Windows/explorer.exe",
            "logon ok",
        ],
        [
            "2024-01-01T00:00:02",
            "4688",
            "WS02",
            "bob",
            "powershell",
            "C:/Windows/System32/ps.exe",
            "process created",
        ],
        [
            "2024-01-01T00:00:03",
            "4625",
            "WS03",
            "carol",
            "cmd",
            "C:/Windows/System32/cmd.exe",
            "logon failed",
        ],
    ];

    let separator = separator.to_string();
    let mut text = header.join(&separator);
    text.push('\n');
    for row in rows {
        text.push_str(&row.join(&separator));
        text.push('\n');
    }
    text
}

fn utf16_bytes(text: &str, big_endian: bool) -> Vec<u8> {
    let mut out = if big_endian {
        vec![0xFE, 0xFF]
    } else {
        vec![0xFF, 0xFE]
    };
    for unit in text.encode_utf16() {
        let bytes = if big_endian {
            unit.to_be_bytes()
        } else {
            unit.to_le_bytes()
        };
        out.extend_from_slice(&bytes);
    }
    out
}

fn import(
    store: &ProjectsStore,
    path: &Path,
    delimiter: Option<&str>,
) -> Result<ProjectSummary, AppError> {
    create_project(
        store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: delimiter.map(str::to_owned),
            restore_annotations: None,
            preview_token: None,
        },
    )
}

#[test]
fn fixtures_load_with_default_comma_or_explicit_tab_and_pipe() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    for (name, separator, delimiter) in [
        ("comma.csv", ',', None),
        ("tab.tsv", '\t', Some("\t")),
        ("pipe.psv", '|', Some("|")),
    ] {
        let path = root.path().join(name);
        fs::write(&path, fixture_text(separator)).unwrap();
        let meta = import(&store, &path, delimiter).unwrap().meta;
        assert_eq!(meta.columns.len(), 7, "{name}");
        assert_eq!(meta.total_records, 3, "{name}");
        let frame =
            read_project_dataframe(&store.project_dir(&meta.id).join("data.parquet")).unwrap();
        assert_eq!(frame.height(), 3, "{name}");
        assert!(meta
            .columns
            .iter()
            .all(|column| frame.column(&column.id).is_ok()));
    }
}

#[test]
fn comma_delimiter_does_not_split_pipe_columns() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("pipe.psv");
    fs::write(&path, fixture_text('|')).unwrap();

    let meta = import(&store, &path, Some(",")).unwrap().meta;
    assert_eq!(meta.columns.len(), 1);
    assert_eq!(meta.total_records, 3);
}

#[test]
fn build_delimiter_maps_options_to_bytes() {
    // The plan fixes no selection/empty to a comma, not auto-detection.
    assert_eq!(csv::build_delimiter(None).expect("none"), Some(b','));
    assert_eq!(csv::build_delimiter(Some("")).expect("empty"), Some(b','));
    assert_eq!(csv::build_delimiter(Some("\t")).expect("tab"), Some(b'\t'));
    assert_eq!(csv::build_delimiter(Some(",")).expect("comma"), Some(b','));
    assert_eq!(
        csv::build_delimiter(Some(";")).expect("semicolon"),
        Some(b';')
    );
    assert_eq!(csv::build_delimiter(Some("|")).expect("pipe"), Some(b'|'));
    assert_eq!(csv::build_delimiter(Some("^")).expect("caret"), Some(b'^'));
    assert_eq!(csv::build_delimiter(Some(":")).expect("colon"), Some(b':'));

    assert!(csv::build_delimiter(Some("ab")).is_err());
    assert!(csv::build_delimiter(Some("; ;")).is_err());
}

#[test]
fn create_project_records_source_sha256() {
    use sha2::{Digest, Sha256};

    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path = root.path().join("sha.csv");
    let source = fixture_text(',');
    fs::write(&path, &source).unwrap();

    let summary = import(&store, &path, None).unwrap();
    let expected = format!("{:x}", Sha256::digest(source.as_bytes()));
    assert_eq!(
        summary.meta.source_sha256.as_deref(),
        Some(expected.as_str())
    );
}

#[test]
fn utf16_fixtures_match_utf8_for_default_and_explicit_delimiters() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    for (name, separator, delimiter, big_endian) in [
        ("utf16le.csv", ',', None, false),
        ("utf16be.csv", ',', None, true),
        ("utf16le.tsv", '\t', Some("\t"), false),
    ] {
        let baseline_path = root.path().join(format!("utf8-{name}"));
        let encoded_path = root.path().join(name);
        let source = fixture_text(separator);
        let encoded_bytes = utf16_bytes(&source, big_endian);
        fs::write(&baseline_path, &source).unwrap();
        fs::write(&encoded_path, &encoded_bytes).unwrap();

        let baseline = import(&store, &baseline_path, delimiter).unwrap().meta;
        let encoded = import(&store, &encoded_path, delimiter).unwrap().meta;
        assert_eq!(baseline.columns, encoded.columns, "{name}");
        assert_eq!(encoded.total_records, 3, "{name}");

        let read_frame =
            |id| read_project_dataframe(&store.project_dir(&id).join("data.parquet")).unwrap();
        let original = read_frame(baseline.id);
        let decoded = read_frame(encoded.id);
        assert!(original.equals_missing(&decoded), "{name}");
        let msg = encoded.columns.iter().find(|c| c.source == "msg").unwrap();
        assert_eq!(
            decoded.column(&msg.id).unwrap().str().unwrap().get(0),
            Some("logon ok")
        );
        assert_eq!(fs::read(&encoded_path).unwrap(), encoded_bytes);
    }
}
