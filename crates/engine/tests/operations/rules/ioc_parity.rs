//! Query/export parity for saved annotations and unapplied IOC definitions.
//!
//! Saving IOC definitions must not change row flags or memos. Query, export,
//! and project load all show saved annotations until a rule is explicitly applied.

use std::fs;
use std::path::PathBuf;
use trivium_engine::annotation::AnnotationPatch;

use trivium_engine::ops;
use trivium_engine::ops::projects::ProjectRequest;
use trivium_engine::ops::rows::QuerySpec;
use trivium_engine::store::ProjectsStore;

use crate::common;

// 10 rows: rows 0..4 are EventID 4624 (alice), rows 5..9 are 4625 (bob).
// The IOC below matches every 4625 row.
fn write_fixture(root: &std::path::Path) -> PathBuf {
    let path = root.join("parity.csv");
    let mut body = String::from("ts,EventID,host,user,proc\n");
    for i in 0..10 {
        let (event_id, user) = if i < 5 {
            ("4624", "alice")
        } else {
            ("4625", "bob")
        };
        body.push_str(&format!(
            "2024-01-01T00:00:{:02},{},WS{},{},cmd.exe\n",
            i + 1,
            event_id,
            i,
            user
        ));
    }
    fs::write(&path, body).expect("failed to write fixture");
    path
}

fn setup() -> (tempfile::TempDir, ProjectsStore, uuid::Uuid) {
    let (root, store) = common::workspace();
    let csv = write_fixture(root.path());
    let id = common::import(&store, &csv);
    let ids = common::column_ids(&store, id);

    // User flags: row 0 (no IOC match), row 5 "safe" (IOC match), and row 6
    // memo-only. The IOC matches every 4625 row (5..9).
    for (row_index, flag, memo) in [
        (0usize, "suspicious", None),
        (5usize, "safe", None),
        (6usize, "", Some("memo only")),
    ] {
        common::annotate(
            &store,
            id,
            row_index,
            AnnotationPatch {
                flag: Some(flag.to_string()),
                memo: memo.map(|m| Some(m.to_string())),
                ..Default::default()
            },
        )
        .expect("failed to set user flag");
    }

    common::save_failed_logon_rule(&store, id, &ids);

    (root, store, id)
}

#[test]
fn query_export_and_load_show_user_annotations_only() {
    let (root, store, id) = setup();
    let loaded = ops::projects::load_project(&store, ProjectRequest { project_id: id })
        .expect("load failed");
    assert_eq!(loaded.iocs.len(), 1, "IOC definitions are kept");
    assert_eq!(loaded.project.meta.flagged_records, 2);

    let opened = common::rows(&store, loaded.project.meta.id);
    let queried = common::query(&store, id, QuerySpec::default());
    let destination = root.path().join("exported.csv");
    ops::export::export_project(&store, common::export_payload(id, &destination))
        .expect("export failed");
    let (headers, exported) = common::read_csv(&destination);
    let [safe, suspicious, critical, memo, tags] = [
        "trivium-safe",
        "trivium-suspicious",
        "trivium-critical",
        "trivium-memo",
        "trivium-tags-json",
    ]
    .map(|name| common::column_index(&headers, name));

    assert_eq!(opened.len(), 10);
    assert_eq!(queried.rows.len(), 10);
    assert_eq!(exported.len(), 10);
    for (index, record) in exported.iter().enumerate() {
        let flag = match index {
            0 => "suspicious",
            5 => "safe",
            _ => "",
        };
        let note = if index == 6 { "memo only" } else { "" };
        for row in [&opened[index], &queried.rows[index]] {
            assert_eq!(row.row_index, index);
            assert_eq!(row.flag, flag, "flag for row {index}");
            assert_eq!(
                row.memo.as_deref().unwrap_or_default(),
                note,
                "note for row {index}"
            );
            assert!(row.tags.is_empty(), "unexpected IOC tag on row {index}");
        }
        assert_eq!(record[safe], if index == 5 { "1" } else { "0" });
        assert_eq!(record[suspicious], if index == 0 { "1" } else { "0" });
        assert_eq!(record[critical], "0", "unapplied IOC flag on row {index}");
        assert_eq!(record[memo], note, "export note for row {index}");
        assert_eq!(record[tags], "[]", "exported IOC tag on row {index}");
    }
}
