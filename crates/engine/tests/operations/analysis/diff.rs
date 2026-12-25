//! Differential comparison by key columns, preserving duplicate counts.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use csv::ReaderBuilder;
use uuid::Uuid;

use trivium_engine::ops::diff::{diff_projects, DiffProjectsPayload, DiffResult};
use trivium_engine::store::ProjectsStore;

use crate::common;

fn setup() -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let (root, store) = common::workspace();

    let path_a = root.path().join("a.csv");
    let a = "ts,host,user,proc\n\
2024-01-01T00:00:01,WS01,alice,powershell\n\
2024-01-01T00:00:02,WS02,alice,powershell\n\
2024-01-01T00:00:03,WS03,alice,powershell\n\
2024-01-01T00:00:04,WS04,bob,cmd\n\
2024-01-01T00:00:05,WS05,carol,explorer\n";
    fs::write(&path_a, a).expect("failed to write fixture A");

    let path_b = root.path().join("b.csv");
    let b = "ts,host,user,proc\n\
2024-01-01T00:00:11,WS01,alice,powershell\n\
2024-01-01T00:00:12,WS02,bob,cmd\n\
2024-01-01T00:00:13,WS03,dave,powershell\n";
    fs::write(&path_b, b).expect("failed to write fixture B");

    let id_a = common::import(&store, &path_a);
    let id_b = common::import(&store, &path_b);
    let ids = common::column_ids(&store, id_a);
    (root, store, id_a, id_b, ids)
}

fn payload(
    id_a: Uuid,
    id_b: Uuid,
    ids: &std::collections::HashMap<String, String>,
    destination: Option<PathBuf>,
) -> DiffProjectsPayload {
    DiffProjectsPayload {
        allow_overwrite: false,
        project_id_a: id_a,
        project_id_b: id_b,
        key_columns: vec![common::id(ids, "user"), common::id(ids, "proc")],
        destination: destination.map(|path| path.to_string_lossy().to_string()),
    }
}

fn find_entry<'a>(
    result: &'a DiffResult,
    ids: &std::collections::HashMap<String, String>,
    user: &str,
    proc: &str,
) -> &'a trivium_engine::ops::diff::DiffEntry {
    let user_id = common::id(ids, "user");
    let proc_id = common::id(ids, "proc");
    result
        .entries
        .iter()
        .find(|entry| {
            entry.key.get(&user_id).and_then(|value| value.as_str()) == Some(user)
                && entry.key.get(&proc_id).and_then(|value| value.as_str()) == Some(proc)
        })
        .unwrap_or_else(|| panic!("entry not found: {user}/{proc}"))
}

#[test]
fn diff_preserves_duplicate_counts() {
    let (_root, store, id_a, id_b, ids) = setup();
    let result = diff_projects(&store, payload(id_a, id_b, &ids, None)).expect("diff failed");

    let expected = HashMap::from([
        ("only_a".to_string(), 1usize),
        ("only_b".to_string(), 1usize),
        ("changed".to_string(), 1usize),
        ("same".to_string(), 1usize),
    ]);
    assert_eq!(result.status_counts, expected);

    let alice = find_entry(&result, &ids, "alice", "powershell");
    assert_eq!(alice.count_a, 3);
    assert_eq!(alice.count_b, 1);
    assert_eq!(alice.status, "changed");

    let carol = find_entry(&result, &ids, "carol", "explorer");
    assert_eq!(carol.status, "only_a");
    assert_eq!((carol.count_a, carol.count_b), (1, 0));

    let dave = find_entry(&result, &ids, "dave", "powershell");
    assert_eq!(dave.status, "only_b");
    assert_eq!((dave.count_a, dave.count_b), (0, 1));

    let bob = find_entry(&result, &ids, "bob", "cmd");
    assert_eq!(bob.status, "same");
    assert_eq!((bob.count_a, bob.count_b), (1, 1));
}

#[test]
fn diff_without_csv_rechecks_the_first_input_after_reading_the_second() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use trivium_engine::{
        error::AppError,
        jobs::{queue_job, JobContext, JobKind},
        ops::diff::diff_projects_with_job,
    };

    let (root, store, id_a, id_b, ids) = setup();
    let data = store.project_dir(&id_a).join("data.parquet");
    let replacement = root.path().join("replacement.parquet");
    fs::copy(&data, &replacement).unwrap();
    let read_first = AtomicBool::new(false);
    let job = JobContext::with_job(
        queue_job(JobKind::Analysis, None).unwrap(),
        Some(Arc::new(move |progress| {
            if progress.total == Some(progress.done) && read_first.swap(true, Ordering::Relaxed) {
                fs::rename(&replacement, &data).unwrap();
            }
        })),
    );
    let result = diff_projects_with_job(&store, payload(id_a, id_b, &ids, None), &job);
    assert!(matches!(result, Err(AppError::Conflict(_))), "{result:?}");
}

#[test]
fn diff_writes_unique_requested_columns_in_status_order() {
    let (root, store, id_a, id_b, ids) = setup();
    let destination = root.path().join("diff.csv");
    let user_id = common::id(&ids, "user");
    let proc_id = common::id(&ids, "proc");
    let mut request = payload(id_a, id_b, &ids, Some(destination.clone()));
    request.key_columns = vec![
        format!(" {} ", proc_id.to_ascii_uppercase()),
        user_id.clone(),
        proc_id.clone(),
        user_id.to_ascii_uppercase(),
    ];
    let result = diff_projects(&store, request).expect("diff failed");
    let entry = find_entry(&result, &ids, "alice", "powershell");
    assert_eq!(entry.key.len(), 2);
    assert_eq!((entry.count_a, entry.count_b), (3, 1));
    assert!(destination.exists(), "diff CSV was not written");

    let mut reader = ReaderBuilder::new()
        .has_headers(true)
        .from_path(&destination)
        .expect("failed to open diff CSV");
    let headers: Vec<&str> = reader
        .headers()
        .expect("failed to read headers")
        .iter()
        .collect();
    assert_eq!(
        headers,
        vec![
            "status",
            "count_a",
            "count_b",
            proc_id.as_str(),
            user_id.as_str()
        ]
    );

    let rows: Vec<Vec<String>> = reader
        .records()
        .map(|record| {
            record
                .expect("failed to read record")
                .iter()
                .map(|field| field.to_string())
                .collect()
        })
        .collect();
    assert_eq!(rows.len(), 4, "header plus four entries");
    assert!(
        rows.iter().any(|row| {
            row == &vec![
                "changed".to_string(),
                "3".to_string(),
                "1".to_string(),
                "powershell".to_string(),
                "alice".to_string(),
            ]
        }),
        "changed row with preserved counts is missing: {rows:?}"
    );
}

#[test]
fn singleton_diff_preserves_raw_text_keys_in_result_and_csv() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path_a = root.path().join("a.csv");
    let path_b = root.path().join("b.csv");
    fs::write(&path_a, "key,message\nalpha0,A\n").unwrap();
    fs::write(&path_b, "key,message\nalpha0,B\n").unwrap();
    let a = common::import(&store, &path_a);
    let b = common::import(&store, &path_b);
    let key = common::id(&common::column_ids(&store, a), "key");
    let destination = root.path().join("diff.csv");

    let result = diff_projects(
        &store,
        DiffProjectsPayload {
            project_id_a: a,
            project_id_b: b,
            key_columns: vec![key.clone()],
            destination: Some(destination.to_string_lossy().into()),
            allow_overwrite: false,
        },
    )
    .unwrap();

    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].key[&key].as_str(), Some("alpha0"));
    let rows: Vec<(String, usize, usize, String)> = csv::Reader::from_path(destination)
        .unwrap()
        .deserialize()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows, [("same".into(), 1, 1, "alpha0".into())]);
}

#[test]
fn recovered_short_csv_keys_are_distinct_from_empty_and_literal_null_on_disk() {
    use serde_json::{from_value, json};
    use trivium_engine::ops::projects::create_project;

    let (root, store) = common::workspace();
    let source = root.path().join("ragged.csv");
    fs::write(&source, "id,key\n1,\n2\n3,null\n").unwrap();
    let case = create_project(
        &store,
        from_value(json!({
            "path": source, "importOptions": {"recover":true}
        }))
        .unwrap(),
    )
    .unwrap()
    .meta;
    let destination = root.path().join("keys.csv");
    let result = diff_projects(&store, from_value(json!({
        "projectIdA":case.id,"projectIdB":case.id,"keyColumns":[case.columns[1].id],"destination":destination
    })).unwrap()).unwrap();
    assert_eq!(result.entries.len(), 3);
    let mut keys: Vec<_> = csv::Reader::from_path(destination)
        .unwrap()
        .records()
        .map(|record| record.unwrap()[3].to_string())
        .collect();
    keys.sort();
    assert_eq!(keys, ["\"\"", "\"null\"", "null"]);
}

#[test]
fn json_diff_and_its_csv_preserve_missing_null_empty_literal_types_and_whitespace() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let import = |name: &str, rows: &[&str]| {
        let path = root.path().join(name);
        fs::write(&path, rows.join("\n")).unwrap();
        common::import(&store, &path)
    };
    let null = r#"{"key":null}"#;
    let empty = r#"{"key":""}"#;
    let literal = r#"{"key":"null"}"#;
    let a = import(
        "a.jsonl",
        &[null, empty, literal, r#"{"key":1}"#, r#"{"key":" alice "}"#],
    );
    let b = import(
        "b.jsonl",
        &[
            r#"{}"#,
            null,
            literal,
            literal,
            r#"{"key":"1"}"#,
            r#"{"key":"alice"}"#,
        ],
    );
    let key = common::id(&common::column_ids(&store, a), "/key");
    let destination = root.path().join("keys.csv");
    let diff = diff_projects(
        &store,
        DiffProjectsPayload {
            project_id_a: a,
            project_id_b: b,
            key_columns: vec![key.clone()],
            destination: Some(destination.to_string_lossy().into()),
            allow_overwrite: false,
        },
    )
    .unwrap();
    let ones = diff
        .entries
        .iter()
        .filter(|entry| entry.key[&key] == "1")
        .map(|entry| (entry.status.as_str(), entry.key_kinds.get(&key).copied()))
        .collect::<Vec<_>>();
    assert_eq!(ones, [("only_a", Some("int")), ("only_b", None)]);
    let absent = diff
        .entries
        .iter()
        .filter(|entry| entry.key[&key].is_null())
        .map(|entry| (entry.status.as_str(), entry.key_kinds[&key]))
        .collect::<Vec<_>>();
    assert_eq!(absent, [("only_b", "missing"), ("same", "null")]);
    let rows: Vec<(String, usize, usize, String)> = csv::Reader::from_path(destination)
        .unwrap()
        .deserialize()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("only_a".into(), 1, 0, "1".into()),
            ("only_a".into(), 1, 0, r#""""#.into()),
            ("only_a".into(), 1, 0, r#"" alice ""#.into()),
            ("only_b".into(), 0, 1, String::new()),
            ("only_b".into(), 0, 1, r#""1""#.into()),
            ("only_b".into(), 0, 1, r#""alice""#.into()),
            ("changed".into(), 1, 2, r#""null""#.into()),
            ("same".into(), 1, 1, "null".into()),
        ]
    );
}

#[test]
fn diff_orders_string_keys_by_value_not_encoded_length() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path_a = root.path().join("a.csv");
    let path_b = root.path().join("b.csv");
    fs::write(&path_a, "key,extra\nb,1\naa,2\na,3\n10,4\n2,5\n").unwrap();
    fs::write(&path_b, "key,extra\nzzz,1\n").unwrap();
    let a = common::import(&store, &path_a);
    let b = common::import(&store, &path_b);
    let key = common::id(&common::column_ids(&store, a), "key");
    let result = diff_projects(
        &store,
        DiffProjectsPayload {
            allow_overwrite: false,
            project_id_a: a,
            project_id_b: b,
            key_columns: vec![key.clone()],
            destination: None,
        },
    )
    .unwrap();
    let ordered: Vec<_> = result
        .entries
        .iter()
        .map(|entry| {
            (
                entry.status.as_str(),
                entry.key[&key].as_str().unwrap().to_string(),
            )
        })
        .collect();
    assert_eq!(
        ordered,
        [
            ("only_a", "10".into()),
            ("only_a", "2".into()),
            ("only_a", "a".into()),
            ("only_a", "aa".into()),
            ("only_a", "b".into()),
            ("only_b", "zzz".into()),
        ]
    );
}

#[test]
fn diff_orders_mixed_typed_keys_by_kind_and_value_inside_status_groups() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let path_a = root.path().join("a.jsonl");
    let path_b = root.path().join("b.jsonl");
    fs::write(
        &path_a,
        concat!(
            "{\"key\":10}\n",
            "{\"key\":2}\n",
            "{\"key\":1.5}\n",
            "{\"key\":true}\n",
            "{\"key\":false}\n",
            "{\"key\":null}\n",
            "{}\n",
            "{\"key\":\"2\"}\n",
            "{\"key\":\"10\"}\n",
            "{\"key\":\"aa\"}\n",
            "{\"key\":[1]}\n",
        ),
    )
    .unwrap();
    fs::write(&path_b, "{\"key\":\"only-b\"}\n").unwrap();
    let a = common::import(&store, &path_a);
    let b = common::import(&store, &path_b);
    let key = common::id(&common::column_ids(&store, a), "/key");
    let result = diff_projects(
        &store,
        DiffProjectsPayload {
            allow_overwrite: false,
            project_id_a: a,
            project_id_b: b,
            key_columns: vec![key.clone()],
            destination: None,
        },
    )
    .unwrap();
    let ordered: Vec<_> = result
        .entries
        .iter()
        .map(|entry| {
            let value = match &entry.key[&key] {
                serde_json::Value::Null => "<null>".to_string(),
                serde_json::Value::String(text) => text.clone(),
                other => panic!("unexpected key value: {other}"),
            };
            (
                entry.status.as_str(),
                entry.key_kinds.get(&key).copied(),
                value,
            )
        })
        .collect();
    assert_eq!(
        ordered,
        [
            ("only_a", Some("missing"), "<null>".into()),
            ("only_a", Some("null"), "<null>".into()),
            ("only_a", Some("bool"), "false".into()),
            ("only_a", Some("bool"), "true".into()),
            ("only_a", Some("float"), "1.5".into()),
            ("only_a", Some("int"), "2".into()),
            ("only_a", Some("int"), "10".into()),
            ("only_a", None, "10".into()),
            ("only_a", None, "2".into()),
            ("only_a", None, "aa".into()),
            ("only_a", Some("array"), "[1]".into()),
            ("only_b", None, "only-b".into()),
        ]
    );
}

#[test]
fn diff_reports_missing_key_column() {
    let (_root, store, id_a, id_b, ids) = setup();
    for invalid in [
        "not_exists",
        "__original",
        "__ROWID",
        "__trivium_source_record",
    ] {
        let mut request = payload(id_a, id_b, &ids, None);
        request.key_columns.push(invalid.to_owned());
        let error = diff_projects(&store, request).expect_err("expected a data column");
        assert!(
            error.to_string().contains(invalid),
            "unexpected error: {error}"
        );
    }
}

#[test]
fn compound_keys_with_embedded_separators_remain_distinct() {
    let (root, store) = common::workspace();
    let a = root.path().join("a.jsonl");
    let b = root.path().join("b.jsonl");
    fs::write(&a, "{\"left\":\"a\\u0001b\",\"right\":\"c\"}\n").unwrap();
    fs::write(&b, "{\"left\":\"a\",\"right\":\"b\\u0001c\"}\n").unwrap();
    let id_a = common::import(&store, &a);
    let id_b = common::import(&store, &b);
    let ids = common::column_ids(&store, id_a);
    let result = diff_projects(
        &store,
        DiffProjectsPayload {
            allow_overwrite: false,
            project_id_a: id_a,
            project_id_b: id_b,
            key_columns: vec![common::id(&ids, "/left"), common::id(&ids, "/right")],
            destination: None,
        },
    )
    .unwrap();
    assert_eq!(result.entries.len(), 2);
    assert_eq!(result.status_counts["only_a"], 1);
    assert_eq!(result.status_counts["only_b"], 1);
    assert_eq!(result.status_counts["same"], 0);
}

#[test]
fn diff_export_never_replaces_source_files_even_with_consent() {
    let (root, store, id_a, id_b, ids) = setup();
    for source in [root.path().join("a.csv"), root.path().join("b.csv")] {
        let before = fs::read(&source).unwrap();
        for allow_overwrite in [false, true] {
            let mut request = payload(id_a, id_b, &ids, Some(source.clone()));
            request.allow_overwrite = allow_overwrite;
            let error = diff_projects(&store, request).unwrap_err();
            assert!(
                error.to_string().contains("original evidence file"),
                "{error}"
            );
            assert_eq!(fs::read(&source).unwrap(), before);
        }
    }
}
