use super::import_fixture;
use crate::common;
use std::fmt::Write as _;
use std::fs;

use serde_json::json;

use trivium_engine::import::jsonl::{BatchLimits, JsonImporter, RecordFormat};
use trivium_engine::jobs::{queue_job, request_cancel, JobContext, JobKind};
use trivium_engine::models::ProjectSummary;
use trivium_engine::ops::projects::create_project_with_job;
use trivium_engine::ops::rows::{QueryRowsResponse, QuerySpec};
use trivium_engine::project_io::read_original_records;
use trivium_engine::store::ProjectsStore;

fn query_page(
    store: &ProjectsStore,
    summary: &ProjectSummary,
    offset: usize,
    limit: usize,
) -> QueryRowsResponse {
    common::page(store, summary.meta.id, QuerySpec::default(), offset, limit)
}

fn source_ids(summary: &ProjectSummary) -> std::collections::HashMap<String, String> {
    summary
        .meta
        .columns
        .iter()
        .map(|column| (column.source.clone(), column.id.clone()))
        .collect()
}

fn cell_text<'a>(response: &'a QueryRowsResponse, row: usize, id: &str) -> Option<&'a str> {
    response.rows[row]
        .cells
        .get(id)
        .expect("missing cell")
        .text
        .as_deref()
}

#[test]
fn fifty_thousand_element_json_array_imports_every_record() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = root.join("large.json");
    let mut body = String::from("[");
    for index in 0..50_000usize {
        if index > 0 {
            body.push(',');
        }
        write!(&mut body, r#"{{"id":{},"msg":"row {}"}}"#, index, index)
            .expect("format array element");
    }
    body.push(']');
    let summary = import_fixture(&store, path, &body);
    assert_eq!(summary.meta.total_records, 50_000);
    let ids = source_ids(&summary);

    let first = query_page(&store, &summary, 0, 1);
    assert_eq!(cell_text(&first, 0, &ids["/id"]), Some("0"));
    assert_eq!(cell_text(&first, 0, &ids["/msg"]), Some("row 0"));

    let last = query_page(&store, &summary, 49_999, 1);
    assert_eq!(cell_text(&last, 0, &ids["/id"]), Some("49999"));
    assert_eq!(cell_text(&last, 0, &ids["/msg"]), Some("row 49999"));
}

#[test]
fn json_and_jsonl_produce_the_same_columns_and_values() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let records = [
        r#"{"ts":"t1","host":{"name":"a"},"n":1}"#,
        r#"{"ts":"t2","host":{"name":"b"},"n":2}"#,
    ];
    let from_json = import_fixture(
        &store,
        root.join("same.json"),
        &format!("[{}]", records.join(",")),
    );
    let from_jsonl = import_fixture(
        &store,
        root.join("same.jsonl"),
        &(records.join("\n") + "\n"),
    );
    assert_eq!(from_json.meta.columns, from_jsonl.meta.columns);
    let json_page = query_page(&store, &from_json, 0, 2);
    let jsonl_page = query_page(&store, &from_jsonl, 0, 2);
    assert_eq!(json_page.rows.len(), 2);
    assert_eq!(jsonl_page.rows.len(), 2);
    let ids = source_ids(&from_json);
    for (index, (timestamp, host, number)) in
        [("t1", "a", "1"), ("t2", "b", "2")].into_iter().enumerate()
    {
        let cells = &json_page.rows[index].cells;
        assert_eq!(cells, &jsonl_page.rows[index].cells);
        assert_eq!(cells[&ids["/n"]].kind, "int");
        for (name, value) in [("/ts", timestamp), ("/host/name", host), ("/n", number)] {
            assert_eq!(cells[&ids[name]].text.as_deref(), Some(value));
        }
    }
}

#[test]
fn exact_numbers_null_missing_and_empty_objects_survive() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let summary = import_fixture(
        &store,
        root.join("values.jsonl"),
        concat!(
            "{\"u\":18446744073709551615,\"n\":9007199254740993,",
            "\"huge\":170141183460469231731687303715884105728,",
            "\"nil\":null,\"empty\":\"\"}\n",
            "{\"u\":1,\"n\":2,\"huge\":3}\n",
            "{}\n",
        ),
    );

    assert_eq!(
        summary.meta.total_records, 3,
        "an empty object is one record"
    );
    let ids = source_ids(&summary);
    let response = query_page(&store, &summary, 0, 3);
    assert_eq!(
        cell_text(&response, 0, &ids["/u"]),
        Some("18446744073709551615")
    );
    assert_eq!(
        cell_text(&response, 0, &ids["/n"]),
        Some("9007199254740993")
    );
    assert_eq!(
        cell_text(&response, 0, &ids["/huge"]),
        Some("170141183460469231731687303715884105728")
    );
    assert!(cell_text(&response, 0, &ids["/nil"]).is_none());
    assert_eq!(cell_text(&response, 0, &ids["/empty"]), Some(""));
    assert!(
        cell_text(&response, 1, &ids["/nil"]).is_none(),
        "a missing key stays null"
    );

    let originals =
        read_original_records(&store.project_dir(&summary.meta.id)).expect("original records");
    assert_eq!(originals[0]["u"], json!(18446744073709551615_u64));
    assert_eq!(
        originals[0]["huge"].to_string(),
        "170141183460469231731687303715884105728"
    );
    assert_eq!(originals[0]["nil"], serde_json::Value::Null);
    assert!(originals[1].get("nil").is_none(), "missing stays missing");
    assert_eq!(originals[2], json!({}));
}

#[test]
fn cancellation_during_pass_one_returns_cancelled() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let path = root.join("scan.jsonl");
    let mut body = String::new();
    for index in 0..1_500usize {
        writeln!(&mut body, "{{\"id\":{}}}", index).expect("format record");
    }
    fs::write(&path, body).expect("write fixture");

    let job = crate::cancel_import_at("Scanning JSON");

    let error =
        match JsonImporter::open(&path, RecordFormat::JsonLines, BatchLimits::default(), &job) {
            Ok(_) => panic!("pass 1 must observe the cancel request"),
            Err(error) => error,
        };
    assert_eq!(error.to_string(), "Cancelled.");
}

#[test]
fn cancellation_at_a_pass_two_batch_boundary_returns_cancelled() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    let path = root.join("batches.jsonl");
    fs::write(&path, "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n{\"id\":4}\n").expect("write fixture");

    let guard = queue_job(JobKind::Import, None).expect("begin job");
    let id = guard.id();
    let job = JobContext::with_job(guard, None);
    let importer = JsonImporter::open(
        &path,
        RecordFormat::JsonLines,
        BatchLimits {
            max_rows: 2,
            max_bytes: usize::MAX,
        },
        &job,
    )
    .expect("open importer");

    let error = importer
        .write_batches(&job, |_batch, _| {
            request_cancel(id);
            Ok(())
        })
        .err()
        .expect("the next batch boundary must observe the cancel");
    assert_eq!(error.to_string(), "Cancelled.");
}

#[test]
fn cancelled_json_create_leaves_no_staging_or_project() {
    let (directory, store) = common::workspace();
    let root = directory.path();
    let path = root.join("cancel.json");
    fs::write(&path, r#"[{"a":1},{"a":2},{"a":3}]"#).unwrap();

    let job = crate::cancel_import_at("Copying source");

    let error = create_project_with_job(&store, common::import_payload(&path), &job)
        .expect_err("a cancelled import must fail");
    assert_eq!(error.to_string(), "Cancelled.");
    common::assert_no_partial_case(&store);
}
