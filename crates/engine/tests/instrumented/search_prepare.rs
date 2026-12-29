//! T18: search preparation happens once per query, and row evaluation touches
//! only the columns the query needs.

use crate::common;
use std::collections::HashMap;
use std::fs;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::condition::eval::{regex_compile_count, reset_regex_compile_count};
use trivium_engine::condition::{Condition, Node, Op};
use trivium_engine::jobs::{self, JobContext, JobKind};
use trivium_engine::ops::rows::{query_project_rows_with_job, QueryRowsPayload, QuerySpec};
use trivium_engine::store::ProjectsStore;
use trivium_engine::value_utils::{reset_stringified_columns, stringified_column_count};

struct Fixture {
    _root: tempfile::TempDir,
    store: ProjectsStore,
    id: Uuid,
    ids: HashMap<String, String>,
}

impl Fixture {
    fn create(csv: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("rows.csv");
        fs::write(&path, csv).expect("failed to write fixture");

        let store = ProjectsStore::new(root.path().to_owned()).expect("failed to create store");
        let id = common::import(&store, &path);
        let ids = common::column_ids(&store, id);
        Self {
            _root: root,
            store,
            id,
            ids,
        }
    }

    fn column(&self, source: &str) -> String {
        common::id(&self.ids, source)
    }

    fn query(&self, spec: QuerySpec) -> Result<usize, String> {
        query_project_rows_with_job(
            &self.store,
            QueryRowsPayload {
                project_id: self.id,
                spec,
                offset: None,
                limit: None,
            },
            &JobContext::none(),
        )
        .map(|response| response.total_filtered_rows)
        .map_err(|error| error.to_string())
    }
}

fn spec(
    search: Option<&str>,
    search_columns: Option<Vec<String>>,
    condition: Option<Node>,
) -> QuerySpec {
    common::filtered(QueryFilters {
        search: search.map(str::to_string),
        search_columns,
        condition,
        ..Default::default()
    })
}

fn condition(column: String, op: Op, values: &[&str]) -> Node {
    Node::Condition(Condition {
        column,
        op,
        values: values.iter().map(|value| (*value).to_string()).collect(),
        negated: false,
    })
}

fn hundred_rows() -> String {
    let mut body = String::from("name,indicator\n");
    for index in 0..100 {
        body.push_str(&format!("row{index},ABC-{index}\n"));
    }
    body
}

#[test]
fn regex_is_compiled_once_for_the_query_not_once_per_row() {
    let _guard = common::serial();
    let fixture = Fixture::create(&hundred_rows());
    let indicator = fixture.column("indicator");

    reset_regex_compile_count();
    let matched = fixture
        .query(spec(
            None,
            None,
            Some(condition(indicator, Op::Regex, &["^ABC-"])),
        ))
        .expect("query failed");

    assert_eq!(matched, 100);
    assert_eq!(regex_compile_count(), 1);
}

#[test]
fn condition_on_one_column_does_not_stringify_unrelated_columns() {
    let _guard = common::serial();
    let big_value = "x".repeat(1024 * 1024);
    let mut body = String::from("small,big\n");
    for index in 0..100 {
        let small = if index % 2 == 0 { "keep" } else { "drop" };
        let big = if index == 0 {
            big_value.as_str()
        } else {
            "tiny"
        };
        body.push_str(&format!("{small},{big}\n"));
    }
    let fixture = Fixture::create(&body);
    let small = fixture.column("small");
    let big = fixture.column("big");

    reset_stringified_columns();
    let matched = fixture
        .query(spec(
            None,
            None,
            Some(condition(small.clone(), Op::Eq, &["keep"])),
        ))
        .expect("query failed");

    assert_eq!(matched, 50);
    assert_eq!(stringified_column_count(&small), 100);
    assert_eq!(
        stringified_column_count(&big),
        0,
        "a condition on `small` must not stringify the large `big` column"
    );
}

#[test]
fn unknown_columns_and_invalid_regex_fail_before_evaluation() {
    // This test compiles an invalid regex, so it must not increment the
    // process-wide regex counter while the compile-count test is observing it.
    let _guard = common::serial();
    let fixture = Fixture::create(&hundred_rows());

    let unknown_condition = fixture
        .query(spec(
            None,
            None,
            Some(condition("c999999".to_string(), Op::Eq, &["x"])),
        ))
        .expect_err("unknown condition column must fail");
    assert!(
        unknown_condition.contains("Unknown column: c999999"),
        "unexpected error: {unknown_condition}"
    );

    let unknown_scope = fixture
        .query(spec(
            Some("needle"),
            Some(vec!["c999999".to_string()]),
            None,
        ))
        .expect_err("unknown search column must fail");
    assert!(
        unknown_scope.contains("Unknown column: c999999"),
        "unexpected error: {unknown_scope}"
    );

    let unknown_scoped_term = fixture
        .query(spec(Some("c999999:needle"), None, None))
        .expect_err("unknown scoped search column must fail");
    assert!(
        unknown_scoped_term.contains("Unknown column: c999999"),
        "unexpected error: {unknown_scoped_term}"
    );

    let indicator = fixture.column("indicator");
    let invalid_regex = fixture
        .query(spec(
            None,
            None,
            Some(condition(indicator, Op::Regex, &["["])),
        ))
        .expect_err("invalid regex must fail");
    assert!(
        invalid_regex.contains("Invalid regex"),
        "unexpected error: {invalid_regex}"
    );
}

#[test]
fn cancelled_job_stops_the_search() {
    let _guard = common::serial();
    let mut body = String::from("name,value\n");
    for index in 0..5_000 {
        body.push_str(&format!("row{index},value-{index}\n"));
    }
    let fixture = Fixture::create(&body);

    let guard =
        jobs::queue_job(JobKind::Query, Some(fixture.id)).expect("failed to begin query job");
    jobs::request_cancel(guard.id());
    let job = JobContext::with_job(guard, None);

    let error = query_project_rows_with_job(
        &fixture.store,
        QueryRowsPayload {
            project_id: fixture.id,
            spec: spec(Some("value"), None, None),
            offset: None,
            limit: None,
        },
        &job,
    )
    .expect_err("a cancelled job must stop the search");

    assert_eq!(error.to_string(), "Cancelled.");
}

#[test]
fn scoped_json_patterns_read_only_selected_cells_and_their_types() {
    use serde_json::json;
    use trivium_engine::ops::rows::resolve_project_target;
    use trivium_engine::project_io::{
        last_column_read_projection, reset_project_read_counters, INTERNAL_JSON_TYPES,
    };

    let _guard = common::serial();
    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    fs::write(
        &path,
        r#"{"items":[{"ERR-1":"ok"}],"other":"ERR-1"}
{"items":["\u0045RR-1"]}
{"items":"[\"ERR-1\"]"}
{"items":null}"#,
    )
    .unwrap();
    let id = common::import(&store, &path);
    let items = common::id(&common::column_ids(&store, id), "/items");
    let condition = serde_json::from_value(json!({"kind":"and","children":[
        {"columns":[items],"format":{"id":"code","name":"Code","pattern":"^ERR-[0-9]+$"}},
        {"column":items,"op":"kind","values":["array","string"]}
    ]}))
    .unwrap();
    reset_project_read_counters();
    let result = resolve_project_target(
        &store,
        id,
        &spec(None, None, Some(condition)),
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(&*result.ids, &[1]);
    assert_eq!(
        last_column_read_projection(),
        [items, INTERNAL_JSON_TYPES.into()]
    );
}

#[test]
fn wide_json_patterns_skip_heavy_unselected_fields_but_keep_compact_records_together() {
    use serde_json::json;
    use trivium_engine::ops::rows::resolve_project_target;
    use trivium_engine::project_io::{
        last_column_read_projection, INTERNAL_JSON_TYPES, INTERNAL_ORIGINAL,
    };

    let _guard = common::serial();
    let (root, store) = common::workspace();
    for padding in [0, 32 * 1024] {
        let path = root.path().join(format!("events-{padding}.jsonl"));
        let mut record = json!({"items":["ERR-1"], "body":"x".repeat(padding)});
        for n in 0..8 {
            record[format!("key{n}")] = json!("ok");
        }
        fs::write(&path, format!("{record}\n{}\n", json!({"body":"ERR-2"}))).unwrap();
        let id = common::import(&store, &path);
        let ids = common::column_ids(&store, id);
        let mut selected = vec![common::id(&ids, "/items")];
        selected.extend((0..8).map(|n| common::id(&ids, &format!("/key{n}"))));
        let filter = serde_json::from_value(json!({
            "columns":selected, "format":{"id":"code","name":"Code","pattern":"^ERR-[0-9]+$"}
        }))
        .unwrap();
        let result = resolve_project_target(
            &store,
            id,
            &spec(None, None, Some(filter)),
            &JobContext::none(),
        )
        .unwrap();
        assert_eq!(&*result.ids, &[0]);
        if padding == 0 {
            assert_eq!(last_column_read_projection(), [INTERNAL_ORIGINAL]);
        } else {
            selected.push(INTERNAL_JSON_TYPES.into());
            assert_eq!(last_column_read_projection(), selected);
        }
    }
}
