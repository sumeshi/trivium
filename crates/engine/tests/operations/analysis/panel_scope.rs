//! T25: auxiliary analysis uses the applied QuerySpec.
//!
//! Column stats, histograms, and time analysis must not silently ignore the
//! bookmark-only or explicit search-column scope shown by the table.

use std::fs;
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use uuid::Uuid;

use trivium_engine::jobs::JobContext;
use trivium_engine::ops;
use trivium_engine::ops::flags::{update_annotation, UpdateAnnotationPayload};
use trivium_engine::ops::histogram::HistogramPayload;
use trivium_engine::ops::logs::{
    count_log, open_logs_csv, LogCount, LogInput, LogQuery, OpenLogsPayload,
};
use trivium_engine::ops::rows::QuerySpec;
use trivium_engine::ops::stats::ColumnStatsPayload;
use trivium_engine::ops::time::TimeAnalysisPayload;
use trivium_engine::store::ProjectsStore;

use crate::common;

fn setup() -> (
    tempfile::TempDir,
    ProjectsStore,
    Uuid,
    std::collections::HashMap<String, String>,
) {
    let (root, store) = common::workspace();
    let path = root.path().join("panels.csv");
    let body = "id,group,ts\n\
                row0,alpha,2024-01-01T00:00:01\n\
                row1,alpha,2024-01-01T00:00:02\n\
                row2,beta,2024-01-01T00:00:03\n\
                row3,beta,2024-01-01T00:00:04\n\
                row4,alpha,2024-01-01T00:00:05\n\
                row5,beta,2024-01-01T00:00:06\n";
    fs::write(&path, body).expect("failed to write fixture");
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    (root, store, id, ids)
}

fn bookmark(store: &ProjectsStore, id: Uuid, row_index: usize) {
    set_bookmark(store, id, row_index, true);
}

fn set_bookmark(store: &ProjectsStore, id: Uuid, row_index: usize, value: bool) {
    update_annotation(
        store,
        UpdateAnnotationPayload {
            project_id: id,
            row_index,
            patch: AnnotationPatch {
                bookmarked: Some(value),
                ..Default::default()
            },
        },
    )
    .expect("bookmark failed");
}

#[test]
fn comparison_resolves_selection_in_display_order_and_rejects_stale_results() {
    use ops::cell::get_comparison_rows;
    use serde_json::{from_value, json, Value};
    let (_root, store, id, _) = setup();
    let compare = |args: Value| {
        get_comparison_rows(&store, from_value(args).unwrap(), &JobContext::none())
            .map(|rows| rows.into_iter().map(|row| row.index).collect::<Vec<_>>())
    };
    let mut args = json!({
        "projectId": id, "scope": "filteredExcept", "rowIndices": [1], "total": 3,
        "search": "alpha", "sortKey": "c000001", "sortDirection": "desc"
    });
    let page = ops::rows::query_project_rows(&store, from_value(args.clone()).unwrap()).unwrap();
    args["expectedResultToken"] = json!(page.result_token);
    assert_eq!(compare(args.clone()).unwrap(), [4, 0]);
    args["rowIndices"] = json!([2]);
    assert!(compare(args.clone()).is_err());
    args["scope"] = json!("filtered");
    assert!(compare(args.clone())
        .unwrap_err()
        .to_string()
        .contains("rowIndices"));
    args.as_object_mut().unwrap().remove("rowIndices");
    assert_eq!(compare(args.clone()).unwrap(), [4, 1, 0]);
    args["total"] = json!(4);
    assert!(compare(args.clone())
        .unwrap_err()
        .to_string()
        .contains("results changed"));
    args["total"] = json!(3);
    args["expectedResultToken"] = json!("old");
    assert!(compare(args)
        .unwrap_err()
        .to_string()
        .contains("results changed"));
    assert_eq!(
        compare(json!({"projectId":id, "scope":"selected", "rowIndices":[4,0,2]})).unwrap(),
        [4, 0, 2]
    );
    bookmark(&store, id, 1);
    let mut filtered = json!({"projectId":id,"bookmarkedOnly":true,"scope":"filtered","total":1});
    let page =
        ops::rows::query_project_rows(&store, from_value(filtered.clone()).unwrap()).unwrap();
    filtered["expectedResultToken"] = json!(page.result_token);
    assert_eq!(compare(filtered.clone()).unwrap(), [1]);
    let mut selected = json!({"projectId":id, "bookmarkedOnly":true, "scope":"selected",
        "rowIndices":[4,1], "sortKey":"c000001", "sortDirection":"asc"});
    assert!(compare(selected.clone())
        .unwrap_err()
        .to_string()
        .contains("no longer in the current result"));
    bookmark(&store, id, 4);
    assert_eq!(compare(selected.clone()).unwrap(), [4, 1]);
    selected["search"] = json!("does not match");
    assert!(compare(selected).is_err());
    assert!(compare(filtered)
        .unwrap_err()
        .to_string()
        .contains("results changed"));
    let limit = ops::cell::MAX_COMPARE_ROWS;
    let too_many =
        json!({"projectId":id, "scope":"selected", "rowIndices":(0..=limit).collect::<Vec<_>>()});
    assert!(compare(too_many)
        .unwrap_err()
        .to_string()
        .contains(&format!("{limit} rows")));
}

#[test]
fn panels_check_the_ordered_table_before_narrowing_to_an_observation() {
    use ops::rows::ResultRequest;
    use serde_json::{from_value, json};
    let (_root, store, id, ids) = setup();
    let job = JobContext::none();
    bookmark(&store, id, 0);
    bookmark(&store, id, 2);
    let mut args = json!({
        "projectId":id, "column":ids["ts"], "timeColumn":ids["ts"], "groupColumns":[ids["group"]],
        "bookmarkedOnly":true, "sortKey":ids["id"], "sortDirection":"desc",
        "condition":{"kind":"and","children":vec![json!({"column":ids["id"],"op":"ne","values":["absent"]});1023]}
    });
    let page = ops::rows::query_project_rows(&store, from_value(args.clone()).unwrap()).unwrap();
    assert_eq!(page.rows[0].row_index, 2);
    args["expectedResultToken"] = json!(page.result_token.unwrap());
    let groups = || {
        ops::group::group_tree_with_job(
            &store,
            from_value(args.clone()).unwrap(),
            Some(from_value(json!({"column":ids["group"],"op":"eq","values":["alpha"]})).unwrap()),
            &job,
        )
    };
    let stats = || {
        ops::stats::column_stats_with_job(
            &store,
            from_value::<ResultRequest<ColumnStatsPayload>>(args.clone()).unwrap(),
            &job,
        )
    };
    let histogram = || {
        ops::histogram::histogram_with_job(
            &store,
            from_value::<ResultRequest<HistogramPayload>>(args.clone()).unwrap(),
            &job,
        )
    };
    let time = || {
        ops::time::time_analysis_with_job(
            &store,
            from_value::<ResultRequest<TimeAnalysisPayload>>(args.clone()).unwrap(),
            &job,
        )
    };
    let group_csv = || ops::group::open_group_csv(&store, from_value(args.clone()).unwrap(), &job);
    assert_eq!(
        groups().unwrap().nodes[0].first.as_ref().unwrap().row_index,
        0
    );
    assert_eq!(stats().unwrap().unique, 2);
    let inventory = ops::tags::list_project_tags(
        &store,
        ops::tags::ListProjectTagsPayload {
            project_id: id,
            offset: 0,
        },
        &job,
    )
    .unwrap();
    let snapshot =
        json!({"revision": page.annotation_revision, "generation": page.annotation_generation});
    assert_eq!(json!(inventory)["annotation_snapshot"], snapshot);
    assert_eq!(json!(histogram().unwrap())["annotation_snapshot"], snapshot);
    time().unwrap();
    group_csv().unwrap();

    // Membership changed, but the count and the observed value's rows did not.
    set_bookmark(&store, id, 2, false);
    bookmark(&store, id, 3);
    for error in [
        groups().unwrap_err(),
        stats().unwrap_err(),
        histogram().unwrap_err(),
        time().unwrap_err(),
        group_csv().unwrap_err(),
    ] {
        assert!(
            error.to_string().contains("current results changed"),
            "{error}"
        );
    }
}

#[test]
fn stats_histogram_and_time_follow_bookmark_and_search_scope() {
    let (_root, store, id, ids) = setup();
    let id_column = common::id(&ids, "id");
    let group_column = common::id(&ids, "group");
    let ts_column = common::id(&ids, "ts");

    bookmark(&store, id, 1);
    bookmark(&store, id, 4);

    let bookmarked = QuerySpec {
        filters: QueryFilters {
            bookmarked_only: Some(true),
            ..Default::default()
        },
        ..Default::default()
    };
    let stats = ops::stats::column_stats(
        &store,
        ColumnStatsPayload {
            project_id: id,
            column: id_column.clone(),
            rare_max: 1,
            spec: bookmarked.clone(),
        },
    )
    .expect("stats");
    assert_eq!(stats.unique, 2, "stats must cover only bookmarked rows");

    let histogram = ops::histogram::histogram(
        &store,
        HistogramPayload {
            as_datetime: false,
            tag_breakdown: false,
            project_id: id,
            column: ts_column.clone(),
            buckets: 6,
            spec: QuerySpec {
                filters: QueryFilters {
                    bookmarked_only: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
            focus: false,
            range: None,
        },
    )
    .expect("histogram");
    assert_eq!(
        histogram
            .buckets
            .iter()
            .map(|bucket| bucket.count)
            .sum::<u64>(),
        2,
        "histogram must cover only bookmarked rows"
    );

    let time = ops::time::time_analysis(
        &store,
        TimeAnalysisPayload {
            as_datetime: false,
            project_id: id,
            column: ts_column.clone(),
            gap_seconds: 1,
            session_minutes: 30,
            burst_window_seconds: 60,
            burst_min: 10,
            spec: QuerySpec {
                filters: QueryFilters {
                    bookmarked_only: Some(true),
                    ..Default::default()
                },
                ..Default::default()
            },
        },
    )
    .expect("time analysis");
    let session_rows: u64 = time.sessions.iter().map(|span| span.count).sum();
    assert_eq!(
        session_rows, 2,
        "time analysis must cover only bookmarked rows"
    );

    // A search scoped to a column that does not contain the term yields no
    // rows, rather than falling back to the visible-column list.
    let scoped = QuerySpec {
        filters: QueryFilters {
            search: Some("alpha".to_string()),
            search_columns: Some(vec![id_column.clone()]),
            ..Default::default()
        },
        ..Default::default()
    };
    let scoped_stats = ops::stats::column_stats(
        &store,
        ColumnStatsPayload {
            project_id: id,
            column: group_column.clone(),
            rare_max: 1,
            spec: scoped,
        },
    )
    .expect("scoped stats");
    assert_eq!(scoped_stats.unique, 0);

    for (search_columns, expected) in [
        (None, 2),
        (Some(Vec::<String>::new()), 2),
        (Some(vec![group_column.clone()]), 2),
        (Some(vec![id_column]), 0),
    ] {
        let mut params = serde_json::json!({
            "projectId": id,
            "search": "alpha",
            "searchColumns": search_columns,
            "bookmarkedOnly": true,
            "column": ts_column,
        });
        let histogram =
            ops::histogram::histogram(&store, serde_json::from_value(params.clone()).unwrap())
                .unwrap();
        assert_eq!(
            histogram
                .buckets
                .iter()
                .map(|bucket| bucket.count)
                .sum::<u64>(),
            expected,
        );
        let time =
            ops::time::time_analysis(&store, serde_json::from_value(params.clone()).unwrap())
                .unwrap();
        assert_eq!(
            time.sessions.iter().map(|span| span.count).sum::<u64>(),
            expected
        );
        params.as_object_mut().unwrap().remove("column");
        params["groupColumns"] = serde_json::json!([group_column]);
        let grouped =
            ops::group::group_tree(&store, serde_json::from_value(params).unwrap()).unwrap();
        assert_eq!(grouped.total as u64, expected);
    }
}

fn timeline_input(query: LogQuery, count: LogCount, fields: Vec<String>) -> OpenLogsPayload {
    OpenLogsPayload {
        project_id: query.project_id,
        logs: vec![LogInput {
            query,
            count,
            name: "events".into(),
            fields,
        }],
    }
}

#[test]
fn log_literals_match_decoded_values_without_changing_table_rules_or_search() {
    use serde_json::{from_value, json};
    let (root, store) = common::workspace();
    let path = root.path().join("accounts.jsonl");
    fs::write(
        &path,
        r#"{"payload":[{"Account":"EXAMPLE\\Alice"}, "example\\alice"]}
{"payload":["example\\alice"]}
{"payload":["example\\\\alice"]}
{"payload":["example","alice"]}
{"payload":"example\\alice"}
"#,
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let account = r"example\alice";
    let rule = |text: &str| json!({"column":"","op":"contains","values":[text]});
    let table = |mut args: serde_json::Value| {
        args["projectId"] = json!(project_id);
        ops::rows::query_project_rows(&store, from_value(args).unwrap())
            .unwrap()
            .rows
            .len()
    };
    let count = |literal, filters| {
        let query = LogQuery {
            project_id,
            time: None,
            literal,
            filters: from_value(filters).unwrap(),
        };
        count_log(&store, query, &JobContext::none())
            .unwrap()
            .expected_count
    };
    let matches = |text: &str, filters| count(text.into(), filters);
    let array = r#"["example\\alice"]"#;
    assert_eq!(
        count(from_value(json!({"cell":array})).unwrap(), json!({})),
        1
    );
    assert_eq!(matches(array, json!({})), 0);
    assert_eq!(table(json!({"condition":rule(account)})), 1);
    assert_eq!(matches(account, json!({})), 3);
    assert_eq!(matches(r"example\\alice", json!({})), 1);
    assert_eq!(matches("Account", json!({})), 0);
    assert_eq!(table(json!({"condition":rule("Account")})), 1);
    assert_eq!(table(json!({"search":"Account"})), 1);
    assert_eq!(matches(account, json!({"condition":rule("Account")})), 1);
    assert_eq!(matches(account, json!({"search":"Account"})), 1);
}

#[test]
fn timeline_preview_and_output_intersect_tab_scope_with_an_all_column_literal() {
    let (root, store) = common::workspace();
    let path = root.path().join("vpn.csv");
    fs::write(
        &path,
        "time,user,status,other,other\n\
         2024-01-01T00:00:00Z,artex|x,deny,,allow\n\
         invalid,artex|x,allow,,\n\
         2024-01-01T00:00:02Z,artex,allow,,\n\
         2024-01-01T00:00:03Z,artex|x,allow,first,alice  host=pc2\n",
    )
    .unwrap();
    let mut payload = common::import_payload(&path);
    payload.import_options = Some(trivium_engine::import::options::ImportOptions {
        excluded_columns: vec![(3, "other".into())],
        ..Default::default()
    });
    let project_id = ops::projects::create_project(&store, payload)
        .unwrap()
        .meta
        .id;
    let ids = common::column_ids(&store, project_id);
    let query = || LogQuery {
        project_id,
        time: Some(ids["time"].clone()),
        literal: "artex|x".into(),
        filters: QueryFilters {
            search: Some("allow".into()),
            search_columns: Some(vec![ids["status"].clone()]),
            ..Default::default()
        },
    };
    let job = JobContext::none();
    let count = count_log(&store, query(), &job).unwrap();
    assert_eq!(count.expected_count, 1);
    let fields = vec![ids["user"].clone(), ids["other"].clone()];
    let result = open_logs_csv(&store, timeline_input(query(), count, fields), &job).unwrap();
    let columns = common::column_ids(&store, result.meta.id);
    let rows = common::rows(&store, result.meta.id);
    assert_eq!(rows.len(), 1);
    assert_eq!(common::cell_text(&rows[0], &columns["Row"]), Some("4"));
    assert_eq!(
        common::cell_text(&rows[0], &columns["Event"]),
        Some(r#"user=artex|x  other (column 5)="alice  host=pc2""#)
    );
}

#[test]
fn timeline_fields_excluding_the_time_column_accept_csv_and_json_requests() {
    let (root, store) = common::workspace();
    let job = JobContext::none();
    for (name, body) in [
        (
            "events.csv",
            "time,msg\n2024-01-01T00:00:00Z,hello\n2024-01-01T00:00:01Z,world\n",
        ),
        (
            "events.jsonl",
            "{\"time\":\"2024-01-01T00:00:00Z\",\"msg\":\"hello\"}\n{\"time\":\"2024-01-01T00:00:01Z\",\"msg\":\"world\"}\n",
        ),
    ] {
        let path = root.path().join(name);
        fs::write(&path, body).unwrap();
        let project_id = common::import(&store, &path);
        let ids = common::column_ids(&store, project_id);
        let time = common::id(&ids, if name.ends_with("csv") { "time" } else { "/time" });
        let msg = common::id(&ids, if name.ends_with("csv") { "msg" } else { "/msg" });
        let query = || LogQuery {
            project_id,
            time: Some(time.clone()),
            literal: "".into(),
            filters: QueryFilters::default(),
        };
        let count = count_log(&store, query(), &job).unwrap();
        let fields = vec![time.clone(), time.clone(), msg.clone()];
        let result = open_logs_csv(&store, timeline_input(query(), count, fields), &job).unwrap();
        let columns = common::column_ids(&store, result.meta.id);
        let rows = common::rows(&store, result.meta.id);
        let events: Vec<_> = rows
            .iter()
            .map(|row| common::cell_text(row, &columns["Event"]).unwrap())
            .collect();
        assert_eq!(events, ["msg=hello", "msg=world"], "{name}");
    }
}

#[test]
fn timeline_keeps_distinct_source_labels_for_repeated_project_logs() {
    let (root, store) = common::workspace();
    let path = root.path().join("repeat.csv");
    fs::write(
        &path,
        "time,msg\n2024-01-01T00:00:00Z,alpha\n2024-01-01T00:00:01Z,beta\n",
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let job = JobContext::none();
    let query = |literal: &str| LogQuery {
        project_id,
        time: Some(ids["time"].clone()),
        literal: literal.into(),
        filters: QueryFilters::default(),
    };
    for (first, second) in [("alpha log", "beta log"), ("events", "events")] {
        let logs = [("alpha", first), ("beta", second)]
            .into_iter()
            .map(|(literal, name)| LogInput {
                count: count_log(&store, query(literal), &job).unwrap(),
                query: query(literal),
                name: name.into(),
                fields: vec![ids["msg"].clone()],
            })
            .collect();
        let result = open_logs_csv(&store, OpenLogsPayload { project_id, logs }, &job).unwrap();
        let columns = common::column_ids(&store, result.meta.id);
        let rows = common::rows(&store, result.meta.id);
        let labels: Vec<_> = rows
            .iter()
            .map(|row| {
                common::cell_text(row, &columns["Source"])
                    .unwrap()
                    .to_owned()
            })
            .collect();
        assert_eq!(labels.len(), 2);
        assert_ne!(
            labels[0], labels[1],
            "same project logs need unique sources: {labels:?}"
        );

        let nearby = ops::nearby::open_nearby_csv(
            &store,
            ops::nearby::OpenNearbyCsvPayload {
                project_id: result.meta.id,
                row_index: 0,
                column_id: columns["Timestamp"].clone(),
                minutes: 1,
                expected_datetime_formats: Default::default(),
            },
            &job,
        )
        .unwrap();
        let query = || LogQuery {
            project_id: nearby.meta.id,
            time: Some(common::column_ids(&store, nearby.meta.id)["Timestamp"].clone()),
            literal: "".into(),
            filters: QueryFilters::default(),
        };
        let count = count_log(&store, query(), &job).unwrap();
        let merged = open_logs_csv(&store, timeline_input(query(), count, vec![]), &job).unwrap();
        let source = &common::column_ids(&store, merged.meta.id)["Source"];
        let nested = common::rows(&store, merged.meta.id);
        assert_eq!(nested.len(), rows.len());
        for (index, row) in nested.iter().enumerate() {
            assert_eq!(row.origin, rows[index].origin);
            assert_eq!(common::cell_text(row, source), Some(labels[index].as_str()));
        }
    }
}

#[test]
fn timeline_discards_the_generated_project_if_an_earlier_input_was_deleted() {
    use ops::projects::{delete_project, ProjectRequest};
    use trivium_engine::jobs::{queue_job, JobKind, ProgressFn};

    let (root, store, first, ids) = setup();
    let second = common::import(&store, &root.path().join("panels.csv"));
    let logs = [first, second]
        .into_iter()
        .map(|project_id| {
            let query = || LogQuery {
                project_id,
                time: Some(ids["ts"].clone()),
                literal: "".into(),
                filters: QueryFilters::default(),
            };
            LogInput {
                count: count_log(&store, query(), &JobContext::none()).unwrap(),
                query: query(),
                name: project_id.to_string(),
                fields: vec![ids["id"].clone()],
            }
        })
        .collect();
    let other = store.clone();
    let change: ProgressFn = std::sync::Arc::new(move |progress| {
        if progress.message.as_deref() == Some("Copying source") {
            delete_project(&other, ProjectRequest { project_id: first }).unwrap();
        }
    });
    let guard = queue_job(JobKind::Analysis, Some(second)).unwrap();
    let job = JobContext::with_job(guard, Some(change));
    let payload = OpenLogsPayload {
        project_id: second,
        logs,
    };
    open_logs_csv(&store, payload, &job).unwrap_err();
    let projects = store.try_all().unwrap();
    assert_eq!(projects.len(), 1);
    assert_eq!(projects[0].id, second);
    assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);
}

#[test]
fn nested_timelines_keep_source_labels_but_drop_jumps_to_deleted_or_replaced_data() {
    use ops::projects::{delete_project, ProjectRequest};
    use trivium_engine::jobs::{queue_job, JobKind, ProgressFn};
    use trivium_engine::models::RowTarget;

    let (root, store, first, ids) = setup();
    let second = common::import(&store, &root.path().join("panels.csv"));
    let job = JobContext::none();
    let log = |project_id, time: &str, name: &str| {
        let query = || LogQuery {
            project_id,
            time: Some(time.into()),
            literal: "".into(),
            filters: QueryFilters::default(),
        };
        LogInput {
            count: count_log(&store, query(), &job).unwrap(),
            query: query(),
            name: name.into(),
            fields: vec![],
        }
    };
    let logs = vec![log(first, &ids["ts"], "a"), log(second, &ids["ts"], "b")];
    let timeline = open_logs_csv(
        &store,
        OpenLogsPayload {
            project_id: first,
            logs,
        },
        &job,
    )
    .unwrap();
    let project_id = timeline.meta.id;
    let time = &common::column_ids(&store, project_id)["Timestamp"];
    let merge = |job: &JobContext| {
        let logs = vec![log(project_id, time, "timeline")];
        open_logs_csv(&store, OpenLogsPayload { project_id, logs }, job).unwrap()
    };
    let other = store.clone();
    let change: ProgressFn = std::sync::Arc::new(move |progress| {
        if progress.message.as_deref() == Some("Copying source") {
            delete_project(&other, ProjectRequest { project_id: first }).unwrap();
        }
    });
    let guard = queue_job(JobKind::Analysis, Some(project_id)).unwrap();
    let nested = merge(&JobContext::with_job(guard, Some(change)));
    for id in [project_id, nested.meta.id] {
        let columns = common::column_ids(&store, id);
        let rows = common::rows(&store, id);
        assert_eq!(rows.len(), 12);
        for (index, pair) in rows.as_chunks::<2>().0.iter().enumerate() {
            assert_eq!(common::cell_text(&pair[0], &columns["Source"]), Some("a"));
            assert_eq!(pair[0].origin, None);
            assert_eq!(common::cell_text(&pair[1], &columns["Source"]), Some("b"));
            assert_eq!(
                pair[1].origin,
                Some(RowTarget {
                    project_id: second,
                    row_index: index
                })
            );
        }
    }

    // Even a replacement with identical contents is a different revision.
    let data = store.project_dir(&second).join("data.parquet");
    let replacement = root.path().join("replacement.parquet");
    fs::copy(&data, &replacement).unwrap();
    fs::rename(replacement, data).unwrap();
    for id in [nested.meta.id, merge(&job).meta.id] {
        let rows = common::rows(&store, id);
        assert_eq!(rows.len(), 12);
        assert!(rows.iter().all(|row| row.origin.is_none()));
    }
}

#[test]
fn timeline_includes_a_json_parent_containing_the_time_field() {
    let (root, store) = common::workspace();
    let path = root.path().join("nested-time.jsonl");
    fs::write(
        &path,
        "{\"event\":{\"time\":\"2024-01-01T00:00:00Z\",\"msg\":\"hello\"}}\n{\"event\":\"ping\"}\n",
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let query = || LogQuery {
        project_id,
        time: Some(ids["/event/time"].clone()),
        literal: "".into(),
        filters: QueryFilters::default(),
    };
    let job = JobContext::none();
    let render = |fields| {
        let count = count_log(&store, query(), &job).unwrap();
        let payload = timeline_input(query(), count, fields);
        let result = open_logs_csv(&store, payload, &job).unwrap();
        let columns = common::column_ids(&store, result.meta.id);
        let rows = common::rows(&store, result.meta.id);
        common::cell_text(&rows[0], &columns["Event"])
            .unwrap()
            .to_owned()
    };
    let event = render(vec![ids["/event/msg"].clone(), ids["/event"].clone()]);
    assert!(event.contains("event/msg=hello"), "{event}");
    assert!(
        event.contains("event={"),
        "complete parent object must render: {event}"
    );
    assert_eq!(render(vec![ids["/event"].clone()]), "");
}

#[test]
fn timeline_orders_pre_epoch_events_and_preserves_origins_at_equal_times() {
    let (root, store) = common::workspace();
    let job = JobContext::none();
    let import = |name: &str| {
        let path = root.path().join(name);
        fs::write(
            &path,
            "time,msg\n1970-01-01T00:00:00Z,after\n1969-12-31T23:59:59.999999999Z,before\n",
        )
        .unwrap();
        let project_id = common::import(&store, &path);
        let ids = common::column_ids(&store, project_id);
        let query = || LogQuery {
            project_id,
            time: Some(ids["time"].clone()),
            literal: "".into(),
            filters: QueryFilters::default(),
        };
        LogInput {
            count: count_log(&store, query(), &job).unwrap(),
            query: query(),
            name: name.into(),
            fields: vec![ids["msg"].clone()],
        }
    };
    let logs = vec![import("a.csv"), import("b.csv")];
    let a = logs[0].query.project_id;
    let b = logs[1].query.project_id;
    let result = open_logs_csv(
        &store,
        OpenLogsPayload {
            project_id: a,
            logs,
        },
        &job,
    )
    .unwrap();
    let columns = common::column_ids(&store, result.meta.id);
    let rows = common::rows(&store, result.meta.id);
    assert_eq!(rows.len(), 4);
    for (row, (project_id, row_index)) in rows.iter().zip([(a, 1), (b, 1), (a, 0), (b, 0)]) {
        assert_eq!(
            row.origin,
            Some(trivium_engine::models::RowTarget {
                project_id,
                row_index
            })
        );
        assert_eq!(
            common::cell_text(row, &columns["Event"]),
            Some(["msg=after", "msg=before"][row_index])
        );
    }
}

#[test]
fn nearby_rows_keep_original_targets_after_closing_the_filtered_timeline() {
    use ops::nearby::{open_nearby_csv, OpenNearbyCsvPayload};
    use ops::projects::{delete_project, ProjectRequest};
    use ops::rows::{query_project_rows_with_projection, QueryRowsPayload};
    use trivium_engine::models::RowTarget;

    let (_root, store, project_id, ids) = setup();
    let job = JobContext::none();
    let query = || LogQuery {
        project_id,
        time: Some(ids["ts"].clone()),
        literal: "beta".into(),
        filters: QueryFilters::default(),
    };
    let count = count_log(&store, query(), &job).unwrap();
    let timeline = open_logs_csv(&store, timeline_input(query(), count, vec![]), &job).unwrap();
    let source = timeline.meta.id;
    let nearby = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            project_id: source,
            row_index: 1,
            column_id: common::column_ids(&store, source)["Timestamp"].clone(),
            minutes: 1,
            expected_datetime_formats: Default::default(),
        },
        &job,
    )
    .unwrap();
    delete_project(&store, ProjectRequest { project_id: source }).unwrap();

    let page = query_project_rows_with_projection(
        &store,
        QueryRowsPayload {
            project_id: nearby.meta.id,
            spec: QuerySpec::default(),
            offset: Some(1),
            limit: None,
        },
        Some(&[]),
        &job,
    )
    .unwrap();
    assert_eq!(
        page.rows.iter().map(|row| row.origin).collect::<Vec<_>>(),
        [3, 5].map(|row_index| Some(RowTarget {
            project_id,
            row_index
        }))
    );

    let query = || LogQuery {
        project_id: nearby.meta.id,
        time: Some(common::column_ids(&store, nearby.meta.id)["Timestamp"].clone()),
        literal: "".into(),
        filters: QueryFilters::default(),
    };
    let count = count_log(&store, query(), &job).unwrap();
    let mut input = timeline_input(query(), count, vec![]);
    input.logs[0].name = "nearby.csv".into();
    let merged = open_logs_csv(&store, input, &job).unwrap();
    delete_project(
        &store,
        ProjectRequest {
            project_id: nearby.meta.id,
        },
    )
    .unwrap();
    let columns = common::column_ids(&store, merged.meta.id);
    let rows = common::rows(&store, merged.meta.id);
    assert_eq!(rows.len(), 3);
    for (row, row_index) in rows.iter().zip([2, 3, 5]) {
        assert_eq!(
            row.origin,
            Some(RowTarget {
                project_id,
                row_index
            })
        );
        assert_eq!(common::cell_text(row, &columns["Source"]), Some("events"));
        assert_eq!(
            common::cell_text(row, &columns["Row"]),
            Some((row_index + 1).to_string().as_str())
        );
    }
}

#[test]
fn timeline_reuses_bookmarked_matches_only_for_the_same_literal_and_revision() {
    let (_root, store, project_id, ids) = setup();
    let query = |literal: &str| LogQuery {
        project_id,
        time: Some(ids["ts"].clone()),
        literal: literal.into(),
        filters: QueryFilters {
            bookmarked_only: Some(true),
            ..Default::default()
        },
    };
    let job = JobContext::none();
    let count = |text| count_log(&store, query(text), &job).unwrap();
    let empty = count("alpha");
    assert_eq!(empty.expected_count, 0);
    bookmark(&store, project_id, 0);
    let first = count("alpha");
    assert_eq!(first.expected_count, 1);
    assert_eq!(count("beta").expected_count, 0);
    bookmark(&store, project_id, 1);
    let current = count("alpha");
    assert_eq!(current.expected_count, 2);
    let open = |preview| {
        open_logs_csv(
            &store,
            timeline_input(query("alpha"), preview, vec![ids["id"].clone()]),
            &job,
        )
    };
    assert!(open(empty).unwrap_err().to_string().contains("changed"));
    assert!(open(first).is_err());
    // A cache hit must not decode notes again during either preview or merge.
    rusqlite::Connection::open(store.database_path(&project_id))
        .unwrap()
        .execute("UPDATE annotations SET entry='invalid' WHERE row_id=0", [])
        .unwrap();
    assert_eq!(count("alpha").expected_count, 2);
    assert_eq!(open(current).unwrap().meta.total_records, 2);
    // Neither cold search needs the damaged entry outside its literal matches.
    assert_eq!(count("row1").expected_count, 1);
    assert_eq!(count("absent").expected_count, 0);
    // The indexed path must also find bookmark-only entries in a densely annotated log.
    for row in [3, 4] {
        bookmark(&store, project_id, row);
    }
    assert_eq!(count("row4").expected_count, 1);
    assert_eq!(count("row5").expected_count, 0);
}

#[test]
fn timestamp_less_single_log_with_no_matches_is_rejected() {
    let (_root, store, project_id, _) = setup();
    let query = || LogQuery {
        project_id,
        filters: QueryFilters::default(),
        literal: "no-such-value".into(),
        time: None,
    };
    let count = count_log(&store, query(), &JobContext::none()).unwrap();
    assert_eq!(count.expected_count, 0);
    let payload = OpenLogsPayload {
        project_id,
        logs: vec![LogInput {
            query: query(),
            count,
            name: "events".into(),
            fields: Vec::new(),
        }],
    };
    let error = open_logs_csv(&store, payload, &JobContext::none()).unwrap_err();
    assert_eq!(error.to_string(), "No matching events.");
    assert_eq!(
        ops::projects::list_projects(&store).unwrap().projects.len(),
        1,
        "an empty timeline must not create a temporary case"
    );
}

#[test]
fn opening_matches_checks_the_preview_before_copying_annotations() {
    let (_root, store, project_id, _) = setup();
    let job = JobContext::none();
    let query = |literal: &str| LogQuery {
        project_id,
        time: None,
        literal: literal.into(),
        filters: QueryFilters::default(),
    };
    let preview = |text| count_log(&store, query(text), &job).unwrap();
    let open = |count| open_logs_csv(&store, timeline_input(query("beta"), count, vec![]), &job);
    // Both sets have three matches. Only the new set contains the damaged note.
    let original = preview("alpha");
    let current = preview("beta");
    rusqlite::Connection::open(store.database_path(&project_id))
        .unwrap()
        .execute(
            "INSERT INTO annotations(row_id,entry,flagged) VALUES(2,'invalid',0)",
            [],
        )
        .unwrap();
    assert!(matches!(
        open(original),
        Err(trivium_engine::error::AppError::StaleResult(_))
    ));
    assert!(open(current).is_err());
    assert_eq!(store.try_all().unwrap().len(), 1);
}

#[test]
fn opening_matches_copies_the_annotations_that_selected_the_rows() {
    use trivium_engine::jobs::{queue_job, JobKind, ProgressFn};

    let (_root, store, project_id, _) = setup();
    bookmark(&store, project_id, 0);
    let query = LogQuery {
        project_id,
        time: None,
        literal: "".into(),
        filters: QueryFilters {
            bookmarked_only: Some(true),
            ..Default::default()
        },
    };
    let preview = LogCount {
        qualified_search: false,
        expected_count: 1,
        expected_result_token: None,
        expected_datetime_formats: Default::default(),
    };
    let other = store.clone();
    let change: ProgressFn = std::sync::Arc::new(move |progress| {
        if progress.message.as_deref() == Some("Evaluating query") {
            update_annotation(
                &other,
                UpdateAnnotationPayload {
                    project_id,
                    row_index: 0,
                    patch: AnnotationPatch {
                        bookmarked: Some(false),
                        ..Default::default()
                    },
                },
            )
            .unwrap();
        }
    });
    let guard = queue_job(JobKind::Analysis, Some(project_id)).unwrap();
    let job = JobContext::with_job(guard, Some(change));
    let result = open_logs_csv(&store, timeline_input(query, preview, vec![]), &job).unwrap();
    assert!(!common::rows(&store, project_id)[0].bookmarked);
    assert!(common::rows(&store, result.meta.id)[0].bookmarked);
}

#[test]
fn timeline_accepts_the_full_rule_budget_and_rejects_reinterpreted_dates() {
    use trivium_engine::{
        condition::{Condition, Group, GroupKind, Node, Op},
        ops::projects::datetime_format::{save_datetime_format, DateTimeFormatRequest},
    };

    let (root, store) = common::workspace();
    let path = root.path().join("dates.csv");
    fs::write(
        &path,
        "time,user,received\n02/03/2026 14:00:00,alice,2030-01-01T00:00:00Z\n03/02/2026 15:00:00,alice,2030-01-02T00:00:00Z\ninvalid,alice,invalid\n",
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let job = JobContext::none();
    let change = |pattern: &str, old| {
        save_datetime_format(
            &store,
            DateTimeFormatRequest {
                project_id,
                column_id: ids["time"].clone(),
                pattern: Some(pattern.into()),
            },
            old,
        )
        .unwrap()
    };
    let day = "dd/MM/yyyy HH:mm:ss";
    change(day, None);
    let rule = Node::Condition(Condition {
        column: ids["user"].clone(),
        op: Op::Eq,
        values: vec!["alice".into()],
        negated: false,
    });
    let filters = QueryFilters {
        condition: Some(Node::Group(Group {
            kind: GroupKind::And,
            children: vec![rule; 1023],
        })),
        ..Default::default()
    };
    let query = || LogQuery {
        project_id,
        filters: filters.clone(),
        literal: "".into(),
        time: Some(ids["time"].clone()),
    };
    let count = count_log(&store, query(), &job).unwrap();
    assert_eq!(count.expected_count, 2);
    let same_rows = LogQuery {
        filters: QueryFilters::default(),
        ..query()
    };
    assert_eq!(
        count_log(&store, same_rows, &job)
            .unwrap()
            .expected_result_token,
        count.expected_result_token,
        "timeline tokens must describe rows with valid timestamps even at the rule limit"
    );
    let full_search = LogQuery {
        filters: QueryFilters {
            search: Some(vec!["alice"; 64].join(" ")),
            ..Default::default()
        },
        ..query()
    };
    assert_eq!(
        count_log(&store, full_search, &job).unwrap().expected_count,
        2
    );
    let received = LogQuery {
        time: Some(ids["received"].clone()),
        ..query()
    };
    let other = count_log(&store, received, &job).unwrap();
    assert_eq!(other.expected_result_token, count.expected_result_token);
    let error = open_logs_csv(&store, timeline_input(query(), other, vec![]), &job).unwrap_err();
    assert!(error.to_string().contains("time column changed"));
    change("MM/dd/yyyy HH:mm:ss", Some(day));
    assert_eq!(
        count_log(&store, query(), &job)
            .unwrap()
            .expected_result_token,
        count.expected_result_token
    );
    let payload = timeline_input(query(), count, vec![]);
    let error = open_logs_csv(&store, payload, &job).unwrap_err();
    assert!(error.to_string().contains("Date/time settings changed"));
}

#[test]
fn timeline_keeps_mixed_scalars_and_does_not_copy_hidden_fields_through_json_ancestors() {
    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    fs::write(&path, r#"{"time":"2024-01-01T00:00:00Z","event":{"actor":{"id":"hidden","user":"alice"}},"status":null}
{"time":"2024-01-01T00:00:01Z","event":{"actor":"bob"},"status":"null"}
{"time":"2024-01-01T00:00:02Z","event":"ping"}
{"time":"2024-01-01T00:00:03Z","status":"123","event":true}
{"time":"2024-01-01T00:00:04Z","status":123,"event":"true"}
{"time":"2024-01-01T00:00:05Z","status":[1],"event":"[1]"}
"#).unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let query = || LogQuery {
        project_id,
        time: Some(ids["/time"].clone()),
        literal: "".into(),
        filters: QueryFilters::default(),
    };
    let job = JobContext::none();
    let count = count_log(&store, query(), &job).unwrap();
    let fields = ["/event", "/event/actor", "/event/actor/user", "/status"]
        .map(|key| ids[key].to_ascii_uppercase())
        .to_vec();
    let repeated = vec![ids["/event"].clone(), ids["/event"].to_ascii_uppercase()];
    let repeated = timeline_input(query(), count_log(&store, query(), &job).unwrap(), repeated);
    assert!(open_logs_csv(&store, repeated, &job).is_err());
    let result = open_logs_csv(&store, timeline_input(query(), count, fields), &job).unwrap();
    let columns = common::column_ids(&store, result.meta.id);
    let rows = common::rows(&store, result.meta.id);
    let event = |i: usize| common::cell_text(&rows[i], &columns["Event"]).unwrap();
    assert_eq!(event(0), "event/actor/user=alice  status=null");
    assert_eq!(event(1), r#"event/actor=bob  status="null""#);
    assert_eq!(event(2), "event=ping");
    assert_eq!(event(3), r#"event=true  status="123""#);
    assert_eq!(event(4), r#"event="true"  status=123"#);
    assert_eq!(event(5), r#"event="[1]"  status=[1]"#);
}

#[test]
fn grouped_csv_only_quotes_strings_that_can_be_mistaken_for_json_values() {
    let (root, store) = common::workspace();
    let path = root.path().join("messages.jsonl");
    let messages = [
        r"[INFO] prod C:\Windows\path",
        "[WARN]",
        "{x}",
        "[warn] bad\ntrace",
        "[1]",
        r#"{"x":1}"#,
    ];
    fs::write(
        &path,
        messages
            .map(|msg| serde_json::json!({"msg":msg}).to_string())
            .join("\n"),
    )
    .unwrap();
    let id = common::import(&store, &path);
    let msg = common::column_ids(&store, id)["/msg"].clone();
    let grouped = ops::group::open_group_csv(
        &store,
        serde_json::from_value(serde_json::json!({
            "projectId":id, "groupColumns":[msg]
        }))
        .unwrap(),
        &JobContext::none(),
    )
    .unwrap()
    .meta;
    for project_id in [id, grouped.id] {
        assert!(common::rows(&store, project_id)
            .iter()
            .all(|row| row.cells[&msg].json_string));
    }
    let destination = root.path().join("grouped.csv");
    ops::export::export_project(&store, serde_json::from_value(serde_json::json!({
        "projectId":grouped.id, "destination":destination,"columns":[grouped.columns[0].id],"includeAnnotations":false
    })).unwrap()).unwrap();
    let mut fields: Vec<_> = csv::Reader::from_path(destination)
        .unwrap()
        .records()
        .map(|row| row.unwrap()[0].to_owned())
        .collect();
    let mut expected = messages[..4]
        .iter()
        .map(|s| s.to_string())
        .collect::<Vec<_>>();
    expected.extend(
        messages[4..]
            .iter()
            .map(|s| serde_json::to_string(s).unwrap()),
    );
    fields.sort();
    expected.sort();
    assert_eq!(fields, expected);
}

#[test]
fn grouped_and_nearby_views_keep_json_types_for_comparisons_and_timelines() {
    use trivium_engine::ops::cell::{get_comparison_rows, ComparisonRows};
    let (root, store) = common::workspace();
    let path = root.path().join("flat.jsonl");
    fs::write(
        &path,
        r#"{"t":"2026-03-01T00:00:00Z","status":0,"key":"a"}
{"t":"2026-03-01T00:00:01Z","status":"0","key":"b"}
{"t":"2026-03-01T00:00:02Z","status":false,"key":"c"}
{"t":"2026-03-01T00:00:03Z","status":"false","key":"c"}
{"t":"2026-03-01T00:00:04Z","status":"false (mixed types)","key":"d"}
"#,
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let job = JobContext::none();
    let payload = serde_json::from_value(serde_json::json!({
        "projectId": project_id, "groupColumns": [ids["/status"], ids["/key"]], "timeColumn": ids["/t"]
    })).unwrap();
    let groups = ops::group::group_tree(
        &store,
        serde_json::from_value(serde_json::json!({
            "projectId":project_id, "groupColumns":[ids["/status"]]
        }))
        .unwrap(),
    )
    .unwrap();
    let grouped = ops::group::open_group_csv(&store, payload, &job)
        .unwrap()
        .meta;
    let nearby = ops::nearby::open_nearby_csv(
        &store,
        serde_json::from_value(serde_json::json!({
            "projectId": grouped.id, "rowIndex": 0, "columnId": grouped.columns[3].id, "minutes": 1
        }))
        .unwrap(),
        &job,
    )
    .unwrap()
    .meta;
    for (view, offset) in [(&grouped, 0), (&nearby, 1)] {
        let status = &view.columns[offset].id;
        let key = &view.columns[offset + 1].id;
        let rows = common::rows(&store, view.id);
        let comparison = get_comparison_rows(
            &store,
            serde_json::from_value::<ComparisonRows>(serde_json::json!({
                "projectId": view.id, "scope": "selected", "rowIndices": [0, 1, 2, 3, 4],
            }))
            .unwrap(),
            &job,
        )
        .unwrap();
        assert_eq!(rows.len(), 5);
        let mut kinds: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    common::cell_text(row, key).unwrap(),
                    row.cells[status].kind.as_str(),
                )
            })
            .collect();
        kinds.sort();
        assert_eq!(
            kinds,
            [
                ("a", "int"),
                ("b", "string"),
                ("c", "bool"),
                ("c", "string"),
                ("d", "string")
            ]
        );
        for row in &rows {
            assert_eq!(comparison[row.row_index].cells[status], row.cells[status]);
        }
        for row in &rows {
            assert!(row.cells[key].json_string);
            for field in &view.columns {
                if field.id != *status && field.id != *key {
                    let cell = &row.cells[&field.id];
                    assert!(!cell.json_string && !cell.quoted, "{}", field.label);
                }
            }
        }
        let stats = ops::stats::column_stats(
            &store,
            serde_json::from_value(serde_json::json!({
                "projectId":view.id, "column":status
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!((stats.unique, stats.missing), (5, 0));
        assert_eq!(stats.top, stats.rare);
        for item in &stats.top {
            let matched = rows
                .iter()
                .filter(|r| {
                    let cell = &r.cells[status];
                    cell.text.as_ref() == Some(&item.value) && item.value_kind == Some(cell.kind)
                })
                .collect::<Vec<_>>();
            assert_eq!(matched.len(), 1);
            assert_eq!(matched[0].cells[status].quoted, item.quoted);
            assert!(groups.nodes.iter().any(|node| node.label == item.value
                && node.value_kind == item.value_kind
                && node.quoted == item.quoted));
        }
        let destination = root.path().join(format!("export-{offset}.csv"));
        ops::export::export_project(&store, serde_json::from_value(serde_json::json!({
            "projectId":view.id, "destination":destination,"columns":[key,status], "includeAnnotations":false
        })).unwrap()).unwrap();
        let mut values: Vec<_> = csv::Reader::from_path(destination)
            .unwrap()
            .records()
            .map(|record| record.unwrap()[1].to_string())
            .collect();
        values.sort();
        assert_eq!(
            values,
            ["\"0\"", "\"false\"", "0", "false", "false (mixed types)"]
        );
        let query = || LogQuery {
            project_id: view.id,
            time: Some(view.columns[offset + 3].id.clone()),
            literal: "".into(),
            filters: QueryFilters::default(),
        };
        let count = count_log(&store, query(), &job).unwrap();
        let input = timeline_input(query(), count, vec![status.clone()]);
        let result = open_logs_csv(&store, input, &job).unwrap();
        let timeline = common::rows(&store, result.meta.id);
        let events: Vec<_> = timeline
            .iter()
            .map(|row| common::cell_text(row, &result.meta.columns[3].id).unwrap())
            .collect();
        assert_eq!(
            events,
            [
                "status=0",
                r#"status="0""#,
                "status=false",
                r#"status="false""#,
                "status=false (mixed types)"
            ]
        );
    }
}

#[test]
fn mixed_object_groups_preserve_type_and_protect_hidden_children() {
    let (root, store) = common::workspace();
    let path = root.path().join("mixed.jsonl");
    fs::write(
        &path,
        r#"{"t":"2026-03-01T00:00:00Z","v":{"u":null}}
{"t":"2026-03-01T00:00:01Z","v":"{\"u\":null}"}
"#,
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let job = JobContext::none();
    let groups = ops::group::open_group_csv(
        &store,
        serde_json::from_value(serde_json::json!({
            "projectId":project_id, "groupColumns":[ids["/v"],ids["/v/u"]], "timeColumn":ids["/t"]
        }))
        .unwrap(),
        &job,
    )
    .unwrap()
    .meta;
    let rows = common::rows(&store, groups.id);
    let parent = &groups.columns[0].id;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].cells[parent].kind, "object");
    assert_eq!(rows[1].cells[parent].kind, "string");
    let event = |fields| {
        let query = || LogQuery {
            project_id: groups.id,
            time: Some(groups.columns[3].id.clone()),
            literal: "".into(),
            filters: QueryFilters::default(),
        };
        let count = count_log(&store, query(), &job).unwrap();
        let timeline = open_logs_csv(&store, timeline_input(query(), count, fields), &job).unwrap();
        let rows = common::rows(&store, timeline.meta.id);
        rows.iter()
            .map(|row| {
                common::cell_text(row, &timeline.meta.columns[3].id)
                    .unwrap()
                    .to_owned()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(event(vec![parent.clone()]), ["", r#"v="{\"u\":null}""#]);
    assert!(
        event(vec![parent.clone(), groups.columns[1].id.clone()])[0].starts_with(r#"v={"u":null}"#)
    );
}

#[test]
fn grouped_and_nearby_timelines_only_suppress_nonempty_objects_with_hidden_children() {
    use trivium_engine::ops::{group::open_group_csv, nearby::open_nearby_csv};
    let (root, store) = common::workspace();
    let path = root.path().join("events.jsonl");
    fs::write(
        &path,
        r#"{"t":"2026-03-01T00:00:00Z","obj":{"peer":"secret"}}
{"t":"2026-03-01T00:00:01Z","obj":"{not an object}"}
{"t":"2026-03-01T00:00:02Z","obj":{}}
{"t":"2026-03-01T00:00:03Z","obj":"{\"peer\":\"literal\"}"}
"#,
    )
    .unwrap();
    let project_id = common::import(&store, &path);
    let ids = common::column_ids(&store, project_id);
    let job = JobContext::none();
    let check = |project_id, time: &String, field: &String| {
        let query = || LogQuery {
            project_id,
            time: Some(time.clone()),
            literal: "".into(),
            filters: QueryFilters::default(),
        };
        let count = count_log(&store, query(), &job).unwrap();
        let input = timeline_input(query(), count, vec![field.clone()]);
        let timeline = open_logs_csv(&store, input, &job).unwrap();
        let rows = common::rows(&store, timeline.meta.id);
        let events: Vec<_> = rows
            .iter()
            .map(|row| common::cell_text(row, &timeline.meta.columns[3].id).unwrap())
            .collect();
        assert_eq!(
            events,
            [
                "",
                "obj={not an object}",
                "obj={}",
                r#"obj="{\"peer\":\"literal\"}""#
            ]
        );
    };
    check(project_id, &ids["/t"], &ids["/obj"]);
    let grouped = open_group_csv(
        &store,
        serde_json::from_value(serde_json::json!({
            "projectId": project_id, "groupColumns":[ids["/obj"]], "timeColumn":ids["/t"],
            "groupSortBy":"name","groupSortDirection":"desc"
        }))
        .unwrap(),
        &job,
    )
    .unwrap()
    .meta;
    check(grouped.id, &grouped.columns[2].id, &grouped.columns[0].id);
    let nearby = open_nearby_csv(
        &store,
        serde_json::from_value(serde_json::json!({
            "projectId":grouped.id,"rowIndex":0,"columnId":grouped.columns[2].id,"minutes":1
        }))
        .unwrap(),
        &job,
    )
    .unwrap()
    .meta;
    check(nearby.id, &nearby.columns[3].id, &nearby.columns[1].id);
}
