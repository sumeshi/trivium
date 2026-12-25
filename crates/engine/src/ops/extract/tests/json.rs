use super::*;
use crate::ops::rows::QueryFilters;

fn all_columns(case: &Case, pattern: Option<&str>) -> ExtractPayload {
    ExtractPayload {
        expected_result_token: None,
        project_id: case.id,
        columns: case.columns.clone(),
        format: pattern.map_or_else(ipv4, |pattern| FormatDefinition {
            id: "source-values".into(),
            name: "Source values".into(),
            pattern: pattern.into(),
            value_group: None,
            validation: None,
            examples: None,
        }),
        scope: ExtractScope::All,
        spec: QuerySpec::default(),
    }
}

fn source_column(case: &Case, source: &str) -> String {
    case.store
        .try_find(&case.id)
        .unwrap()
        .unwrap()
        .columns
        .into_iter()
        .find(|column| column.source == source)
        .unwrap()
        .id
}

#[test]
fn mixed_json_parents_do_not_duplicate_a_source_url_in_json_or_jsonl() {
    for (name, source) in [
        (
            "mixed.json",
            r#"[{"payload":"legacy"},{"payload":{"url":"https://example.test"}}]"#,
        ),
        (
            "mixed.jsonl",
            "{\"payload\":\"legacy\"}\n{\"payload\":{\"url\":\"https://example.test\"}}\n",
        ),
        (
            "mixed.ndjson",
            "{\"payload\":\"legacy\"}\n{\"payload\":{\"url\":\"https://example.test\"}}\n",
        ),
    ] {
        let case = Case::new(name, source);
        assert_eq!(
            case.columns.len(),
            2,
            "parent and child really are materialized"
        );
        let payload = all_columns(&case, Some(r"https://[a-z.]+"));
        let result = extract_values(&case.store, payload, &JobContext::none()).unwrap();
        assert_eq!(
            case.values(&result),
            vec![record("https://example.test", "1", "1")]
        );
        case.assert_no_generation_files();
    }
}

#[test]
fn grouped_json_patterns_scan_values_once_and_skip_only_generated_missing_labels() {
    use serde_json::{from_value, json};
    let case = Case::new(
        "events.jsonl",
        concat!(
            r#"{"e":{"192.0.2.9":"192.0.2.3","user":"alice"},"a":[{"key":"192.0.2.3"}]}"#,
            "\n",
            r#"{"e":"legacy","a":"(missing / null)"}"#,
            "\n",
            r#"{"e":"{\"user\":\"bob\"}"}"#,
        ),
    );
    let job = JobContext::none();
    let group = crate::ops::group::open_group_csv(
        &case.store,
        from_value(json!({
            "projectId":case.id, "groupColumns":case.columns
        }))
        .unwrap(),
        &job,
    )
    .unwrap()
    .meta;
    let id = |source: &str| {
        &group
            .columns
            .iter()
            .find(|c| c.original_source() == source)
            .unwrap()
            .id
    };
    let columns = [id("/e/user"), id("/e/192.0.2.9"), id("/e"), id("/a")];
    let result = extract_values(
        &case.store,
        from_value(json!({
            "projectId":group.id, "columns":columns, "format":ipv4(),
            "condition":{"kind":"and","children":[
                {"columns":columns, "format":ipv4(), "equals":"192.0.2.3"},
                {"column":id("/e/user"), "op":"eq", "values":["alice"]}
            ]}
        }))
        .unwrap(),
        &job,
    )
    .unwrap();
    let records = group_values(result);
    assert_eq!(records, [record("192.0.2.3", "2", "1")]);
    for (id, pattern, expected) in [
        (id("/e"), "^alice$", 1),
        (id("/e"), "^bob$", 0),
        (id("/e"), "192[.]0[.]2[.]9", 0),
        (id("/a"), "^192[.]0[.]2[.]3$", 1),
        (id("/a"), "missing / null", 1),
    ] {
        let format = all_columns(&case, Some(pattern)).format;
        let result = query_project_rows(
            &case.store,
            from_value(json!({
                "projectId":group.id, "condition":{"columns":[id],"format":format}
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(result.rows.len(), expected, "{pattern}");
    }
}

#[test]
fn regrouped_calendar_values_are_searched_alongside_their_json_parent() {
    use serde_json::{from_value, json};
    let case = Case::new(
        "events.jsonl",
        r#"{"event":{"ts":"2025-01-02T00:00:00Z"}}
{"event":"legacy"}"#,
    );
    let job = JobContext::none();
    let mut id = case.id;
    let mut columns = vec![
        source_column(&case, "/event"),
        source_column(&case, "/event/ts"),
    ];
    for granularity in ["year", "exact"] {
        let group = crate::ops::group::open_group_csv(
            &case.store,
            from_value(json!({
                "projectId":id, "groupColumns":columns, "groupGranularities":["exact", granularity]
            }))
            .unwrap(),
            &job,
        )
        .unwrap();
        id = group.meta.id;
        columns = group.meta.columns[..2]
            .iter()
            .map(|c| c.id.clone())
            .collect();
    }
    let format = all_columns(&case, Some("^2025$")).format;
    let request = json!({
        "projectId":id, "columns":columns, "format":format,
        "condition":{"columns":columns, "format":format}
    });
    let result = extract_values(&case.store, from_value(request).unwrap(), &job).unwrap();
    let records = group_values(result);
    assert_eq!(records, [record("2025", "1", "1")]);
}

#[test]
fn exact_groups_distinguish_json_containers_from_identical_text() {
    use crate::ops::group::{group_tree, open_group_csv};
    use serde_json::{from_value, json};
    let case = Case::new(
        "events.jsonl",
        r#"{"x":["alice"]}
{"x":"[\"alice\"]"}
{"x":{"key":"bob"}}
{"x":"{\"key\":\"bob\"}"}"#,
    );
    let id = source_column(&case, "/x");
    let request = json!({"projectId":case.id, "groupColumns":[id]});
    let tree = group_tree(&case.store, from_value(request.clone()).unwrap()).unwrap();
    let job = JobContext::none();
    let group = open_group_csv(&case.store, from_value(request).unwrap(), &job)
        .unwrap()
        .meta;
    assert_eq!((tree.nodes.len(), group.total_records), (4, 4));
    for (project, column) in [(case.id, &id), (group.id, &group.columns[0].id)] {
        for node in &tree.nodes {
            let kind = node.value_kind.unwrap();
            let result = query_project_rows(
                &case.store,
                from_value(json!({
                    "projectId":project, "condition":{"kind":"and","children":[
                        {"column":column, "op":"eq", "values":[node.label]},
                        {"column":column, "op":"kind", "values":[kind]}
                    ]}
                }))
                .unwrap(),
            )
            .unwrap();
            assert_eq!(result.rows.len(), 1);
            assert_eq!(result.rows[0].cells[column].kind, kind);
        }
        for (pattern, kind, expected) in [
            ("^alice$", "array", "alice"),
            ("^bob$", "object", "bob"),
            (r#"^\["alice"\]$"#, "string", r#"["alice"]"#),
            (r#"^\{"key":"bob"\}$"#, "string", r#"{"key":"bob"}"#),
        ] {
            let format = all_columns(&case, Some(pattern)).format;
            let request = json!({"projectId":project, "columns":[column], "format":format,
                "condition":{"kind":"and","children":[
                    {"columns":[column], "format":format},
                    {"column":column, "op":"kind", "values":[kind]}
                ]}
            });
            let result = extract_values(&case.store, from_value(request).unwrap(), &job).unwrap();
            let rows = group_values(result);
            assert_eq!(rows, [record(expected, "1", "1")]);
        }
    }
}

#[test]
fn json_column_subtrees_form_a_union_without_deduplicating_real_occurrences() {
    let case = Case::new(
        "overlap.json",
        r#"[
        {"payload":"10.0.0.1 10.0.0.1"},
        {"payload":{"url":"10.0.0.1 10.0.0.1","other":"10.0.0.1"}},
        {"payload":{"url":{"host":"10.0.0.1"},"other":"10.0.0.1"}},
        {"payload":null,"other":"10.0.0.1"}
    ]"#,
    );
    let mut payload = all_columns(&case, None);
    let result = extract_values(&case.store, payload.clone(), &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), vec![record("10.0.0.1", "8", "4")]);

    payload.columns = vec![source_column(&case, "/payload")];
    let result = extract_values(&case.store, payload.clone(), &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), vec![record("10.0.0.1", "7", "3")]);

    payload.columns.push(source_column(&case, "/payload/url"));
    payload
        .columns
        .push(source_column(&case, "/payload/url/host"));
    payload.columns.reverse();
    let result = extract_values(&case.store, payload, &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), vec![record("10.0.0.1", "7", "3")]);

    let mut payload = all_columns(&case, Some(r"^10\.0\.0\.1$"));
    let result = extract_values(&case.store, payload.clone(), &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), vec![record("10.0.0.1", "4", "3")]);
    payload.scope = ExtractScope::Filtered;
    payload.spec.filters.condition = Some(Node::Condition(Condition {
        column: source_column(&case, "/other"),
        op: Op::Eq,
        values: vec!["10.0.0.1".into()],
        negated: false,
    }));
    let result = extract_values(&case.store, payload, &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), vec![record("10.0.0.1", "1", "1")]);
}

#[test]
fn selected_numeric_object_keys_never_read_array_positions() {
    let case = Case::new(
        "mixed.json",
        r#"[
            {"payload":{"0":"192.0.2.1"}},
            {"payload":["192.0.2.2",{"0":"192.0.2.3"}]}
        ]"#,
    );
    let child = source_column(&case, "/payload/0");
    let parent = source_column(&case, "/payload");
    let mut payload = all_columns(&case, None);
    payload.columns = vec![child.clone()];
    let result = extract_values(&case.store, payload.clone(), &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), [record("192.0.2.1", "1", "1")]);

    let all = [
        record("192.0.2.1", "1", "1"),
        record("192.0.2.2", "1", "1"),
        record("192.0.2.3", "1", "1"),
    ];
    for columns in [vec![parent.clone()], vec![child, parent]] {
        payload.columns = columns;
        let result = extract_values(&case.store, payload.clone(), &JobContext::none()).unwrap();
        assert_eq!(case.values(&result), all);
    }
}

#[test]
fn json_format_filters_and_extraction_agree_on_decoded_array_values() {
    let case = Case::new(
        "urls.jsonl",
        concat!(
            r#"{"rank":2,"items":["https://example.org/path\nother message"]}"#,
            "\n",
            r#"{"rank":1,"items":["https://example.org/path"]}"#,
            "\n",
            r#"{"rank":0,"items":[{"https://example.org/path":"ordinary value"}]}"#,
            "\n",
            r#"{"rank":3,"items":null}"#,
            "\n",
        ),
    );
    let column = source_column(&case, "/items");
    let rank = source_column(&case, "/rank");
    let url = "https://example.org/path";
    let format: FormatDefinition = serde_json::from_str(include_str!(
        "../../../../../../definitions/formats/url.json"
    ))
    .unwrap();
    let condition = |value, negated| {
        Node::Format(crate::condition::FormatCondition {
            columns: vec![column.clone()],
            format: format.clone(),
            equals: Some(value),
            negated,
        })
    };
    for (value, negated, sort, expected) in [
        (url, false, None, vec![0, 1]),
        (url, false, Some(rank), vec![1, 0]),
        (url, true, None, vec![2, 3]),
        (r"https://example.org/path\nother", false, None, vec![]),
    ] {
        let result = query_project_rows(
            &case.store,
            QueryRowsPayload {
                project_id: case.id,
                spec: QuerySpec {
                    filters: QueryFilters {
                        condition: Some(condition(value.to_string(), negated)),
                        ..Default::default()
                    },
                    sort_key: sort,
                    ..QuerySpec::default()
                },
                offset: None,
                limit: None,
            },
        )
        .unwrap();
        let ids: Vec<_> = result.rows.iter().map(|row| row.row_index).collect();
        assert_eq!(ids, expected);
    }
    let result = extract_values(
        &case.store,
        ExtractPayload {
            expected_result_token: None,
            project_id: case.id,
            columns: vec![column.clone()],
            format: format.clone(),
            scope: ExtractScope::Filtered,
            spec: QuerySpec {
                filters: QueryFilters {
                    condition: Some(condition(url.to_string(), false)),
                    ..Default::default()
                },
                ..QuerySpec::default()
            },
        },
        &JobContext::none(),
    )
    .unwrap();
    assert_eq!(case.values(&result), [record(url, "2", "2")]);
}

#[test]
fn json_arrays_decoded_strings_and_escaped_paths_use_source_values_not_keys() {
    let case = Case::new(
        "values.json",
        r#"[
        {"payload":"legacy","a/b":{"~":"10.0.0.7"}},
        {"payload":{
            "values":["10.0.0.1","10.0.0.1",{"deep":"10.0.0.2"}],
            "10.9.9.9":"10.0.0.3",
            "literal":"{\"embedded\":\"10.0.0.4 10.0.0.4\"}",
            "escaped":"10.0.0.\u0035"
        }}
    ]"#,
    );
    let result =
        extract_values(&case.store, all_columns(&case, None), &JobContext::none()).unwrap();
    assert_eq!(
        case.values(&result),
        vec![
            record("10.0.0.1", "2", "1"),
            record("10.0.0.4", "2", "1"),
            record("10.0.0.2", "1", "1"),
            record("10.0.0.3", "1", "1"),
            record("10.0.0.5", "1", "1"),
            record("10.0.0.7", "1", "1")
        ]
    );

    let mut payload = all_columns(&case, Some(r#"^\{"embedded":"10\.0\.0\.4 10\.0\.0\.4"\}$"#));
    let result = extract_values(&case.store, payload.clone(), &JobContext::none()).unwrap();
    assert_eq!(
        case.values(&result),
        vec![record(r#"{"embedded":"10.0.0.4 10.0.0.4"}"#, "1", "1")]
    );

    payload.format = ipv4();
    payload.columns = vec![source_column(&case, "/a~1b/~0")];
    let result = extract_values(&case.store, payload, &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), vec![record("10.0.0.7", "1", "1")]);
}

#[test]
fn json_number_precision_and_a_literal_number_marker_key_are_preserved() {
    let case = Case::new(
        "numbers.json",
        r#"{
        "n":170141183460469231731687303715884105728,
        "fraction":1.2345678901234567890123456789,
        "exponent":1e+400,"zero":-0,"boolean":true,"null":null,
        "tricky":{"$serde_json::private::Number":"not-a-number"}
    }"#,
    );
    let payload = all_columns(&case, Some(r"(?s)^.+$"));
    let result = extract_values(&case.store, payload, &JobContext::none()).unwrap();
    assert_eq!(
        case.values(&result),
        vec![
            record("-0", "1", "1"),
            record("1.2345678901234567890123456789", "1", "1"),
            record("170141183460469231731687303715884105728", "1", "1"),
            record("1e+400", "1", "1"),
            record("not-a-number", "1", "1"),
            record("true", "1", "1"),
        ]
    );
}

#[test]
fn csv_headers_that_look_like_json_paths_are_still_independent_cells() {
    let case = Case::new("paths.csv", "/payload,/payload/url\n10.0.0.1,10.0.0.1\n");
    let result =
        extract_values(&case.store, all_columns(&case, None), &JobContext::none()).unwrap();
    assert_eq!(case.values(&result), vec![record("10.0.0.1", "2", "1")]);
}

#[test]
fn missing_or_unsupported_source_formats_reject_extraction_without_creating_a_case() {
    for (name, source) in [
        (
            "source.json",
            r#"[{"payload":"legacy"},{"payload":{"ip":"10.0.0.1"}}]"#,
        ),
        ("source.csv", "/payload,/payload/ip\n10.0.0.1,10.0.0.1\n"),
    ] {
        let case = Case::new(name, source);
        for format in [None, Some("xml")] {
            crate::storage::update_project_meta(&case.store.project_dir(&case.id), |meta| {
                meta.source_format = format.map(str::to_owned);
            })
            .unwrap();
            let error = extract_values(&case.store, all_columns(&case, None), &JobContext::none())
                .unwrap_err();
            assert!(error.to_string().contains("source format"));
            assert_eq!(case.store.try_all().unwrap().len(), 1);
            case.assert_no_generation_files();
        }
    }
}

#[test]
fn escaped_json_strings_respect_the_transient_budget_even_when_the_pattern_has_no_hits() {
    let source = serde_json::json!({"value":"\n".repeat(128)}).to_string();
    let case = Case::new("escaped.json", &source);
    let error = scan::build(
        &case.store,
        all_columns(&case, Some("not-present")),
        AggregationLimits {
            distinct: 100,
            bytes: 128,
        },
        &JobContext::none(),
    )
    .err()
    .unwrap();
    assert!(error.to_string().contains("no complete result"));
    assert_eq!(case.store.try_all().unwrap().len(), 1);
    case.assert_no_generation_files();
}
