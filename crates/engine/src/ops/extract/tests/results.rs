use super::*;

#[test]
fn extracted_headers_avoid_all_source_columns_and_previous_metrics() {
    let case = Case::new(
        "reserved.csv",
        "host,other,value,Count,COUNT (3),Rows\n10.0.0.1,x,ignored,5,2,1\n",
    );
    let first = extract_values(&case.store, case.payload(), &JobContext::none()).unwrap();
    let mut payload = case.payload();
    payload.project_id = first.meta.id;
    payload.columns = vec![first.meta.columns[0].id.clone()];
    let second = extract_values(&case.store, payload, &JobContext::none()).unwrap();
    for (result, expected) in [
        (&first, ["Value (2)", "Count (4)", "Rows (2)"]),
        (&second, ["Value (3)", "Count (5)", "Rows (3)"]),
    ] {
        assert_eq!(
            result
                .meta
                .columns
                .iter()
                .map(|column| column.source.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn no_matches_opens_a_valid_header_only_csv() {
    let case = Case::new("empty.csv", "first,second\nno-address,none\n");
    let result = extract_values(&case.store, case.payload(), &JobContext::none()).unwrap();
    assert_eq!(result.meta.total_records, 0);
    assert!(case.values(&result).is_empty());
    assert_eq!(
        load_project(
            &case.store,
            ProjectRequest {
                project_id: result.meta.id
            }
        )
        .unwrap()
        .columns
        .len(),
        3
    );
}

#[test]
fn a_non_ip_format_uses_the_same_three_column_csv_and_distinct_row_counts() {
    let case = Case::new(
        "email.csv",
        "first,second\n\"a@example.com,a@example.com\",a@example.com\na@example.com,\n",
    );
    let mut payload = case.payload();
    payload.format = serde_json::from_str(include_str!(
        "../../../../../../definitions/formats/email.json"
    ))
    .unwrap();
    let result = extract_values(&case.store, payload, &JobContext::none()).unwrap();
    assert_eq!(
        case.values(&result),
        vec![record("a@example.com", "4", "2")]
    );
    assert_eq!(result.meta.columns.len(), 3);
    case.assert_no_generation_files();
}

#[test]
fn merged_network_csv_keeps_ports_prefixes_and_defanged_spelling_as_distinct_values() {
    let case = Case::new(
        "network.csv",
        "first,second\n\"10.0.0.1,10.0.0.1:443,10.0.0.1/24,10[.]0[.]0[.]1\",10.0.0.1:443\n10.0.0.1/24,10[.]0[.]0[.]1\n",
    );
    let result = extract_values(&case.store, case.payload(), &JobContext::none()).unwrap();
    assert_eq!(
        case.values(&result),
        vec![
            record("10.0.0.1/24", "2", "2"),
            record("10.0.0.1:443", "2", "1"),
            record("10[.]0[.]0[.]1", "2", "2"),
            record("10.0.0.1", "1", "1"),
        ]
    );
    case.assert_no_generation_files();
}
