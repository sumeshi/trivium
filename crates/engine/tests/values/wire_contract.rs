use serde_json::json;
use trivium_engine::{
    annotation::AnnotationPatch,
    jobs::{JobInfo, JobKind},
    models::{AnnotationChange, Cell, UpdateFlagResponse},
    ops::{
        group::GroupTreePayload, histogram::HistogramPayload, rows::QuerySpec,
        time::TimeAnalysisPayload,
    },
};

#[test]
fn omitted_and_null_patch_fields_preserve_their_distinct_meanings() {
    let missing: AnnotationPatch = serde_json::from_value(json!({})).unwrap();
    let cleared: AnnotationPatch =
        serde_json::from_value(json!({"memo":null,"bookmarked":false,"tags":[]})).unwrap();
    assert_eq!(missing.memo, None);
    assert_eq!(cleared.memo, Some(None));
    assert_eq!(cleared.bookmarked, Some(false));
    assert_eq!(cleared.tags, Some(vec![]));
}

#[test]
fn query_and_analysis_filters_keep_flat_wire_fields() {
    let filters = json!({
        "search": "alpha",
        "searchColumns": [],
        "condition": {"kind": "and", "children": []},
        "flagFilter": "safe|none",
        "bookmarkedOnly": false,
    });
    let mut sorted_query = filters.clone();
    sorted_query["sortKey"] = json!("status");
    sorted_query["sortDirection"] = json!("desc");
    let query: QuerySpec = serde_json::from_value(sorted_query.clone()).unwrap();
    assert_eq!(serde_json::to_value(query).unwrap(), sorted_query);

    let mut analysis = sorted_query.clone();
    analysis["projectId"] = json!("00000000-0000-0000-0000-000000000001");
    analysis["column"] = json!("status");
    analysis["groupColumns"] = json!(["status"]);
    let histogram: HistogramPayload = serde_json::from_value(analysis.clone()).unwrap();
    let time: TimeAnalysisPayload = serde_json::from_value(analysis.clone()).unwrap();
    let groups: GroupTreePayload = serde_json::from_value(analysis).unwrap();
    for parsed in [histogram.spec, time.spec, groups.spec] {
        assert_eq!(serde_json::to_value(parsed).unwrap(), sorted_query);
    }
}

#[test]
fn counters_are_json_numbers_and_evidence_values_remain_exact_strings() {
    for text in ["18446744073709551615", "2026-11-11T00:00:00.123456789Z"] {
        let cell = Cell {
            text: Some(text.into()),
            kind: trivium_engine::models::CellKind::String,
            json_string: false,
            quoted: false,
            truncated: false,
            length: Some(text.chars().count()),
            datetime_nanos: None,
            datetime_fraction_digits: None,
        };
        assert_eq!(serde_json::to_value(cell).unwrap()["text"], text);
    }
    let response = UpdateFlagResponse {
        tag_match_changed: None,
        entry: None,
        revision: 91,
        flagged_records: 2,
        change: Some(AnnotationChange {
            previous_flag: "critical".into(),
            flag: String::new(),
            bookmarked: false,
            bookmark_changed: true,
            tags_changed: true,
        }),
    };
    let value = serde_json::to_value(response).unwrap();
    assert_eq!(
        value,
        json!({
            "entry": null,
            "revision": 91,
            "flaggedRecords": 2,
            "change": {
                "previousFlag": "critical",
                "flag": "",
                "bookmarked": false,
                "bookmarkChanged": true,
                "tagsChanged": true
            }
        })
    );
    let job = JobInfo {
        id: 3,
        kind: JobKind::Analysis,
        project_id: None,
        request_id: None,
    };
    assert_eq!(
        serde_json::to_value(job).unwrap(),
        json!({"id":3,"kind":"analysis","projectId":null})
    );
}
