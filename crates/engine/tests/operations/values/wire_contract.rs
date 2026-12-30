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

fn generated_type<'a>(source: &'a str, name: &str) -> &'a str {
    let marker = format!("export type {name} =");
    let start = source
        .find(&marker)
        .unwrap_or_else(|| panic!("missing generated type {name}"));
    let rest = &source[start..];
    let end = rest.find("\nexport ").unwrap_or(rest.len());
    &rest[..end]
}

#[test]
fn generated_contracts_cover_cli_payloads_and_wire_optionality() {
    let source = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../src/lib/generated/engine.ts"),
    )
    .unwrap();
    for name in [
        "PageRequest",
        "AnalysisPage",
        "AnalysisRowsResponse",
        "GetCellPayload",
        "GetRowCellsPayload",
        "DupeMode",
        "DupesPayload",
        "DupesRequest",
        "SurroundMode",
        "SurroundingRowsPayload",
        "SurroundRequest",
        "DiffProjectsPayload",
        "DiffEntry",
        "DiffResult",
        "ExportImportReportPayload",
        "PreviewImportPayload",
        "CreateProjectPayload",
        "Selection",
        "ImportRequest",
        "UpdateAnnotationPayload",
        "UpdateFlagRequest",
        "BulkAnnotatePayload",
        "BulkApplyPayload",
        "BulkPreviewRequest",
        "BulkApplyRequest",
        "BulkUndoPayload",
        "ExportProjectPayload",
        "ExportResult",
        "ExportRequest",
        "ViewStateStatus",
        "GroupTreeRequest",
    ] {
        generated_type(&source, name);
    }

    let page = generated_type(&source, "PageRequest");
    for field in [
        "projectId: string",
        "pageColumns?: Array<string> | null",
        "offset?: number | null",
        "condition?: Node | null",
    ] {
        assert!(page.contains(field), "PageRequest missing {field}: {page}");
    }
    let dupes = generated_type(&source, "DupesRequest");
    assert!(
        dupes.contains("mode: DupeMode") && dupes.contains("pageColumns?: Array<string> | null")
    );
    let surround = generated_type(&source, "SurroundRequest");
    assert!(
        surround.contains("count: number")
            && surround.contains("pageColumns?: Array<string> | null")
    );
    let get_cell = generated_type(&source, "GetCellPayload");
    assert!(get_cell.contains("rowIndex: number") && get_cell.contains("columnId: string"));
    let diff = generated_type(&source, "DiffProjectsPayload");
    assert!(diff.contains("projectIdA: string") && diff.contains("allowOverwrite?: boolean"));
    let report = generated_type(&source, "ExportImportReportPayload");
    assert!(report.contains("destination: string") && report.contains("allowOverwrite?: boolean"));
    let selection = generated_type(&source, "Selection");
    assert!(selection.contains("schema: string") && selection.contains("exclude?: Array<number>"));
    let create = generated_type(&source, "CreateProjectPayload");
    assert!(
        create.contains("path: string") && create.contains("importOptions?: ImportOptions | null")
    );
    let import = generated_type(&source, "ImportRequest");
    assert!(
        import.contains("columnSelection?: Selection | null"),
        "{import}"
    );
    let update = generated_type(&source, "UpdateFlagRequest");
    for field in [
        "row_index: number",
        "expectedMemo?: string | null",
        "expectedFlag?: string | null",
        "flag?: string | null",
    ] {
        assert!(
            update.contains(field),
            "UpdateFlagRequest missing {field}: {update}"
        );
    }

    let save = generated_type(&source, "SaveViewStatePayload");
    assert!(save.contains("expectedRevision?: string | null"), "{save}");
    let load = generated_type(&source, "ViewStateLoad");
    assert!(load.contains("status: ViewStateStatus"), "{load}");

    let apply = generated_type(&source, "BulkApplyPayload");
    assert!(apply.contains("previewToken: string"), "{apply}");
    assert!(!apply.contains("previewToken?:"), "{apply}");
    let preview = generated_type(&source, "BulkPreviewRequest");
    assert!(!preview.contains("previewToken"), "{preview}");
    assert!(preview.contains("expectedResultToken?: string | null"));
    let apply_request = generated_type(&source, "BulkApplyRequest");
    assert!(
        apply_request.contains("previewToken: string"),
        "{apply_request}"
    );
    assert!(apply_request.contains("expectedResultToken?: string | null"));
    let count = generated_type(&source, "BulkCount");
    assert!(count.contains("previewToken: string"), "{count}");

    let tree = generated_type(&source, "GroupTreeResponse");
    assert!(tree.contains("result_token?: string"), "{tree}");
    assert!(!tree.contains("resultToken"), "{tree}");
    let tree_request = generated_type(&source, "GroupTreeRequest");
    assert!(tree_request.contains("expectedResultToken?: string | null"));

    assert!(source.contains(&format!(
        "export const MAX_HISTOGRAM_BUCKETS = {};",
        trivium_engine::analysis::histogram::MAX_HISTOGRAM_BUCKETS
    )));
    assert!(source.contains(&format!(
        "export const MIN_HISTOGRAM_BUCKETS = {};",
        trivium_engine::analysis::histogram::MIN_HISTOGRAM_BUCKETS
    )));
    assert!(source.contains(&format!(
        "export const MIN_RARE_MAX = {};",
        trivium_engine::ops::stats::MIN_RARE_MAX
    )));
    assert!(source.contains("\"rareMax\": 1"));
    assert!(source.contains("\"bucketCount\": 50"));
}

#[test]
fn wire_inputs_accept_nullable_fields_and_require_bulk_apply_token() {
    use trivium_engine::{
        models::ViewState,
        ops::{
            bulk::{BulkApplyRequest, BulkPreviewRequest},
            view::{SaveViewStatePayload, ViewStateStatus},
        },
    };
    let save: SaveViewStatePayload = serde_json::from_value(json!({
        "projectId": "00000000-0000-0000-0000-000000000001",
        "state": ViewState::default(),
        "expectedRevision": null,
    }))
    .unwrap();
    assert!(save.expected_revision.is_none());

    let preview: BulkPreviewRequest = serde_json::from_value(json!({
        "projectId": "00000000-0000-0000-0000-000000000001",
        "target": "all",
        "flag": "safe",
    }))
    .unwrap();
    assert_eq!(preview.action.target, "all");

    let base = json!({
        "projectId": "00000000-0000-0000-0000-000000000001",
        "target": "all",
        "flag": "safe",
    });
    assert!(serde_json::from_value::<BulkApplyRequest>(base.clone()).is_err());
    let mut null_token = base.clone();
    null_token["previewToken"] = json!(null);
    assert!(serde_json::from_value::<BulkApplyRequest>(null_token).is_err());
    let mut token = base;
    token["previewToken"] = json!("token");
    token["memo"] = json!(null);
    token["expectedResultToken"] = json!(null);
    let apply: BulkApplyRequest = serde_json::from_value(token).unwrap();
    assert_eq!(apply.action.edit.patch.memo, Some(None));

    assert_eq!(
        serde_json::to_value(ViewStateStatus::Missing).unwrap(),
        "missing"
    );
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
        generation: uuid::Uuid::from_u128(91),
        previous_generation: uuid::Uuid::from_u128(90),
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
            "generation": uuid::Uuid::from_u128(91),
            "previousGeneration": uuid::Uuid::from_u128(90),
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
