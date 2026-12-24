use serde::{de::DeserializeOwned, Serialize};
use serde_json::{
    json,
    value::{to_raw_value, RawValue},
    Value,
};
use trivium_engine::{
    error::AppError, jobs::JobContext, models::ProjectWarning, ops, store::ProjectsStore,
};

use super::protocol::{codes as protocol_codes, Failure};

mod imports;

#[derive(Serialize)]
pub(super) struct Output {
    pub result: Box<RawValue>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<ProjectWarning>,
}

type Operation = fn(&ProjectsStore, Value) -> Result<Output, Failure>;
type Method = (&'static str, &'static [&'static [&'static str]], Operation);

const PROJECT: &[&str] = &["projectId"];
const PAGE: &[&str] = &["offset", "limit", "pageColumns"];
const FILTERS: &[&str] = &[
    "search",
    "searchColumns",
    "condition",
    "flagFilter",
    "bookmarkedOnly",
];
const SORT: &[&str] = &["sortKey", "sortDirection"];
const ANNOTATION: &[&str] = &[
    "flag",
    "memo",
    "tags",
    "add_tags",
    "remove_tags",
    "bookmarked",
];
const BULK: &[&str] = &[
    "target",
    "rowIndices",
    "previewToken",
    "expectedResultToken",
];

// Validate CLI keys here: Serde's flattened filter and annotation structs can
// consume input without reporting unused fields. The same list advertises the methods.
static METHODS: &[Method] = &[
    ("hello", &[], |_, _| {
        let methods: Vec<_> = METHODS.iter().map(|method| method.0).collect();
        encode(
            json!({"protocolVersion":1,"engineVersion":env!("CARGO_PKG_VERSION"),"methods":methods}),
        )
    }),
    (
        "import",
        &[&[
            "path",
            "description",
            "delimiter",
            "restore_annotations",
            "importOptions",
            "columnSelection",
            "previewToken",
        ]],
        |store, params| operation(store, params, imports::create),
    ),
    (
        "preview_import",
        &[&["path", "delimiter", "restore_annotations", "importOptions"]],
        |store, params| {
            operation_with_warnings(store, params, |_, payload| {
                let mut preview = ops::import_preview::preview_import(payload)?;
                let warnings = std::mem::take(&mut preview.warnings);
                Ok((preview, warnings))
            })
        },
    ),
    (
        "export_import_report",
        &[PROJECT, &["destination", "allowOverwrite"]],
        |store, params| operation(store, params, ops::import_report::export_import_report),
    ),
    ("list", &[], |store, _| {
        let listing = ops::projects::list_projects(store).map_err(operation_error)?;
        encode_with_warnings(listing.projects, listing.warnings)
    }),
    ("load", &[PROJECT], |store, params| {
        operation(store, params, ops::projects::load_project)
    }),
    ("query", &[PROJECT, FILTERS, SORT, PAGE], |store, params| {
        operation(store, params, |store, page: ops::rows::PageRequest| {
            ops::rows::query_project_rows_bounded(
                store,
                page.query,
                page.page_columns.as_deref(),
                &JobContext::none(),
            )
        })
    }),
    (
        "locate",
        &[PROJECT, FILTERS, SORT, &["rowIndex"]],
        |store, params| operation(store, params, ops::rows::locate_project_row),
    ),
    (
        "cell",
        &[PROJECT, &["rowIndex", "columnId"]],
        |store, params| operation(store, params, ops::cell::get_cell),
    ),
    (
        "update_flag",
        &[PROJECT, ANNOTATION, &["row_index", "expectedMemo"]],
        |store, params| {
            operation(
                store,
                params,
                |store, request: ops::flags::UpdateFlagRequest| {
                    ops::flags::update_annotation_checked(store, request.into())
                },
            )
        },
    ),
    (
        "bulk_preview",
        &[PROJECT, FILTERS, SORT, ANNOTATION, BULK],
        |store, params| {
            operation(
                store,
                params,
                |store, request: ops::bulk::BulkPreviewRequest| {
                    ops::bulk::bulk_preview_with_job(store, request, &JobContext::none())
                },
            )
        },
    ),
    (
        "bulk_apply",
        &[PROJECT, FILTERS, SORT, ANNOTATION, BULK],
        |store, params| {
            operation(
                store,
                params,
                |store, request: ops::bulk::BulkApplyRequest| {
                    ops::bulk::bulk_update_with_job(store, request, &JobContext::none())
                },
            )
        },
    ),
    ("bulk_undo", &[PROJECT], |store, params| {
        operation(store, params, ops::bulk::bulk_undo)
    }),
    (
        "export",
        &[
            PROJECT,
            FILTERS,
            SORT,
            &[
                "destination",
                "allowOverwrite",
                "scope",
                "columns",
                "rowIndices",
                "includeAnnotations",
                "expectedResultToken",
            ],
        ],
        |store, params| {
            operation_with_warnings(
                store,
                params,
                |store, request: ops::export::ExportRequest| {
                    let mut result =
                        ops::export::export_project_with_job(store, request, &JobContext::none())?;
                    let warnings = std::mem::take(&mut result.warnings);
                    Ok((result, warnings))
                },
            )
        },
    ),
    ("load_view", &[PROJECT], |store, params| {
        operation(store, params, ops::view::load_view_state)
    }),
    (
        "save_view",
        &[PROJECT, &["state", "expectedRevision"]],
        |store, params| operation(store, params, save_view),
    ),
    (
        "stats",
        &[PROJECT, FILTERS, SORT, &["column", "rareMax"]],
        |store, params| operation(store, params, ops::stats::column_stats),
    ),
    (
        "histogram",
        &[
            PROJECT,
            FILTERS,
            &[
                "column",
                "asDatetime",
                "buckets",
                "range",
                "focus",
                "tagBreakdown",
            ],
        ],
        |store, params| operation(store, params, ops::histogram::histogram),
    ),
    (
        "time_analysis",
        &[
            PROJECT,
            FILTERS,
            &[
                "column",
                "asDatetime",
                "gapSeconds",
                "sessionMinutes",
                "burstWindowSeconds",
                "burstMin",
            ],
        ],
        |store, params| operation(store, params, ops::time::time_analysis),
    ),
    (
        "group_tree",
        &[
            PROJECT,
            FILTERS,
            SORT,
            &[
                "groupColumns",
                "groupGranularities",
                "timeColumn",
                "expectedResultToken",
            ],
        ],
        |store, params| {
            operation(
                store,
                params,
                |store, request: ops::group::GroupTreeRequest| {
                    ops::group::group_tree_with_job(
                        store,
                        request.into(),
                        None,
                        &JobContext::none(),
                    )
                },
            )
        },
    ),
    (
        "surround",
        &[PROJECT, PAGE, &["rowIndex", "column", "mode", "count"]],
        |store, params| {
            operation(
                store,
                params,
                |store, request: ops::surround::SurroundRequest| {
                    ops::surround::surrounding_rows_page(store, request.into(), &JobContext::none())
                },
            )
        },
    ),
    (
        "dupes",
        &[PROJECT, PAGE, &["columns", "mode"]],
        |store, params| {
            operation(store, params, |store, request: ops::dupes::DupesRequest| {
                ops::dupes::duplicate_rows_page(store, request.into(), &JobContext::none())
            })
        },
    ),
    (
        "diff",
        &[&[
            "projectIdA",
            "projectIdB",
            "keyColumns",
            "destination",
            "allowOverwrite",
        ]],
        |store, params| operation(store, params, ops::diff::diff_projects),
    ),
];

fn save_view(
    store: &ProjectsStore,
    payload: ops::view::SaveViewStatePayload,
) -> Result<Option<String>, AppError> {
    let checked = payload.expected_revision.is_some();
    let revision = ops::view::save_view_state(store, payload)?.ok_or_else(|| {
        AppError::Conflict("The saved view changed. Reload before saving again.".into())
    })?;
    Ok(checked.then_some(revision))
}

fn encode(result: impl Serialize) -> Result<Output, Failure> {
    encode_with_warnings(result, Vec::new())
}

fn encode_with_warnings(
    result: impl Serialize,
    warnings: Vec<ProjectWarning>,
) -> Result<Output, Failure> {
    let result = to_raw_value(&result)
        .map_err(|error| Failure::new(protocol_codes::ENCODING_FAILED, error.to_string()))?;
    Ok(Output { result, warnings })
}

fn operation_error(error: AppError) -> Failure {
    Failure::new(error.code().as_str(), error.to_string())
}

fn parse_params<P: DeserializeOwned>(params: Value) -> Result<P, Failure> {
    serde_json::from_value(params)
        .map_err(|error| Failure::new(protocol_codes::INVALID_PARAMS, error.to_string()))
}

fn operation<P: DeserializeOwned, R: Serialize>(
    store: &ProjectsStore,
    params: Value,
    call: impl FnOnce(&ProjectsStore, P) -> Result<R, AppError>,
) -> Result<Output, Failure> {
    let payload = parse_params(params)?;
    encode(call(store, payload).map_err(operation_error)?)
}

fn operation_with_warnings<P: DeserializeOwned, R: Serialize>(
    store: &ProjectsStore,
    params: Value,
    call: impl FnOnce(&ProjectsStore, P) -> Result<(R, Vec<String>), AppError>,
) -> Result<Output, Failure> {
    let payload = parse_params(params)?;
    let (result, warnings) = call(store, payload).map_err(operation_error)?;
    let mut value = serde_json::to_value(result)
        .map_err(|error| Failure::new(protocol_codes::ENCODING_FAILED, error.to_string()))?;
    if let Some(object) = value.as_object_mut() {
        object.remove("warnings");
    }
    encode_with_warnings(
        value,
        warnings
            .into_iter()
            .map(|message| ProjectWarning {
                project_id: None,
                message,
            })
            .collect(),
    )
}

pub(super) fn dispatch(
    store: &ProjectsStore,
    method: &str,
    params: Value,
) -> Result<Output, Failure> {
    let (_, fields, call) = METHODS
        .iter()
        .find(|entry| entry.0 == method)
        .ok_or_else(|| {
            Failure::new(
                protocol_codes::UNKNOWN_METHOD,
                format!("Unknown method: {method}"),
            )
        })?;
    let keys = params.as_object().ok_or_else(|| {
        Failure::new(
            protocol_codes::INVALID_PARAMS,
            "params must be a JSON object.",
        )
    })?;
    if let Some(key) = keys
        .keys()
        .find(|key| fields.iter().all(|group| !group.contains(&key.as_str())))
    {
        return Err(Failure::new(
            protocol_codes::INVALID_PARAMS,
            format!("Unknown parameter for {method}: {key:?}."),
        ));
    }
    check_objects("params", &params)?;
    call(store, params)
}

// Serde also accepts structs as positional arrays, even inside an untagged condition.
fn check_objects(name: &str, value: &Value) -> Result<(), Failure> {
    let fields = value.as_object().ok_or_else(|| {
        Failure::new(
            protocol_codes::INVALID_PARAMS,
            format!("{name} must be a JSON object."),
        )
    })?;
    for (key, field) in fields {
        match key.as_str() {
            "importOptions" | "columnSelection" | "state" | "condition" | "groupPanel"
            | "format" | "range" | "filter" | "selection"
                if !field.is_null() =>
            {
                check_objects(key, field)?
            }
            "children" | "examples" | "path" => {
                if let Some(items) = field.as_array() {
                    for item in items {
                        check_objects(key, item)?;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}
