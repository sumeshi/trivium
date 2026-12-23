use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use trivium_engine::import::parse_json_value;
use trivium_engine::store::ProjectsStore;

use super::dispatch;

fn version_one() -> u32 {
    1
}
fn empty_params() -> &'static RawValue {
    serde_json::from_str("{}").expect("valid empty params")
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request<'a> {
    #[serde(default = "version_one")]
    version: u32,
    #[serde(default)]
    id: Option<Value>,
    method: String,
    #[serde(borrow, default = "empty_params")]
    params: &'a RawValue,
}

pub(super) struct Failure {
    pub code: &'static str,
    pub message: String,
}

impl Failure {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Response {
    Success {
        version: u8,
        id: Option<Value>,
        ok: bool,
        #[serde(flatten)]
        output: dispatch::Output,
    },
    Error(Value),
}

pub(super) fn error(id: Option<Value>, code: &str, message: &str) -> Response {
    Response::Error(
        json!({"version":1, "id":id, "ok":false, "error":{"code":code,"message":message}}),
    )
}

pub(super) fn respond(store: &ProjectsStore, line: &[u8]) -> Response {
    // Deserialize the envelope directly so duplicate fields cannot be
    // collapsed into one key before serde validates the request structure.
    let request: Request<'_> = match serde_json::from_slice(line) {
        Ok(request) if line.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{') => {
            request
        }
        Ok(_) => return error(None, "invalid_request", "Request must be a JSON object."),
        Err(failure) => {
            // Recover the identifier only for well-formed JSON, without
            // using the untyped value to dispatch a request.
            return match serde_json::from_slice::<Value>(line) {
                Ok(value) => error(
                    value
                        .get("id")
                        .filter(|id| id.is_null() || id.is_string() || id.is_number())
                        .cloned(),
                    "invalid_request",
                    &failure.to_string(),
                ),
                Err(syntax) => error(None, "invalid_json", &syntax.to_string()),
            };
        }
    };
    if request
        .id
        .as_ref()
        .is_some_and(|id| !id.is_null() && !id.is_string() && !id.is_number())
    {
        return error(
            None,
            "invalid_request",
            "id must be a string, number, or null.",
        );
    }
    if request.version != 1 {
        return error(
            request.id,
            "unsupported_version",
            "Only protocol version 1 is supported.",
        );
    }
    if !request.params.get().trim_start().starts_with('{') {
        return error(
            request.id,
            "invalid_params",
            "params must be a JSON object.",
        );
    }
    // Preserve the original parameter text through envelope validation so
    // duplicate keys at any depth are rejected before an operation can run.
    let params = match parse_json_value(request.params.get().as_bytes()) {
        Ok(params) => params,
        Err(failure) => return error(request.id, "invalid_params", &failure.to_string()),
    };
    match dispatch::dispatch(store, &request.method, params) {
        Ok(output) => Response::Success {
            version: 1,
            id: request.id,
            ok: true,
            output,
        },
        Err(failure) => error(request.id, failure.code, &failure.message),
    }
}
