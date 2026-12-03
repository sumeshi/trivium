use serde::Deserialize;
use serde_json::{json, Value};
use trivium_engine::store::ProjectsStore;

use super::dispatch;

fn version_one() -> u32 {
    1
}
fn empty_params() -> Value {
    json!({})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    #[serde(default = "version_one")]
    version: u32,
    #[serde(default)]
    id: Option<Value>,
    method: String,
    #[serde(default = "empty_params")]
    params: Value,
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

pub(super) fn error(id: Option<Value>, code: &str, message: &str) -> Value {
    json!({"version":1, "id":id, "ok":false, "error":{"code":code,"message":message}})
}

pub(super) fn respond(store: &ProjectsStore, line: &[u8]) -> Value {
    // Deserialize the envelope directly so duplicate fields cannot be
    // collapsed into one key before serde validates the request structure.
    let request: Request = match serde_json::from_slice(line) {
        Ok(request) if line.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{') => {
            request
        }
        Ok(_) => return error(None, "invalid_request", "Request must be a JSON object."),
        Err(failure) => {
            // Recover the identifier only for well-formed JSON, without
            // using the untyped value to dispatch a request.
            return match serde_json::from_slice::<Value>(line) {
                Ok(value) => error(
                    value.get("id").cloned(),
                    "invalid_request",
                    &failure.to_string(),
                ),
                Err(syntax) => error(None, "invalid_json", &syntax.to_string()),
            };
        }
    };
    if request.version != 1 {
        return error(
            request.id,
            "unsupported_version",
            "Only protocol version 1 is supported.",
        );
    }
    if !request.params.is_object() {
        return error(
            request.id,
            "invalid_params",
            "params must be a JSON object.",
        );
    }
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
    match dispatch::dispatch(store, &request.method, request.params) {
        Ok(result) => {
            let mut response = json!({"version":1, "id":request.id, "ok":true});
            // json! would serialize and copy the entire result tree again.
            response["result"] = result;
            response
        }
        Err(failure) => error(request.id, failure.code, &failure.message),
    }
}
