use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use trivium_engine::import::parse_json_value;
use trivium_engine::store::ProjectsStore;
use trivium_engine::version::{require_compatible, CURRENT};

use super::dispatch;

fn empty_params() -> &'static RawValue {
    serde_json::from_str("{}").expect("valid empty params")
}

// Deserializing Value directly can interpret objects with serde_json's
// private keys as numbers or embedded JSON, even in the error recovery path.
fn envelope_field<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<Value>, D::Error> {
    Option::<&RawValue>::deserialize(input)?
        .map(|raw| parse_json_value(raw.get().as_bytes()).map_err(serde::de::Error::custom))
        .transpose()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request<'a> {
    #[serde(default, deserialize_with = "envelope_field")]
    version: Option<Value>,
    #[serde(default, deserialize_with = "envelope_field")]
    id: Option<Value>,
    method: String,
    #[serde(borrow, default = "empty_params")]
    params: &'a RawValue,
}

/// Recover an identifier only when the JSON object has one top-level `id`.
/// Untyped parsing would collapse duplicate keys and echo an ambiguous value.
#[derive(Deserialize)]
struct RecoveredEnvelope {
    #[serde(default, deserialize_with = "envelope_field")]
    id: Option<Value>,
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

pub(super) mod codes {
    pub const INVALID_JSON: &str = "invalid_json";
    pub const INVALID_REQUEST: &str = "invalid_request";
    pub const UNSUPPORTED_VERSION: &str = "unsupported_version";
    pub const UNKNOWN_METHOD: &str = "unknown_method";
    pub const INVALID_PARAMS: &str = "invalid_params";
    pub const REQUEST_TOO_LARGE: &str = "request_too_large";
    pub const ENCODING_FAILED: &str = "encoding_failed";
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Response {
    Success {
        version: &'static str,
        id: Option<Value>,
        ok: bool,
        #[serde(flatten)]
        output: dispatch::Output,
    },
    Error(Value),
}

pub(super) fn error(id: Option<Value>, code: &str, message: &str) -> Response {
    Response::Error(
        json!({"version":CURRENT, "id":id, "ok":false, "error":{"code":code,"message":message}}),
    )
}

fn valid_id(id: &Value) -> bool {
    id.is_string() || id.is_number()
}

pub(super) fn respond(store: &ProjectsStore, line: &[u8]) -> Response {
    // Deserialize the envelope directly so duplicate fields cannot be
    // collapsed into one key before serde validates the request structure.
    let object = line.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{');
    let request: Request<'_> = match serde_json::from_slice(line) {
        Ok(request) if object => request,
        Ok(_) => {
            return error(
                None,
                codes::INVALID_REQUEST,
                "Request must be a JSON object.",
            )
        }
        Err(failure) => {
            let raw = match std::str::from_utf8(line) {
                Ok(raw) => raw,
                Err(syntax) => return error(None, codes::INVALID_JSON, &syntax.to_string()),
            };
            if let Err(syntax) = serde_json::from_str::<serde::de::IgnoredAny>(raw) {
                return error(None, codes::INVALID_JSON, &syntax.to_string());
            }
            // Serde also accepts positional arrays for structs.
            let id = if object {
                serde_json::from_str::<RecoveredEnvelope>(raw)
                    .ok()
                    .and_then(|envelope| envelope.id)
                    .filter(valid_id)
            } else {
                None
            };
            return error(id, codes::INVALID_REQUEST, &failure.to_string());
        }
    };
    if request.id.as_ref().is_some_and(|id| !valid_id(id)) {
        return error(
            None,
            codes::INVALID_REQUEST,
            "id must be a string, number, or null.",
        );
    }
    if request.method != "hello" || request.version.is_some() {
        let Some(version) = request.version.as_ref().and_then(Value::as_str) else {
            return error(
                request.id,
                codes::UNSUPPORTED_VERSION,
                "Specify the client's Trivium version.",
            );
        };
        if let Err(message) = require_compatible("CLI request", version) {
            return error(request.id, codes::UNSUPPORTED_VERSION, &message);
        }
    }
    if !request.params.get().trim_start().starts_with('{') {
        return error(
            request.id,
            codes::INVALID_PARAMS,
            "params must be a JSON object.",
        );
    }
    // Preserve the original parameter text through envelope validation so
    // duplicate keys at any depth are rejected before an operation can run.
    let params = match parse_json_value(request.params.get().as_bytes()) {
        Ok(params) => params,
        Err(failure) => return error(request.id, codes::INVALID_PARAMS, &failure.to_string()),
    };
    match dispatch::dispatch(store, &request.method, params) {
        Ok(output) => Response::Success {
            version: CURRENT,
            id: request.id,
            ok: true,
            output,
        },
        Err(failure) => error(request.id, failure.code, &failure.message),
    }
}
