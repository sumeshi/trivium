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

/// Recover an identifier only when the JSON object has one top-level `id`.
/// Untyped parsing would collapse duplicate keys and echo an ambiguous value.
struct RecoveredEnvelope {
    id: Option<Value>,
}

impl<'de> Deserialize<'de> for RecoveredEnvelope {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct RecoveredVisitor;

        impl<'de> serde::de::Visitor<'de> for RecoveredVisitor {
            type Value = RecoveredEnvelope;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("a JSON value")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut id = None;
                let mut duplicate = false;
                while let Some(key) = map.next_key::<String>()? {
                    if key == "id" {
                        let value = map.next_value::<Value>()?;
                        if id.is_some() || duplicate {
                            duplicate = true;
                            id = None;
                        } else {
                            id = Some(value);
                        }
                    } else {
                        let _: serde::de::IgnoredAny = map.next_value()?;
                    }
                }
                Ok(RecoveredEnvelope {
                    id: if duplicate { None } else { id },
                })
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(RecoveredEnvelope { id: None })
            }

            fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
                Ok(RecoveredEnvelope { id: None })
            }
            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(RecoveredEnvelope { id: None })
            }
            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(RecoveredEnvelope { id: None })
            }
            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(RecoveredEnvelope { id: None })
            }
            fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                Ok(RecoveredEnvelope { id: None })
            }
            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(RecoveredEnvelope { id: None })
            }
        }

        deserializer.deserialize_any(RecoveredVisitor)
    }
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

fn valid_id(id: &Value) -> bool {
    id.is_null() || id.is_string() || id.is_number()
}

pub(super) fn respond(store: &ProjectsStore, line: &[u8]) -> Response {
    // Deserialize the envelope directly so duplicate fields cannot be
    // collapsed into one key before serde validates the request structure.
    let request: Request<'_> = match serde_json::from_slice(line) {
        Ok(request) if line.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{') => {
            request
        }
        Ok(_) => {
            return error(
                None,
                codes::INVALID_REQUEST,
                "Request must be a JSON object.",
            )
        }
        Err(failure) => {
            // Recover the identifier only for well-formed JSON with a single
            // top-level id, without using the untyped value to dispatch a request.
            return match serde_json::from_slice::<RecoveredEnvelope>(line) {
                Ok(envelope) => error(
                    envelope.id.filter(valid_id),
                    codes::INVALID_REQUEST,
                    &failure.to_string(),
                ),
                Err(syntax) => error(None, codes::INVALID_JSON, &syntax.to_string()),
            };
        }
    };
    if request.id.as_ref().is_some_and(|id| !valid_id(id)) {
        return error(
            None,
            codes::INVALID_REQUEST,
            "id must be a string, number, or null.",
        );
    }
    if request.version != 1 {
        return error(
            request.id,
            codes::UNSUPPORTED_VERSION,
            "Only protocol version 1 is supported.",
        );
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
            version: 1,
            id: request.id,
            ok: true,
            output,
        },
        Err(failure) => error(request.id, failure.code, &failure.message),
    }
}
