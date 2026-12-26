//! Advisory condition input checks using the query engine's parsers.
//!
//! The caller already has the column kind from the loaded case profile. Input
//! validation never opens evidence, changes a condition, or normalizes source
//! strings. In particular, equality remains an exact textual comparison.
use serde::{Deserialize, Serialize};

use crate::{
    analysis::datetime::parse_datetime_nanos,
    condition::{Condition, Node, Op, PreparedNode},
    error::AppError,
    number::ExactNumber,
};

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct ValidateConditionValuesPayload {
    pub kind: String,
    pub op: Op,
    pub values: Vec<String>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct ConditionValueValidation {
    pub valid: bool,
    pub error: Option<String>,
    /// Decimal nanoseconds, never a JavaScript number or rewritten input.
    pub parsed_nanos: Option<String>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct ConditionValuesValidation {
    pub valid: bool,
    pub hint: Option<String>,
    pub values: Vec<ConditionValueValidation>,
}

const DATETIME_HINT: &str = "Use a year-first date (-, /, or .) or an English month with a four-digit year. Both support date-only values. Use up to 9 fractional digits after a dot or comma. Zones include Z, UTC, GMT and ±HH:mm or ±HHmm. The default is UTC. Apache timestamps require a numeric offset.";

/// Checks what a condition value means without evaluating or reading rows.
/// The result is advisory: it does not change existing query semantics.
pub fn validate_condition_values(
    payload: ValidateConditionValuesPayload,
) -> Result<ConditionValuesValidation, AppError> {
    if !matches!(
        payload.kind.as_str(),
        "null" | "int" | "float" | "datetime" | "string"
    ) {
        return Err(AppError::InvalidInput(
            "Unknown condition column kind.".into(),
        ));
    }
    let ordered = matches!(payload.op, Op::Gt | Op::Ge | Op::Lt | Op::Le);
    let hint = match (payload.op, payload.kind.as_str()) {
        (Op::Kind, _) => "Matches the source type of each cell.".into(),
        (Op::Regex, _) => "Use a Rust regular expression. Patterns are case-sensitive unless a flag such as (?i) is included.".into(),
        (_, "datetime") if ordered => DATETIME_HINT.into(),
        (Op::Eq | Op::Ne | Op::In, "datetime") => "Equality compares the original timestamp text exactly, including its time zone and fractional digits. Use <, ≤, > or ≥ to compare instants.".into(),
        (_, "int" | "float") if ordered => "Enter a finite number: integers, decimals and exponent notation keep their full precision.".into(),
        (_, _) if ordered => "Ordered comparisons require an exact number or a recognized datetime. Text is not sorted lexicographically by these conditions.".into(),
        (Op::Contains | Op::StartsWith | Op::EndsWith, _) => "Matches text without case sensitivity; this is not a numeric or datetime comparison.".into(),
        _ => "Matches the original text exactly. Empty text, null and missing values remain distinct.".into(),
    };
    let values: Vec<_> = payload
        .values
        .iter()
        .map(|value| {
            let mut parsed_nanos = None;
            let error = if matches!(payload.op, Op::Regex | Op::Kind) {
                let node = Node::Condition(Condition {
                    column: "value".into(),
                    op: payload.op,
                    values: vec![value.clone()],
                    negated: false,
                });
                PreparedNode::prepare(&node)
                    .err()
                    .map(|error| error.to_string())
            } else if ordered {
                match payload.kind.as_str() {
                    "datetime" => {
                        parsed_nanos =
                            parse_datetime_nanos(value.trim()).map(|nanos| nanos.to_string());
                        parsed_nanos.is_none().then(|| {
                            "Enter a recognized date/time within the engine's nanosecond range."
                                .into()
                        })
                    }
                    "int" | "float" => ExactNumber::parse(value.trim())
                        .is_none()
                        .then(|| "Enter a finite number (integer, decimal or exponent).".into()),
                    _ => {
                        parsed_nanos =
                            parse_datetime_nanos(value.trim()).map(|nanos| nanos.to_string());
                        (ExactNumber::parse(value.trim()).is_none() && parsed_nanos.is_none())
                            .then(|| "Enter an exact number or a recognized date/time.".into())
                    }
                }
            } else {
                None
            };
            ConditionValueValidation {
                valid: error.is_none(),
                error,
                parsed_nanos,
            }
        })
        .collect();
    Ok(ConditionValuesValidation {
        valid: !values.is_empty() && values.iter().all(|value| value.valid),
        hint: Some(if values.is_empty() {
            "Enter at least one condition value.".into()
        } else {
            hint
        }),
        values,
    })
}
