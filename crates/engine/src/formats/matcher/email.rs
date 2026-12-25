use std::{ops::Range, sync::LazyLock};

use crate::{error::AppError, formats::FormatDefinition};

pub(super) fn is_builtin(definition: &FormatDefinition) -> Result<bool, AppError> {
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!(
            "../../../../../definitions/formats/email.json"
        ))
        .expect("valid built-in email definition")
    });
    super::is_builtin(
        definition,
        &BUILTIN,
        &["ede201b91558f403b3cc812dbff24a3efcaf619071f230745bb615a01f5dfba8"],
    )
}

pub(super) fn address_start(text: &str, value: Range<usize>) -> usize {
    // Both apostrophes and equals signs are valid in a local part. Only
    // unwrap a paired quote at the start or immediately after a field label.
    if !text[value.end..].starts_with('\'') {
        return value.start;
    }
    match text[value.clone()].split_once('\'') {
        Some((prefix, _)) if prefix.is_empty() || super::before_field(prefix) == Some("") => {
            value.start + prefix.len() + 1
        }
        _ => value.start,
    }
}
