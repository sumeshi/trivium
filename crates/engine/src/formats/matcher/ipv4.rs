use std::sync::LazyLock;

use crate::{error::AppError, formats::FormatDefinition};

pub(super) fn is_builtin(definition: &FormatDefinition) -> Result<bool, AppError> {
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../../../../definitions/formats/ipv4.json"))
            .expect("valid built-in IPv4 definition")
    });
    super::is_builtin(
        definition,
        &BUILTIN,
        &["272ad8c0d683d4e1c0b587315abcf7422ead345e05539b3b2eea9c9577a742ea"],
    )
}
