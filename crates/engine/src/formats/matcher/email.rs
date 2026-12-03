use std::sync::LazyLock;

use crate::formats::FormatDefinition;

pub(super) fn builtin_pattern(definition: &FormatDefinition) -> Option<&'static str> {
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!(
            "../../../../../definitions/formats/email.json"
        ))
        .expect("valid built-in email definition")
    });
    super::builtin_pattern(
        definition,
        &BUILTIN,
        &["ede201b91558f403b3cc812dbff24a3efcaf619071f230745bb615a01f5dfba8"],
    )
}
