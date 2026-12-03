use std::sync::LazyLock;

use crate::formats::FormatDefinition;

pub(super) fn builtin_pattern(definition: &FormatDefinition) -> Option<&'static str> {
    if definition.id != "mac" {
        return None;
    }
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../../../../definitions/formats/mac.json"))
            .expect("valid built-in MAC definition")
    });
    super::builtin_pattern(
        definition,
        &BUILTIN,
        &["1789c5ce499f5197dcf0fd5a6b57b5532c629f695e341940b531c5aa8d17002c"],
    )
}

pub(super) fn accepts_boundary(leading: &str) -> bool {
    let Some(prefix) = leading.strip_suffix(':') else {
        return true;
    };
    // Allow a label such as `srcmac:`. An address-like preceding component
    // instead belongs to the same candidate, such as a seventh octet.
    let label = prefix
        .rsplit(|ch: char| !ch.is_alphanumeric() && !matches!(ch, '_' | '.' | '-'))
        .next()
        .unwrap_or_default();
    label
        .chars()
        .any(|ch| ch.is_alphabetic() && !ch.is_ascii_hexdigit())
}
