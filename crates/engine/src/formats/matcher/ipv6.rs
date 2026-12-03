use std::sync::LazyLock;

use crate::formats::FormatDefinition;

pub(super) fn builtin_pattern(definition: &FormatDefinition) -> Option<&'static str> {
    if definition.id != "ipv6" {
        return None;
    }
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../../../../definitions/formats/ipv6.json"))
            .expect("valid built-in IPv6 definition")
    });
    super::builtin_pattern(
        definition,
        &BUILTIN,
        &["44b099f258689f7b2fdc63b6d5d607f5de6ff3e9606e2fe7b75c55c0522fa8ec"],
    )
}
