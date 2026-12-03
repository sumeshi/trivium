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

pub(super) fn accepts_boundary(leading: &str, value: &str) -> bool {
    let Some(prefix) = leading.strip_suffix(':') else {
        return true;
    };
    if !value.starts_with('[') || prefix.ends_with(':') {
        return false;
    }

    // The colon after an address introduces a port or continues a bare
    // address. A malformed value there must not yield a separate IPv6 hit.
    let preceding = prefix
        .strip_suffix(']')
        .and_then(|text| text.rsplit_once('[').map(|(_, inner)| inner))
        .unwrap_or(prefix);
    let zone = preceding
        .trim_end_matches(|ch: char| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'));
    let address = zone.strip_suffix('%').unwrap_or(preceding);
    let boundary =
        address.trim_end_matches(|ch: char| ch.is_ascii_hexdigit() || ch == ':' || ch == '.');
    !address[boundary.len()..].contains(':')
}
