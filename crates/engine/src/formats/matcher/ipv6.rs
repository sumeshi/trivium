use std::sync::LazyLock;

use crate::{error::AppError, formats::FormatDefinition};

pub(super) fn is_builtin(definition: &FormatDefinition) -> Result<bool, AppError> {
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../../../../definitions/formats/ipv6.json"))
            .expect("valid built-in IPv6 definition")
    });
    super::is_builtin(
        definition,
        &BUILTIN,
        &[
            "fb7809976795097295e00f286c5f885947f647626e2a4e0b35618a005ede575d",
            "44b099f258689f7b2fdc63b6d5d607f5de6ff3e9606e2fe7b75c55c0522fa8ec",
        ],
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
