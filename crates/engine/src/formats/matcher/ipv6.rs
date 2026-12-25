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
