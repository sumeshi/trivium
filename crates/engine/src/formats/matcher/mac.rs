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
