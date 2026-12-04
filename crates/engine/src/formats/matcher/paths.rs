use std::sync::LazyLock;

use crate::formats::FormatDefinition;

pub(super) const QUOTED_CAPTURES: [&str; 2] = ["path_in_double_quotes", "path_in_single_quotes"];

/// Balanced quotes establish the path boundaries independently of whitespace
/// and file extensions. Keep the usual pattern for unquoted paths.
pub(super) fn quoted_pattern(definition: &FormatDefinition) -> Option<String> {
    let (prefix, posix) = [
        (&*WINDOWS, r"[A-Za-z]:\\", false),
        (&*UNC, r"\\\\[^\\\s\x22\x27<>|:/]+\\", false),
        (&*POSIX, "/", true),
    ]
    .into_iter()
    .find_map(|(builtin, prefix, posix)| {
        super::matches_builtin_pattern(definition, builtin).then_some((prefix, posix))
    })?;
    let quoted = |name, quote| {
        let body = if posix {
            let component = format!(r"[^\x00\r\n/{quote}]+");
            format!("{component}(?:/{component})*/?")
        } else {
            format!(r"[^\x00-\x1F\x22<>|:*?/{quote}]+")
        };
        format!("{quote}(?P<{name}>{prefix}{body}){quote}")
    };
    Some(format!(
        "{}|{}",
        quoted(QUOTED_CAPTURES[0], r"\x22"),
        quoted(QUOTED_CAPTURES[1], r"\x27"),
    ))
}

static WINDOWS: LazyLock<FormatDefinition> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../../../definitions/formats/windows-path.json"
    ))
    .expect("valid built-in Windows path definition")
});

static UNC: LazyLock<FormatDefinition> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../../../definitions/formats/unc-path.json"
    ))
    .expect("valid built-in UNC path definition")
});

static POSIX: LazyLock<FormatDefinition> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../../../definitions/formats/posix-path.json"
    ))
    .expect("valid built-in POSIX path definition")
});
