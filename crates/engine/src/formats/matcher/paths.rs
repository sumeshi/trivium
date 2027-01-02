use std::{borrow::Cow, ops::Range, sync::LazyLock};

use regex::Regex;

use super::{
    fields::{FIELD_NAME, FIELD_SEPARATORS},
    FormatOccurrence, FormatOccurrences,
};
use crate::error::AppError;

pub(super) const QUOTED_CAPTURES: [&str; 2] = ["path_in_double_quotes", "path_in_single_quotes"];
const REGISTRY: &str = r"(?i:HK(?:LM|CU|CR|U|CC|EY_(?:LOCAL_MACHINE|CURRENT_USER|CLASSES_ROOT|USERS|CURRENT_CONFIG)))\\";

fn field_root() -> String {
    format!(r#"(?:/|(?:[A-Za-z]:|\\\\[^\\\s"'<>|:/]+)\\|{REGISTRY})"#)
}

/// Skip quoted paths as a unit. An assignment inside a filename is ambiguous
/// unless the next field itself starts with a path.
pub(super) fn separate_fields(
    input: &mut Cow<'_, str>,
    text: &str,
    check: &mut impl FnMut() -> Result<(), AppError>,
) -> Result<(), AppError> {
    static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
        let root = field_root();
        let field = format!(r"[{FIELD_SEPARATORS}][ \t]*(?:{FIELD_NAME}|\p{{L}}[\w.-]*)[ \t]*[=:]");
        Regex::new(&format!(r#""{root}[^"\r\n]*"|'{root}[^'\r\n]*'|{field}"#)).unwrap()
    });
    static START: LazyLock<Regex> = LazyLock::new(|| {
        let root = field_root();
        Regex::new(&format!(r#"\A[ \t]*(?:["']{root}|{root}[^\s"'/<>|])"#)).unwrap()
    });
    for (index, token) in TOKEN.find_iter(text).enumerate() {
        if index.is_multiple_of(256) {
            check()?;
        }
        if !token.as_str().starts_with(['"', '\'']) && START.is_match(&text[token.end()..]) {
            input
                .to_mut()
                .replace_range(token.range(), &"|".repeat(token.len()));
        }
    }
    Ok(())
}

/// Balanced quotes establish the path boundaries independently of whitespace
/// and file extensions. Keep the usual pattern for unquoted paths.
pub(super) fn quoted_pattern(builtin: Option<&str>) -> Option<String> {
    let kind = builtin?;
    let prefix = match kind {
        "windows-path" => r"[A-Za-z]:\\",
        "unc-path" => r"\\\\[^\\\s\x22\x27<>|:/]+\\",
        "posix-path" => "/",
        "registry-path" => REGISTRY,
        _ => return None,
    };
    let quoted = |name, quote| {
        let body = match kind {
            "posix-path" => {
                let component = format!(r"[^\x00\r\n/{quote}]+");
                format!("{component}(?:/{component})*/?")
            }
            "registry-path" => format!(r"[^\x00\r\n{quote}]+"),
            _ => format!(r"[^\x00-\x1F\x22<>|:*?/{quote}]+"),
        };
        format!("{quote}(?P<{name}>{prefix}{body}){quote}")
    };
    Some(format!(
        "{}|{}",
        quoted(QUOTED_CAPTURES[0], r"\x22"),
        quoted(QUOTED_CAPTURES[1], r"\x27"),
    ))
}

// Exclude </tag> without losing input redirections such as </tmp/input.
pub(super) fn is_closing_tag(text: &str, range: &Range<usize>) -> bool {
    text[..range.start].ends_with('<')
        && text[range.clone()]
            .strip_prefix('/')
            .is_some_and(|name| !name.contains('/'))
        && text[range.end..].trim_start().starts_with('>')
}

impl<'a> FormatOccurrences<'a> {
    pub(super) fn unquoted_path(&mut self, range: Range<usize>) -> FormatOccurrence<'a> {
        let start = range.start;
        let before = &self.text[..start];
        let mut path = &self.text[range.clone()];
        if path.starts_with('/') {
            if self.text[range.end..].starts_with(char::is_whitespace) {
                path = path.trim_end_matches([',', ';']);
            }
            // A list can occupy one capture. Consume its tail without rescanning the cell.
            if let Some(split) = path
                .as_bytes()
                .windows(3)
                .position(|w| matches!(w, [b',' | b';', b'/', _]))
                .filter(|&index| index > 1)
            {
                let list_end = start + unwrap_path(before, path).len();
                self.path_tail = Some(start + split + 1..list_end);
                path = &path[..split];
            }
        } else if path.contains([',', ';']) {
            // The Windows extension alternative can consume the next log field.
            static FIELD: LazyLock<Regex> =
                LazyLock::new(|| Regex::new(r"[,;]\s+[\w.-]+=").unwrap());
            if let Some(field) = FIELD.find(path) {
                path = &path[..field.start()];
                self.offset = start + field.start();
            }
        }
        let value = unwrap_path(before, path);
        FormatOccurrence {
            value,
            start,
            end: start + value.len(),
        }
    }
}

fn unwrap_path<'a>(before: &str, path: &'a str) -> &'a str {
    let (open, close) = match before.as_bytes().last() {
        Some(b'(') => ('(', ')'),
        Some(b'[') => ('[', ']'),
        Some(b'{') => ('{', '}'),
        _ => return path,
    };
    if path.ends_with(close) && path.matches(close).count() > path.matches(open).count() {
        return &path[..path.len() - 1];
    }
    path
}
