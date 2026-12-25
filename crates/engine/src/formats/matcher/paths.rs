use std::{ops::Range, sync::LazyLock};

use regex::Regex;

use super::{FormatOccurrence, FormatOccurrences};
use crate::{error::AppError, formats::FormatDefinition};

pub(super) const QUOTED_CAPTURES: [&str; 2] = ["path_in_double_quotes", "path_in_single_quotes"];

/// Balanced quotes establish the path boundaries independently of whitespace
/// and file extensions. Keep the usual pattern for unquoted paths.
pub(super) fn quoted_pattern(definition: &FormatDefinition) -> Result<Option<String>, AppError> {
    // An obsolete snapshot would otherwise silently lose quoted-path matching.
    const OLD_WINDOWS: &str = "0a1442791c5d3642f65ec15bc5af4aeed4aeb9131e3d55226b96a7b66b6b15bb";
    const OLD_UNC: &str = "7e5c0272e077069618bfba0c476cfb4e30a2d7f9bec67fa582ca78fac23a2754";
    const OLD_POSIX: &str = "9a018900059b194cfd54819eede75d5d3a0b66cdd0c748fb9013c8cd0a72958c";
    let (prefix, posix) = if super::is_builtin(definition, &WINDOWS, &[OLD_WINDOWS])? {
        (r"[A-Za-z]:\\", false)
    } else if super::is_builtin(definition, &UNC, &[OLD_UNC])? {
        (r"\\\\[^\\\s\x22\x27<>|:/]+\\", false)
    } else if super::is_builtin(definition, &POSIX, &[OLD_POSIX])? {
        ("/", true)
    } else {
        return Ok(None);
    };
    let quoted = |name, quote| {
        let body = if posix {
            let component = format!(r"[^\x00\r\n/{quote}]+");
            format!("{component}(?:/{component})*/?")
        } else {
            format!(r"[^\x00-\x1F\x22<>|:*?/{quote}]+")
        };
        format!("{quote}(?P<{name}>{prefix}{body}){quote}")
    };
    Ok(Some(format!(
        "{}|{}",
        quoted(QUOTED_CAPTURES[0], r"\x22"),
        quoted(QUOTED_CAPTURES[1], r"\x27"),
    )))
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::CompiledFormat;

    fn check(definition: &FormatDefinition, text: &str, expected: &[&str]) {
        let matcher = CompiledFormat::new(definition).unwrap();
        let found = matcher.occurrences(text).collect::<Vec<_>>();
        assert!(
            found
                .iter()
                .map(|hit| hit.value)
                .eq(expected.iter().copied()),
            "{found:?}"
        );
        for hit in found {
            assert_eq!(&text[hit.start..hit.end], hit.value);
            assert!(matcher.has_match(text, Some(hit.value)));
        }
    }

    #[test]
    fn path_lists_keep_internal_punctuation_and_exact_spans() {
        check(
            &POSIX,
            r#"日本 /var/log/auth.log,/var/log/audit.log;/tmp/一, /tmp/二 (/tmp/a(1)) [/tmp/a,b] /tmp/a;b "/tmp/a,/tmp/b" '/tmp/x,' "#,
            &[
                "/var/log/auth.log",
                "/var/log/audit.log",
                "/tmp/一",
                "/tmp/二",
                "/tmp/a(1)",
                "/tmp/a,b",
                "/tmp/a;b",
                "/tmp/a,/tmp/b",
                "/tmp/x,",
            ],
        );
        check(
            &POSIX,
            r#"(/a,/b,/c) (/tmp/test(2)), /tmp/x(y) "/tmp/a,/tmp/b" "#,
            &[
                "/a",
                "/b",
                "/c",
                "/tmp/test(2)",
                "/tmp/x(y)",
                "/tmp/a,/tmp/b",
            ],
        );
        check(
            &WINDOWS,
            r#"Opened (C:\Temp\data) C:\Temp\data, file=note.txt C:\Temp\a,b.txt "C:\Temp\a, file=note.txt""#,
            &[
                r"C:\Temp\data",
                r"C:\Temp\data",
                r"C:\Temp\a,b.txt",
                r"C:\Temp\a, file=note.txt",
            ],
        );
        check(
            &UNC,
            r#"[\\host\share\dir] \\host\share\data; file=note.txt "\\host\share\dir)""#,
            &[
                r"\\host\share\dir",
                r"\\host\share\data",
                r"\\host\share\dir)",
            ],
        );
    }
}
