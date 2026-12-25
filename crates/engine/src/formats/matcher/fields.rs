//! Log field boundaries for built-in formats. Custom regexes see the original cell.
use std::{borrow::Cow, sync::LazyLock};

use regex::Regex;

use super::{email, paths};
use crate::error::AppError;

pub(super) const FIELD_NAME: &str = r"[A-Za-z_][A-Za-z0-9_.-]*(?:\[[A-Za-z0-9_.-]+\])*";
pub(super) const FIELD_SEPARATORS: &str = ",;|、，。；";

pub(super) fn is_field_separator(ch: char) -> bool {
    FIELD_SEPARATORS.contains(ch)
}

/// Inspect the original cell, even if the value regex captured only part
/// of the assignment (as in `fields[src]='alice@example.org'`).
pub(super) fn field_start(prefix: &str) -> Option<usize> {
    static LABEL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(&format!(r"(?:\A|[^A-Za-z0-9_.-])({FIELD_NAME})\z"))
            .expect("valid log field label")
    });
    let text = prefix
        .trim_end_matches([' ', '\t'])
        .strip_suffix(['=', ':'])?
        .trim_end_matches([' ', '\t']);
    // Bound the backwards search to the current assignment.
    let tail = text
        .rsplit(|ch: char| matches!(ch, '=' | ':') || ch.is_whitespace())
        .next()?;
    let name = LABEL.captures(tail)?.get(1)?;
    Some(text.len() - name.len())
}

/// Mask only separators, keeping byte offsets into the unmodified evidence.
pub(super) fn prepare(
    input: &mut Cow<'_, str>,
    text: &str,
    kind: &str,
    check: &mut impl FnMut() -> Result<(), AppError>,
) -> Result<(), AppError> {
    // Encoded payloads may end with '=' padding. Hashes already stop at punctuation.
    if kind.starts_with("hash-") || matches!(kind, "base64" | "powershell-encoded") {
        return Ok(());
    }
    if (text.contains('>') && (text.contains("->") || text.contains("=>"))) || text.contains("<-") {
        mask_arrows(input, text, kind, check)?;
    }
    if kind.ends_with("-path") && text.contains(['=', ':']) && text.contains(is_field_separator) {
        paths::separate_fields(input, text, check)?;
    }
    if kind == "email" {
        // A URL cannot span whitespace. Avoid parsing unrelated links in the same cell.
        let candidate = |word: &str| {
            word.rsplit_once('@')
                .is_some_and(|(prefix, _)| prefix.contains("//"))
        };
        if candidate(text) && text.split_ascii_whitespace().any(candidate) {
            email::separate_url_fields(input, text, check)?;
        }
    }
    Ok(())
}

fn mask_arrows(
    input: &mut Cow<'_, str>,
    text: &str,
    kind: &str,
    check: &mut impl FnMut() -> Result<(), AppError>,
) -> Result<(), AppError> {
    static TOKENS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"<->|->|<-|=>|[<>\r\n]").unwrap());
    let mut tokens = TOKENS.find_iter(text).peekable();
    let mut in_angles = false;
    let ends_field = |end| {
        let rest: &str = &text[end..];
        rest.is_empty()
            || rest.starts_with(|ch: char| {
                ch.is_whitespace()
                    || is_field_separator(ch)
                    || matches!(ch, '.' | '!' | '?' | ')' | ']' | '}' | '"' | '\'')
            })
    };
    let closes_angle = |next: &regex::Match<'_>| next.as_str() == ">" && ends_field(next.end());
    let mut count = 0usize;
    while let Some(token) = tokens.next() {
        if count.is_multiple_of(256) {
            check()?;
        }
        count += 1;
        // Only a closing bracket can own a trailing '-' or '='. Arrows
        // between values inside the same brackets still separate them.
        let pos = match token.as_str() {
            "<" => {
                in_angles = true;
                continue;
            }
            "->" | "=>" if !in_angles || !ends_field(token.end()) => token.start(),
            "<-" if !in_angles && tokens.peek().is_some_and(closes_angle) => continue,
            "<-" | "<->" => token.start() + 1,
            _ => {
                in_angles = false;
                continue;
            }
        };
        if token.start() > 0 && token.end() < text.len() {
            input.to_mut().replace_range(pos..pos + 1, ">");
            // Registry keys can contain spaces, including padding before an arrow.
            if kind == "registry-path" {
                let end = text[..token.start()].trim_end_matches([' ', '\t']).len();
                if end < token.start() {
                    input.to_mut().replace_range(end..end + 1, ">");
                }
            }
        }
    }
    Ok(())
}
