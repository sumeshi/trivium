//! Preserve punctuation inside URL components while still recognizing adjacent URLs.
use std::{borrow::Cow, collections::HashMap, sync::LazyLock};

use regex::Regex;

use super::fields::{is_field_separator, FIELD_NAME, FIELD_SEPARATORS};
use crate::error::AppError;

const SCHEME: &str = r"(?i:h(?:tt|xx)ps?)(?::|\[:\])//";

pub(super) fn starts_with_scheme(value: &str) -> bool {
    static START: LazyLock<Regex> = LazyLock::new(|| Regex::new(&format!(r"\A{SCHEME}")).unwrap());
    START.is_match(value)
}

/// Within a URL, a slash starts the path even when its first segment looks
/// like a CIDR prefix. The usual IP validator checks the raw host and port.
pub(super) fn ip_host_pattern(ipv6: bool) -> String {
    let host = if ipv6 {
        r"\[[0-9A-Fa-f:.]+(?:%[A-Za-z0-9_.-]+)?\]"
    } else {
        r"[0-9][0-9.\[\]{}()]*[0-9]"
    };
    let user = format!(r#"(?:[^\s/?#@"'<>{FIELD_SEPARATORS}]+@)?"#);
    let end = format!(r#"(?:\z|[/?#\s<>"'!(){FIELD_SEPARATORS}])"#);
    format!(
        r"(?:\A|[^\p{{L}}\p{{N}}_]){SCHEME}{user}(?P<url_host>{host}(?:(?::|\[:\])[0-9]{{1,5}})?){end}"
    )
}

pub(super) struct Segments<'a> {
    text: &'a str,
    cursor: usize,
    end: Option<usize>,
    nested_parentheses: Option<NestedParentheses>,
}

impl<'a> Segments<'a> {
    pub(super) fn new(text: &'a str) -> Self {
        Self {
            text,
            cursor: 0,
            end: None,
            nested_parentheses: None,
        }
    }

    pub(super) fn end_at(
        &mut self,
        offset: usize,
        matching: &mut Cow<'_, str>,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<usize, AppError> {
        let len = self.text.len();
        let mut end = match self.end {
            Some(end) => end,
            None => self.next_boundary(matching, check)?,
        };
        while offset >= end && end < len {
            end = self.next_boundary(matching, check)?;
        }
        self.end = Some(end);
        Ok(end)
    }

    fn next_boundary(
        &mut self,
        matching: &mut Cow<'_, str>,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<usize, AppError> {
        // A balanced URL component protects its interior delimiter (for
        // example, /list/(first,https://other.example/path)). The same brackets
        // preceding a URL can wrap a list, so scan their contents in that case.
        static START: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(SCHEME).expect("valid URL scheme"));
        static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
            let field = format!(
                r#"[{FIELD_SEPARATORS}][ \t]*{FIELD_NAME}[ \t]*(?:=[ \t]*(?:{SCHEME}|['"])?|:[ \t]*{SCHEME})"#
            );
            let access_log = r#"\|[1-5][0-9]{2}\|(?:[0-9]+|-)(?:\z|[|\s"'])"#;
            Regex::new(&format!(
                r#"{SCHEME}|\([^\s<>"()]*\)|\[[^\s<>"\[\]]*\]|{field}|{access_log}|'[{FIELD_SEPARATORS}]|[\s<>"()\[\]]"#,
            ))
            .expect("valid URL boundary tokens")
        });
        while let Some(start) = START.find_at(self.text, self.cursor) {
            self.cursor = start.end();
            let labeled = super::fields::field_start(&self.text[..start.start()]).is_some();
            let pipe_log = self.text[..start.start()].trim_end().ends_with('|');
            let mut scanned = start.end();
            let mut in_path = false;
            let mut in_query = false;
            loop {
                let Some(token) = TOKEN.find_at(self.text, self.cursor) else {
                    return Ok(self.text.len());
                };
                self.cursor = token.end();
                match token.as_str().chars().next().expect("nonempty URL token") {
                    'h' | 'H' => {
                        let prefix = &self.text[..token.start()];
                        if let Some(before) = prefix.strip_suffix(is_field_separator) {
                            self.cursor = token.start();
                            return Ok(before.len());
                        }
                    }
                    ch if is_field_separator(ch) => {
                        self.cursor = token.start() + ch.len_utf8();
                        let component = &self.text[scanned..token.start()];
                        scanned = token.start();
                        in_query |= component.contains(['?', '#']);
                        in_path |= in_query || component.contains('/');
                        // HTTP status and byte count in a pipe-delimited access log.
                        if ch == '|' && token.as_str().as_bytes()[1].is_ascii_digit() {
                            if pipe_log || !in_query {
                                return Ok(token.start());
                            }
                            continue;
                        }
                        if !labeled {
                            continue;
                        }
                        // A compact assignment such as ;view=full can be a path parameter.
                        let field = token.as_str();
                        if in_path
                            && ch == ';'
                            && field.ends_with('=')
                            && !field.contains([' ', '\t'])
                        {
                            continue;
                        }
                        return Ok(token.start());
                    }
                    '(' | '[' if token.len() > 1 => {}
                    '(' if self.keep_nested_group(token.start(), matching, check)? => {}
                    _ => break,
                }
            }
        }
        Ok(self.text.len())
    }

    fn keep_nested_group(
        &mut self,
        start: usize,
        matching: &mut Cow<'_, str>,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<bool, AppError> {
        if self
            .nested_parentheses
            .as_ref()
            .is_none_or(|groups| start >= groups.end)
        {
            self.nested_parentheses = Some(nested_parentheses(self.text, start, check)?);
        }
        let Some(&end) = self
            .nested_parentheses
            .as_ref()
            .and_then(|groups| groups.pairs.get(&start))
        else {
            return Ok(false);
        };
        // The original regex handles one balanced component. Mask its inner
        // delimiters in the same segment the matcher sees, keeping byte offsets.
        let interior = start + 1..end - 1;
        let masked = self.text[interior.clone()].replace(['(', ')'], "~");
        matching.to_mut().replace_range(interior, &masked);
        self.cursor = end;
        Ok(true)
    }
}

/// A URL found inside another candidate must not inherit only part of that
/// candidate's parenthesis mask.
pub(super) fn complete_parenthesis_mask(raw: &str, matching: &str) -> bool {
    let mut open = 0usize;
    for (raw, matching) in raw.bytes().zip(matching.bytes()) {
        if raw == matching {
            continue;
        }
        match raw {
            b'(' => open += 1,
            b')' if open > 0 => open -= 1,
            _ => return false,
        }
    }
    open == 0
}

struct NestedParentheses {
    end: usize,
    pairs: HashMap<usize, usize>,
}

fn nested_parentheses(
    text: &str,
    start: usize,
    check: &mut impl FnMut() -> Result<(), AppError>,
) -> Result<NestedParentheses, AppError> {
    let mut open = Vec::new();
    let mut previous_close = 0;
    let mut pairs = HashMap::new();
    // Match each opener once, including malformed sequences. Cache only
    // nested groups, since the regular token scan already handles flat ones.
    for (count, (index, ch)) in text[start..].char_indices().enumerate() {
        if count.is_multiple_of(4096) {
            check()?;
        }
        let position = start + index;
        match ch {
            '(' => open.push(position),
            ')' => {
                if let Some(opening) = open.pop() {
                    if previous_close > opening {
                        pairs.insert(opening, position + 1);
                    }
                    previous_close = position;
                }
            }
            ch if ch.is_whitespace() || matches!(ch, '<' | '>' | '"') => {
                return Ok(NestedParentheses {
                    end: position,
                    pairs,
                });
            }
            _ => {}
        }
    }
    Ok(NestedParentheses {
        end: text.len(),
        pairs,
    })
}
