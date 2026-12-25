//! Preserve punctuation inside URL components while still recognizing adjacent URLs.
use std::{collections::HashMap, sync::LazyLock};

use regex::Regex;

use crate::{error::AppError, formats::FormatDefinition};

pub(super) fn is_builtin(definition: &FormatDefinition) -> Result<bool, AppError> {
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../../../../definitions/formats/url.json"))
            .expect("valid built-in URL definition")
    });
    const PREVIOUS_PATTERNS: [&str; 4] = [
        "732b3ee502fe9142de9caf7dfa05b89b196d4e48701f5def2171cdb532ea3634",
        "503a5128379827604a31b39a80a90d2e5025cb6cd0ab37d44bb23b7b627e7d6b",
        "e31c684a6b1a2d0543880e82493b5b9e94851f1dbf4166658634af1715744471",
        "47378d6275edbc7f84f08d6b95d7023b463a2175c3eacd9685ab98b152854f74",
    ];
    super::is_builtin(definition, &BUILTIN, &PREVIOUS_PATTERNS)
}

pub(super) struct Segments<'a> {
    text: &'a str,
    cursor: usize,
    in_url: bool,
    labeled: bool,
    end: Option<usize>,
    nested_parentheses: Option<NestedParentheses>,
    matching_text: Option<String>,
}

impl<'a> Segments<'a> {
    pub(super) fn new(text: &'a str) -> Self {
        Self {
            text,
            cursor: 0,
            in_url: false,
            labeled: false,
            end: None,
            nested_parentheses: None,
            matching_text: None,
        }
    }

    pub(super) fn matching_text(&self) -> &str {
        self.matching_text.as_deref().unwrap_or(self.text)
    }

    pub(super) fn end_at(
        &mut self,
        offset: usize,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<usize, AppError> {
        let len = self.text.len();
        let mut end = match self.end {
            Some(end) => end,
            None => self.next_boundary(check)?,
        };
        while offset >= end && end < len {
            end = self.next_boundary(check)?;
        }
        self.end = Some(end);
        Ok(end)
    }

    fn next_boundary(
        &mut self,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<usize, AppError> {
        // A balanced URL component protects its interior delimiter (for
        // example, /list/(first,https://other.example/path)). The same brackets
        // preceding a URL can wrap a list, so scan their contents in that case.
        const SCHEME: &str = r"(?i:h(?:tt|xx)ps?)(?::|\[:\])//";
        static START: LazyLock<Regex> =
            LazyLock::new(|| Regex::new(SCHEME).expect("valid URL scheme"));
        static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(&format!(
                r#"{SCHEME}|\([^\s<>"()]*\)|\[[^\s<>"\[\]]*\]|[\s<>"()\[\]]"#,
            ))
            .expect("valid URL boundary tokens")
        });
        loop {
            if !self.in_url {
                let Some(start) = START.find_at(self.text, self.cursor) else {
                    return Ok(self.text.len());
                };
                self.cursor = start.end();
                self.in_url = true;
                self.labeled = super::before_field(&self.text[..start.start()]).is_some();
            }
            let Some(token) = TOKEN.find_at(self.text, self.cursor) else {
                return Ok(self.text.len());
            };
            self.cursor = token.end();
            match token.as_str().chars().next().expect("nonempty URL token") {
                'h' | 'H' => {
                    // A comma followed by key= can be URL content. Treat it
                    // as a field separator only when both URLs have labels.
                    let prefix = &self.text[..token.start()];
                    let field = if self.labeled {
                        super::before_field(prefix)
                    } else {
                        None
                    };
                    if let Some(before) = field
                        .unwrap_or(prefix)
                        .strip_suffix([',', ';', '|', '、', '，', '。', '；'])
                    {
                        self.labeled = field.is_some();
                        return Ok(before.len());
                    }
                }
                '(' | '[' if token.len() > 1 => {}
                '(' => self.in_url = self.keep_nested_group(token.start(), check)?,
                _ => self.in_url = false,
            }
        }
    }

    fn keep_nested_group(
        &mut self,
        start: usize,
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
        self.matching_text
            .get_or_insert_with(|| self.text.to_owned())
            .replace_range(interior, &masked);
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
