//! Keep comma and semicolon in URL paths while still recognizing adjacent URLs.
use std::sync::LazyLock;

use regex::Regex;
use sha2::{Digest, Sha256};

use crate::formats::FormatDefinition;

pub(super) fn builtin_pattern(definition: &FormatDefinition) -> Option<&'static str> {
    if definition.id != "url" {
        return None;
    }
    static BUILTIN: LazyLock<FormatDefinition> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../../../../../definitions/formats/url.json"))
            .expect("valid built-in URL definition")
    });
    if definition.validation != BUILTIN.validation || definition.value_group != BUILTIN.value_group
    {
        return None;
    }
    // Recognize the shipped pattern embedded in saved views and presets.
    // Definitions with a custom expression keep that expression.
    const PREVIOUS_PATTERNS: [&str; 2] = [
        "503a5128379827604a31b39a80a90d2e5025cb6cd0ab37d44bb23b7b627e7d6b",
        "e31c684a6b1a2d0543880e82493b5b9e94851f1dbf4166658634af1715744471",
    ];
    let builtin = definition.pattern == BUILTIN.pattern
        || PREVIOUS_PATTERNS
            .contains(&format!("{:x}", Sha256::digest(definition.pattern.as_bytes())).as_str());
    builtin.then_some(BUILTIN.pattern.as_str())
}

pub(super) struct Segments<'a> {
    text: &'a str,
    cursor: usize,
    in_url: bool,
    end: Option<usize>,
}

impl<'a> Segments<'a> {
    pub(super) fn new(text: &'a str) -> Self {
        Self {
            text,
            cursor: 0,
            in_url: false,
            end: None,
        }
    }

    pub(super) fn end_at(&mut self, offset: usize) -> usize {
        let len = self.text.len();
        let mut end = self.end.unwrap_or_else(|| self.next_boundary());
        while offset >= end && end < len {
            end = self.next_boundary();
        }
        self.end = Some(end);
        end
    }

    fn next_boundary(&mut self) -> usize {
        // A balanced URL component protects its interior delimiter (for
        // example, /list/(first,https://other.example/path)). The same brackets
        // preceding a URL can wrap a list, so scan their contents in that case.
        const SCHEME: &str = r"[,;]?(?i:h(?:tt|xx)ps?)(?::|\[:\])//";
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
                    return self.text.len();
                };
                self.cursor = start.end();
                self.in_url = true;
            }
            let Some(token) = TOKEN.find_at(self.text, self.cursor) else {
                return self.text.len();
            };
            self.cursor = token.end();
            match token.as_str().as_bytes()[0] {
                b',' | b';' => return token.start(),
                b'h' | b'H' => {}
                b'(' | b'[' if token.len() > 1 => {}
                _ => self.in_url = false,
            }
        }
    }
}
