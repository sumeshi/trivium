//! Keep comma and semicolon in URL paths while still recognizing adjacent URLs.
use std::sync::LazyLock;

use regex::Regex;

use crate::formats::FormatDefinition;

pub(super) fn builtin_pattern(definition: &FormatDefinition) -> Option<&'static str> {
    if definition.id != "url" {
        return None;
    }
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
    super::builtin_pattern(definition, &BUILTIN, &PREVIOUS_PATTERNS)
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
