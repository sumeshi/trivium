//! Keep comma and semicolon in URL paths while still recognizing adjacent URLs.
use std::sync::LazyLock;

use regex::{Matches, Regex};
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
    const PREVIOUS_PATTERN: &str =
        "503a5128379827604a31b39a80a90d2e5025cb6cd0ab37d44bb23b7b627e7d6b";
    let builtin = definition.pattern == BUILTIN.pattern
        || format!("{:x}", Sha256::digest(definition.pattern.as_bytes())) == PREVIOUS_PATTERN;
    builtin.then_some(BUILTIN.pattern.as_str())
}

pub(super) struct Segments<'a> {
    separators: Matches<'static, 'a>,
    end: usize,
    len: usize,
}

impl<'a> Segments<'a> {
    pub(super) fn new(text: &'a str) -> Self {
        static SEPARATOR: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"[,;](?i:h(?:tt|xx)ps?)(?::|\[:\])//")
                .expect("valid adjacent URL separator")
        });
        let mut separators = SEPARATOR.find_iter(text);
        let len = text.len();
        let end = separators.next().map_or(len, |separator| separator.start());
        Self {
            separators,
            end,
            len,
        }
    }

    pub(super) fn end_at(&mut self, offset: usize) -> usize {
        while offset >= self.end && self.end < self.len {
            self.end = self
                .separators
                .next()
                .map_or(self.len, |separator| separator.start());
        }
        self.end
    }
}
