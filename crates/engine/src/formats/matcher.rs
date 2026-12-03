use std::sync::LazyLock;

use regex::{Regex, RegexBuilder};
use sha2::{Digest, Sha256};

use super::{catalog::validate_format_id, FormatDefinition, FormatExample};
use crate::error::AppError;

mod email;
mod ipv4;
mod ipv6;
mod mac;
mod paths;
mod url;

#[derive(Debug)]
pub struct CompiledFormat {
    definition: FormatDefinition,
    regex: Regex,
    capture: usize,
    quoted_path_captures: Option<[usize; 2]>,
    separate_adjacent_urls: bool,
    bracketed_ipv6_after_colon: bool,
    recognize_mac_labels: bool,
    legacy_capture_overlap: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FormatOccurrence<'a> {
    pub value: &'a str,
    /// UTF-8 byte offsets in the decoded original cell, not in the source file.
    pub start: usize,
    pub end: usize,
}

pub struct FormatOccurrences<'a> {
    matcher: &'a CompiledFormat,
    text: &'a str,
    offset: usize,
    finished: bool,
    attempts: usize,
    url_segments: Option<url::Segments<'a>>,
}

impl CompiledFormat {
    pub fn new(definition: &FormatDefinition) -> Result<Self, AppError> {
        validate_format_id(&definition.id)?;
        if serde_json::to_vec(definition)
            .map_err(|error| AppError::Other(error.into()))?
            .len()
            > 256 * 1024
        {
            return Err(AppError::Message(
                "Format definition exceeds 256 KiB.".into(),
            ));
        }
        if definition.schema_version != 1 {
            return Err(AppError::Message(
                "Unsupported format schemaVersion; expected 1.".into(),
            ));
        }
        if definition.name.trim().is_empty()
            || definition.name.len() > 128
            || definition.pattern.is_empty()
            || definition.pattern.len() > 32 * 1024
        {
            return Err(AppError::Message("A format needs a name (maximum 128 bytes) and a nonempty pattern (maximum 32 KiB).".into()));
        }
        let builtin_url = url::builtin_pattern(definition);
        let builtin_ipv4 = ipv4::builtin_pattern(definition);
        let builtin_ipv6 = ipv6::builtin_pattern(definition);
        let builtin_mac = mac::builtin_pattern(definition);
        let pattern = builtin_url
            .or(builtin_ipv4)
            .or(builtin_ipv6)
            .or(builtin_mac)
            .or_else(|| email::builtin_pattern(definition))
            .unwrap_or(&definition.pattern);
        let quoted_pattern =
            paths::quoted_pattern(definition).map(|quoted| format!("(?:{quoted}|{pattern})"));
        let regex = RegexBuilder::new(quoted_pattern.as_deref().unwrap_or(pattern))
            .size_limit(2 * 1024 * 1024)
            .dfa_size_limit(2 * 1024 * 1024)
            .build()
            .map_err(|error| AppError::Message(format!("Invalid format regex: {error}")))?;
        let capture_index =
            |name: &str| regex.capture_names().position(|known| known == Some(name));
        let capture = if let Some(name) = &definition.value_group {
            capture_index(name).ok_or_else(|| {
                AppError::Message(format!("Format valueGroup does not name a capture: {name}"))
            })?
        } else {
            0
        };
        let quoted_path_captures = quoted_pattern.is_some().then(|| {
            paths::QUOTED_CAPTURES.map(|name| capture_index(name).expect("built-in path capture"))
        });
        let mut compiled = Self {
            definition: definition.clone(),
            regex,
            capture,
            quoted_path_captures,
            separate_adjacent_urls: builtin_url.is_some(),
            bracketed_ipv6_after_colon: builtin_ipv6.is_some(),
            recognize_mac_labels: builtin_mac.is_some(),
            legacy_capture_overlap: false,
        };
        let examples = definition.examples.as_deref().unwrap_or(&[]);
        if examples.len() > 128 {
            return Err(AppError::Message(
                "A format supports at most 128 examples.".into(),
            ));
        }
        for example in examples {
            if example.text.len() > 32 * 1024 || example.values.len() > 128 {
                return Err(AppError::Message(
                    "Format examples exceed their size limit.".into(),
                ));
            }
        }
        if let Some(index) = compiled.mismatched_example(examples) {
            // Examples saved under the old traversal can intentionally require
            // overlapping matches. Keep that behavior only if every example
            // agrees with it.
            compiled.legacy_capture_overlap = capture != 0 && builtin_url.is_none();
            if !compiled.legacy_capture_overlap || compiled.mismatched_example(examples).is_some() {
                return Err(AppError::Message(format!(
                    "Format example {} produced unexpected values.",
                    index + 1
                )));
            }
        }
        Ok(compiled)
    }

    fn mismatched_example(&self, examples: &[FormatExample]) -> Option<usize> {
        examples.iter().position(|example| {
            !self
                .occurrences(&example.text)
                .map(|found| found.value)
                .eq(example.values.iter().map(String::as_str))
        })
    }

    pub fn definition(&self) -> &FormatDefinition {
        &self.definition
    }

    pub fn occurrences<'a>(&'a self, text: &'a str) -> FormatOccurrences<'a> {
        FormatOccurrences {
            matcher: self,
            text,
            offset: 0,
            finished: false,
            attempts: 0,
            url_segments: self
                .separate_adjacent_urls
                .then(|| url::Segments::new(text)),
        }
    }

    /// The same accepted, nonempty captures used by extraction determine membership.
    pub fn has_match(&self, text: &str, equals: Option<&str>) -> bool {
        self.occurrences(text)
            .any(|found| equals.is_none_or(|value| found.value == value))
    }

    pub fn has_match_with_check(
        &self,
        text: &str,
        equals: Option<&str>,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<bool, AppError> {
        let mut values = self.occurrences(text);
        while let Some(found) = values.next_with_check(check)? {
            if equals.is_none_or(|value| found.value == value) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl<'a> Iterator for FormatOccurrences<'a> {
    type Item = FormatOccurrence<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_with_check(&mut || Ok(()))
            .expect("unchecked format traversal cannot fail")
    }
}

impl<'a> FormatOccurrences<'a> {
    /// Check work by regex attempts, including rejected and empty captures.
    /// Counting only returned values leaves an invalid-only cell uncancellable.
    pub fn next_with_check(
        &mut self,
        check: &mut impl FnMut() -> Result<(), AppError>,
    ) -> Result<Option<FormatOccurrence<'a>>, AppError> {
        while !self.finished {
            if self.attempts.is_multiple_of(256) {
                check()?;
            }
            self.attempts = self.attempts.wrapping_add(1);
            let (end, matching_text) = if let Some(segments) = &mut self.url_segments {
                let end = segments.end_at(self.offset, check)?;
                (end, segments.matching_text())
            } else {
                (self.text.len(), self.text)
            };
            let captures = self
                .matcher
                .regex
                .captures_at(&matching_text[..end], self.offset);
            let partial_url_mask = !std::ptr::eq(matching_text, self.text)
                && captures
                    .as_ref()
                    .and_then(|captures| captures.get(self.matcher.capture))
                    .is_some_and(|value| {
                        !url::complete_parenthesis_mask(
                            &self.text[value.start()..value.end()],
                            value.as_str(),
                        )
                    });
            let captures = if partial_url_mask {
                self.matcher
                    .regex
                    .captures_at(&self.text[..end], self.offset)
            } else {
                captures
            };
            let Some(captures) = captures else {
                if end < self.text.len() {
                    self.offset = end;
                    continue;
                }
                self.finished = true;
                return Ok(None);
            };
            let whole = captures.get(0).expect("a regex capture has a full match");
            let ordinary_value = captures.get(self.matcher.capture);
            let value = ordinary_value.or_else(|| {
                self.matcher
                    .quoted_path_captures?
                    .into_iter()
                    .find_map(|slot| captures.get(slot))
            });
            if let Some(value) = value.filter(|value| value.start() < value.end()) {
                if value.end() > self.offset {
                    let raw = &self.text[value.start()..value.end()];
                    // Reuse delimiter context, e.g. `IP,IP`, without duplicating
                    // or overlapping captured values. Anchors keep full-cell meaning.
                    // The closing quote of a quoted path has already been paired.
                    self.offset = if ordinary_value.is_some()
                        && (self.matcher.legacy_capture_overlap
                            || shared_separator(&self.text[value.end()..whole.end()]))
                    {
                        value.end()
                    } else {
                        whole.end()
                    };
                    if (self.matcher.bracketed_ipv6_after_colon
                        && !ipv6::accepts_boundary(&self.text[..value.start()], raw))
                        || (self.matcher.recognize_mac_labels
                            && !mac::accepts_boundary(&self.text[..value.start()]))
                        || self
                            .matcher
                            .definition
                            .validation
                            .is_some_and(|kind| !super::validation::accepts(kind, raw))
                    {
                        continue;
                    }
                    return Ok(Some(FormatOccurrence {
                        value: raw,
                        start: value.start(),
                        end: value.end(),
                    }));
                }
            }
            let end = whole.end().max(self.offset);
            if end > self.offset {
                self.offset = end;
            } else if end >= self.text.len() {
                self.finished = true;
            } else {
                self.offset = end
                    + self.text[end..]
                        .chars()
                        .next()
                        .expect("character boundary")
                        .len_utf8();
            }
        }
        Ok(None)
    }
}

/// Match the pattern, capture and validation in shipped definitions. A copy's
/// display name and ID do not affect its results.
fn builtin_pattern(
    definition: &FormatDefinition,
    current: &'static FormatDefinition,
    previous_patterns: &[&str],
) -> Option<&'static str> {
    if definition.validation != current.validation || definition.value_group != current.value_group
    {
        return None;
    }
    let matches = definition.pattern == current.pattern
        || (!previous_patterns.is_empty()
            && previous_patterns.contains(
                &format!("{:x}", Sha256::digest(definition.pattern.as_bytes())).as_str(),
            ));
    matches.then_some(current.pattern.as_str())
}

fn shared_separator(suffix: &str) -> bool {
    if suffix.is_ascii() {
        return suffix.bytes().all(|byte| {
            byte.is_ascii_whitespace() || byte.is_ascii_punctuation() || byte.is_ascii_control()
        });
    }
    static DELIMITERS: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\A[\p{P}\p{S}\s]*\z").expect("valid delimiter pattern"));
    DELIMITERS.is_match(suffix)
}
