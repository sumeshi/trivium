use std::ops::Range;

pub(crate) struct SearchScope<'a> {
    pub name: &'a str,
    pub prefix: Range<usize>,
    pub quoted: bool,
}

pub(super) struct SearchOperand<'a> {
    pub scope: Option<SearchScope<'a>>,
    pub value: &'a str,
    pub quoted: bool,
    pub negated: bool,
}

pub(super) enum SearchPart<'a> {
    Or,
    Operand(SearchOperand<'a>),
}

pub(crate) fn search_scopes(input: &str) -> impl Iterator<Item = SearchScope<'_>> {
    search_parts(input).filter_map(|part| match part {
        SearchPart::Operand(operand) => operand.scope,
        SearchPart::Or => None,
    })
}

pub(super) fn search_parts(input: &str) -> impl Iterator<Item = SearchPart<'_>> {
    Parts { input, offset: 0 }
}

struct Parts<'a> {
    input: &'a str,
    offset: usize,
}

impl<'a> Parts<'a> {
    fn take_word(&mut self) -> &'a str {
        let rest = &self.input[self.offset..];
        let end = rest
            .find(|ch: char| ch.is_whitespace() || matches!(ch, '"' | '|'))
            .unwrap_or(rest.len());
        self.offset += end;
        &rest[..end]
    }

    fn phrase_at(&self, quote: usize) -> (&'a str, usize, bool) {
        let rest = &self.input[quote + 1..];
        match rest.find('"') {
            Some(close) => (&rest[..close], quote + close + 2, true),
            None => (rest, self.input.len(), false),
        }
    }

    fn scoped(
        &mut self,
        scope: SearchScope<'a>,
        mut value: &'a str,
        negated: bool,
    ) -> SearchPart<'a> {
        let mut quoted = false;
        if value.is_empty() {
            // Only a bare scope consumes a following phrase, with or without
            // intervening whitespace. Within it, a colon remains literal.
            let rest = self.input[self.offset..].trim_start();
            if rest.starts_with('"') {
                let (phrase, end, closed) = self.phrase_at(self.input.len() - rest.len());
                if closed || !phrase.is_empty() {
                    self.offset = end;
                    value = phrase;
                    quoted = true;
                }
            }
        }
        SearchPart::Operand(SearchOperand {
            scope: Some(scope),
            value,
            quoted,
            negated,
        })
    }
}

impl<'a> Iterator for Parts<'a> {
    type Item = SearchPart<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let rest = self.input[self.offset..].trim_start();
        self.offset = self.input.len() - rest.len();
        let start = self.offset;
        if rest.is_empty() {
            return None;
        }
        if rest.starts_with('|') {
            self.offset += rest.len() - rest.trim_start_matches('|').len();
            return Some(SearchPart::Or);
        }

        let negated = rest.starts_with("-\"");
        let quote = start + usize::from(negated);
        if negated || rest.starts_with('"') {
            let (value, end, closed) = self.phrase_at(quote);
            self.offset = end;
            if closed && self.input[end..].starts_with(':') {
                self.offset += 1;
                let operand = self.take_word();
                return Some(self.scoped(
                    SearchScope {
                        name: value,
                        prefix: quote + 1..end - 1,
                        quoted: true,
                    },
                    operand,
                    negated,
                ));
            }
            if !closed && value.is_empty() && !negated {
                return None;
            }
            return Some(SearchPart::Operand(SearchOperand {
                scope: None,
                value,
                quoted: true,
                negated,
            }));
        }

        let word = self.take_word();
        let after_minus = word.strip_prefix('-').filter(|rest| !rest.is_empty());
        let value = after_minus.unwrap_or(word);
        let negated = after_minus.is_some();
        if let Some((name, value)) = value.split_once(':') {
            let prefix = start + usize::from(negated);
            return Some(self.scoped(
                SearchScope {
                    name,
                    prefix: prefix..prefix + name.len(),
                    quoted: false,
                },
                value,
                negated,
            ));
        }
        Some(SearchPart::Operand(SearchOperand {
            scope: None,
            value,
            quoted: false,
            negated,
        }))
    }
}
