#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SearchToken {
    Term { col: Option<String>, text: String },
    QuotedTerm { col: Option<String>, text: String },
    And,
    Or,
    Not,
}

fn is_operand_token(tok: &SearchToken) -> bool {
    matches!(
        tok,
        SearchToken::Term { .. } | SearchToken::QuotedTerm { .. }
    )
}

pub fn tokenize_search_query(input: &str) -> Vec<SearchToken> {
    // Text, quoted, and a minus directly before the opening quote.
    let mut raw_parts: Vec<(String, bool, bool)> = Vec::new();
    let mut buf = String::new();
    let mut in_quotes = false;
    let mut quoted_negated = false;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '"' => {
                if in_quotes {
                    raw_parts.push((std::mem::take(&mut buf), true, quoted_negated));
                    in_quotes = false;
                    quoted_negated = false;
                } else {
                    if buf == "-" {
                        quoted_negated = true;
                    } else if !buf.trim().is_empty() {
                        raw_parts.push((buf.trim().to_string(), false, false));
                    }
                    buf.clear();
                    in_quotes = true;
                }
            }
            '|' => {
                if in_quotes {
                    buf.push(ch);
                } else {
                    if !buf.trim().is_empty() {
                        raw_parts.push((buf.trim().to_string(), false, false));
                    }
                    buf.clear();
                    raw_parts.push(("|".to_string(), false, false));
                    while let Some('|') = chars.peek() {
                        chars.next();
                    }
                }
            }
            c if c.is_whitespace() => {
                if in_quotes {
                    buf.push(c);
                } else {
                    if !buf.trim().is_empty() {
                        raw_parts.push((buf.trim().to_string(), false, false));
                    }
                    buf.clear();
                }
            }
            _ => buf.push(ch),
        }
    }
    if !buf.trim().is_empty() || (in_quotes && (!buf.is_empty() || quoted_negated)) {
        raw_parts.push((buf, in_quotes, quoted_negated));
    }

    let mut parts = raw_parts.into_iter().peekable();
    let mut tokens = Vec::new();
    let mut inherited_column = None;
    while let Some((part, quoted, quoted_negated)) = parts.next() {
        if !quoted && part == "|" {
            // The scope immediately before OR carries to its next operand.
            if let Some(SearchToken::Term { col, .. } | SearchToken::QuotedTerm { col, .. }) =
                tokens.last()
            {
                inherited_column = col.clone();
            }
            tokens.push(SearchToken::Or);
            continue;
        }
        if quoted && part.is_empty() && !quoted_negated {
            // An unscoped empty phrase contributes no search term.
            continue;
        }
        if tokens.last().is_some_and(is_operand_token) {
            tokens.push(SearchToken::And);
        }
        let after_minus = part
            .strip_prefix('-')
            .filter(|rest| !quoted && !rest.is_empty());
        if quoted_negated || after_minus.is_some() {
            tokens.push(SearchToken::Not);
        }
        let text = after_minus.unwrap_or(&part);
        let (scope, value) = if quoted {
            (None, text)
        } else {
            text.split_once(':').map_or((None, text), |(name, value)| {
                (Some(name.to_lowercase()), value)
            })
        };
        // Only a bare scope can consume a following phrase. A value such as
        // `C:` or `2001:db8::` already belongs to its own operand.
        let pending_scope = scope.is_some() && value.is_empty();
        let col = scope.or(inherited_column.take());
        let phrase =
            parts.next_if(|(_, is_phrase, negated)| pending_scope && *is_phrase && !*negated);
        let value = phrase.as_ref().map_or(value, |(text, _, _)| text.as_str());
        let text = if col.as_deref().is_some_and(super::is_tag_scope) {
            // Tag preparation folds the decoded value as a whole, so an
            // encoded character cannot separate letters during Unicode casing.
            value.to_owned()
        } else {
            super::fold_case(value).into_owned()
        };
        let token = if quoted || phrase.is_some() {
            SearchToken::QuotedTerm { col, text }
        } else {
            SearchToken::Term { col, text }
        };
        tokens.push(token);
    }
    tokens
}
