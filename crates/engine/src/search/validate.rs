use super::{
    prepare_tag_tokens, tokenize_search_query, SearchToken, TAG_ANY_COLUMN, TAG_EXACT_COLUMN,
};

pub(crate) const MAX_QUERY_BYTES: usize = 64 * 1024;
const MAX_TERMS: usize = 64;
const MAX_TOKENS: usize = MAX_TERMS * 3;

/// Parse a query whose original input size was already checked. Resolving a
/// short column label to its internal ID can increase the text length.
pub(crate) fn parse_search_query_syntax(input: &str) -> Result<Vec<SearchToken>, String> {
    let input = super::trim_search_text(input);
    if input.is_empty() {
        return Ok(Vec::new());
    }
    checked_tokens(&tokenize_search_query(input))
}

/// Empty text intentionally means no filter. Nonempty text must describe an
/// actual predicate, rather than silently falling back to that empty filter.
pub fn validate_search_query(input: &str) -> Result<(), String> {
    validated_tokens(input).map(drop)
}

pub(crate) fn validated_tokens(input: &str) -> Result<Vec<SearchToken>, String> {
    validate_search_size(input.len())?;
    parse_search_query_syntax(input)
}

pub(crate) fn validate_search_size(bytes: usize) -> Result<(), String> {
    if bytes > MAX_QUERY_BYTES {
        return Err("Invalid search query: text exceeds the 64 KiB limit.".into());
    }
    Ok(())
}

/// Validate raw tokens before translating annotation predicates into internal scopes.
fn checked_tokens(tokens: &[SearchToken]) -> Result<Vec<SearchToken>, String> {
    if tokens.len() > MAX_TOKENS {
        return Err(format!(
            "Invalid search query: exceeds the limit of {MAX_TOKENS} tokens."
        ));
    }
    let mut terms = 0usize;
    let mut operand_expected = true;
    for token in tokens {
        match token {
            SearchToken::Term { col, text } | SearchToken::QuotedTerm { col, text } => {
                if col.as_deref().is_some_and(|name| {
                    name.eq_ignore_ascii_case(TAG_EXACT_COLUMN)
                        || name.eq_ignore_ascii_case(TAG_ANY_COLUMN)
                }) {
                    return Err("Invalid search query: internal column scopes are reserved.".into());
                }
                terms += 1;
                if terms > MAX_TERMS {
                    return Err(format!(
                        "Invalid search query: exceeds the limit of {MAX_TERMS} terms."
                    ));
                }
                if text.is_empty() {
                    return Err("Invalid search query: enter text after the column name.".into());
                }
                if !operand_expected {
                    return Err("Invalid search query: missing an operator between terms.".into());
                }
                operand_expected = false;
            }
            SearchToken::Not if operand_expected => {}
            SearchToken::And | SearchToken::Or if !operand_expected => operand_expected = true,
            _ => {
                return Err(
                    "Invalid search query: an operator needs a search term on each side.".into(),
                )
            }
        }
    }
    if operand_expected {
        return Err(
            "Invalid search query: enter at least one search term and complete each operator."
                .into(),
        );
    }
    prepare_tag_tokens(tokens)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_queries_cannot_supply_internal_tag_scopes() {
        for scope in [TAG_EXACT_COLUMN, TAG_ANY_COLUMN, "\0TRIVIUM-TAG"] {
            for query in [
                format!("{scope}:triage"),
                format!("-{scope}:*"),
                format!("{scope}:\"triage\""),
                format!("{scope}:triage|review"),
            ] {
                assert!(
                    validate_search_query(&query)
                        .unwrap_err()
                        .contains("reserved"),
                    "{query:?}"
                );
            }
        }
    }

    #[test]
    fn bom_only_queries_trim_to_empty_like_the_search_box() {
        for query in ["\u{feff}", " \u{feff}\u{85}\t"] {
            validate_search_query(query).unwrap();
            assert!(crate::condition::parse_resolved_search_node(query)
                .unwrap()
                .is_none());
        }
        assert_eq!(
            crate::condition::parse_resolved_search_node("\u{feff}alpha\u{feff}").unwrap(),
            crate::condition::parse_resolved_search_node("alpha").unwrap()
        );
    }

    #[test]
    fn reserved_scopes_do_not_restrict_literal_values_or_prepared_tags() {
        for query in [
            "@tag:triage",
            "@tag:*",
            "@tag:nul\0tag",
            "\"@tag:triage\"",
            "\"\0trivium-tag:triage\"",
            "message:\0trivium-tag:triage",
            "ordinary\0value",
        ] {
            validate_search_query(query).unwrap();
            assert!(crate::condition::parse_resolved_search_node(query)
                .unwrap()
                .is_some());
        }
    }
}
