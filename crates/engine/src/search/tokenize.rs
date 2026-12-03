use super::lex::{search_parts, SearchOperand, SearchPart};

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
    let mut tokens = Vec::new();
    let mut inherited_column = None;
    for part in search_parts(input) {
        let SearchPart::Operand(SearchOperand {
            scope,
            value,
            quoted,
            negated,
        }) = part
        else {
            // The scope immediately before OR carries to its next operand.
            if let Some(SearchToken::Term { col, .. } | SearchToken::QuotedTerm { col, .. }) =
                tokens.last()
            {
                inherited_column = col.clone();
            }
            tokens.push(SearchToken::Or);
            continue;
        };
        if scope.is_none() && quoted && value.is_empty() && !negated {
            // An unscoped empty phrase contributes no search term.
            continue;
        }
        if tokens.last().is_some_and(is_operand_token) {
            tokens.push(SearchToken::And);
        }
        if negated {
            tokens.push(SearchToken::Not);
        }
        let col = scope
            .map(|scope| scope.name.to_lowercase())
            .or(inherited_column.take());
        let text = if col.as_deref().is_some_and(super::is_tag_scope) {
            // Tag preparation folds the decoded value as a whole, so an
            // encoded character cannot separate letters during Unicode casing.
            value.to_owned()
        } else {
            super::fold_case(value).into_owned()
        };
        let token = if quoted {
            SearchToken::QuotedTerm { col, text }
        } else {
            SearchToken::Term { col, text }
        };
        tokens.push(token);
    }
    tokens
}
