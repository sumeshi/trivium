mod fold;
mod lex;
mod rpn;
mod tags;
mod tokenize;
mod validate;

pub(crate) use fold::fold_case;
pub use fold::simple_fold_table;
pub(crate) use lex::search_scopes;
pub use rpn::to_rpn;
pub(crate) use tags::{
    is_tag_scope, prepare_tag_tokens, search_reads_tags, TAG_ANY_COLUMN, TAG_EXACT_COLUMN,
};
pub use tokenize::{tokenize_search_query, SearchToken};
pub use validate::validate_search_query;
pub(crate) use validate::{parse_search_query_syntax, validate_search_size, validated_tokens};

pub(crate) fn trim_search_text(value: &str) -> &str {
    value.trim_matches(|ch: char| ch.is_whitespace() || ch == '\u{feff}')
}
