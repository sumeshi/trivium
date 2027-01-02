//! Resolve search-bar column labels before projection, caching or evaluation.

use std::{
    borrow::Cow,
    collections::{hash_map::Entry, HashMap},
};

use crate::{
    error::AppError,
    import::columns::display_key,
    models::ColumnMeta,
    search::{
        fold_case, is_tag_scope, search_scopes, trim_search_text, validate_search_size,
        validated_tokens, SearchToken,
    },
};

use super::QuerySpec;

impl QuerySpec {
    /// Validate the original query and any requested sort column before
    /// rewriting search labels or consulting the result cache.
    /// Return whether every search term supplies its own column or tag scope.
    pub fn resolve_search_labels(&mut self, columns: &[ColumnMeta]) -> Result<bool, AppError> {
        self.validate_filter()?;
        if let Some(search) = self.filters.search.as_mut() {
            let trimmed = trim_search_text(search);
            if trimmed.len() != search.len() {
                *search = trimmed.to_owned();
            }
        }
        if let Some(key) = self
            .sort_key
            .as_deref()
            .filter(|key| !key.trim().is_empty())
        {
            if !columns
                .iter()
                .any(|column| column.id.eq_ignore_ascii_case(key))
            {
                return Err(unknown_sort_column(key));
            }
        }
        if let Some(search) = self
            .filters
            .search
            .as_deref()
            .filter(|search| search.contains(':'))
        {
            let rewritten = rewrite_scopes(search, columns)?;
            let tokens = validated_tokens(&rewritten).map_err(AppError::InvalidInput)?;
            self.filters.search = Some(rewritten);
            let qualified = tokens.iter().all(|token| match token {
                SearchToken::Term { col, .. } | SearchToken::QuotedTerm { col, .. } => {
                    col.as_deref().is_some_and(|name| !name.is_empty())
                }
                _ => true,
            });
            if qualified {
                let mut uses_scope = false;
                if let Some(rule) = &self.filters.condition {
                    rule.visit_columns(&mut |column| uses_scope |= column.is_empty());
                }
                if !uses_scope {
                    self.filters.search_columns = None;
                }
            }
            return Ok(qualified);
        }
        Ok(false)
    }
}

pub(super) fn unknown_sort_column(key: &str) -> AppError {
    AppError::NotFound(format!("Unknown sort column: {key:?}."))
}

/// Shared for a complete query or rule set. Source names for cell rules
/// are exact, whereas text searches use Unicode case folding.
pub(crate) struct ColumnIndex<'a> {
    ids: HashMap<&'a str, &'a ColumnMeta>,
    sources: HashMap<&'a str, Option<&'a ColumnMeta>>,
    names: HashMap<Cow<'a, str>, (&'a ColumnMeta, Option<&'a ColumnMeta>)>,
}

impl<'a> ColumnIndex<'a> {
    pub(crate) fn new(columns: &'a [ColumnMeta]) -> Self {
        let mut index = Self {
            ids: HashMap::new(),
            sources: HashMap::new(),
            names: HashMap::new(),
        };
        for c in columns {
            index.ids.insert(&c.id, c);
            index
                .sources
                .entry(&c.source)
                .and_modify(|v| *v = None)
                .or_insert(Some(c));
            let short = c.source.strip_prefix('/').filter(|s| {
                c.alias.as_deref() == Some(*s)
                    || c.source_occurrence.is_some() && c.label.starts_with(s)
            });
            for name in std::iter::once(c.source.as_str())
                .chain((c.source != c.label).then_some(c.label.as_str()))
                .chain(short)
                .map(fold_case)
                .chain(std::iter::once(display_key(&c.label)))
            {
                let (first, other) = index.names.entry(name).or_insert((c, None));
                if first.id != c.id && other.is_none() {
                    *other = Some(c);
                }
            }
        }
        index
    }

    pub(crate) fn id(&self, id: &str) -> Option<&'a ColumnMeta> {
        let id = if id.starts_with('C') {
            Cow::Owned(id.to_ascii_lowercase())
        } else {
            Cow::Borrowed(id)
        };
        self.ids.get(id.as_ref()).copied()
    }

    pub(crate) fn source(&self, name: &str) -> Option<Option<&'a ColumnMeta>> {
        self.sources.get(name).copied()
    }

    pub(crate) fn resolve(&self, name: &str) -> Result<Option<&'a ColumnMeta>, AppError> {
        if name.is_empty() || crate::search::is_tag_scope(name) {
            return Ok(None);
        }
        if let Some(c) = self.id(name) {
            return Ok(Some(c));
        }
        match self.names.get(&fold_case(name)) {
            Some((first, Some(other))) => Err(AppError::InvalidInput(format!(
                "Ambiguous search column: {name}. Use an internal ID such as {} or {}.",
                first.id, other.id
            ))),
            Some((first, None)) => Ok(Some(*first)),
            None => Ok(None),
        }
    }
}

fn rewrite_scopes(input: &str, columns: &[ColumnMeta]) -> Result<String, AppError> {
    let index = std::cell::OnceCell::new();
    rewrite_search_scopes(input, |scope, _quoted| {
        index
            .get_or_init(|| ColumnIndex::new(columns))
            .resolve(scope)
            .map(|column| column.map(|column| column.id.as_str()))
    })
}

/// Replace only explicit field names. Quotes, values, whitespace, negation and OR
/// syntax remain byte-for-byte as entered.
pub(in crate::ops) fn rewrite_search_scopes<'a>(
    input: &str,
    mut rewrite: impl FnMut(&str, bool) -> Result<Option<&'a str>, AppError>,
) -> Result<String, AppError> {
    let mut output = String::with_capacity(input.len());
    let mut copied = 0;
    for scope in search_scopes(input) {
        if let Some(replacement) = rewrite(scope.name, scope.quoted)? {
            output.push_str(&input[copied..scope.prefix.start]);
            output.push_str(replacement);
            copied = scope.prefix.end;
        }
    }
    output.push_str(&input[copied..]);
    Ok(output)
}

/// Reuse the query's binding rules without changing the user's search text.
pub(in crate::ops) fn validate_qualified_search(
    search: &str,
    columns: &[ColumnMeta],
    original: Option<&[ColumnMeta]>,
) -> Result<(), AppError> {
    let current = std::cell::OnceCell::new();
    let previous = std::cell::OnceCell::new();
    let resolve = |column: &str| {
        let unknown = || AppError::InvalidInput(format!("Unknown search column: {column}"));
        let actual = current
            .get_or_init(|| ColumnIndex::new(columns))
            .resolve(column)?
            .ok_or_else(unknown)?;
        let Some(original) = original else {
            return Ok(actual.id.len());
        };
        let saved = previous
            .get_or_init(|| ColumnIndex::new(original))
            .resolve(column)?
            .ok_or_else(unknown)?;
        let positional =
            actual.id.eq_ignore_ascii_case(column) || saved.id.eq_ignore_ascii_case(column);
        if actual.source_key() != saved.source_key()
            && (positional
                || saved.needs_source_identity()
                || actual.needs_source_identity()
                || !same_named_search_source(saved, actual, original, columns))
        {
            return Err(AppError::InvalidInput(format!(
                "Preset search column {column} refers to a different source. Use source column names."
            )));
        }
        Ok(actual.id.len())
    };

    // Count the same replacements as rewrite_search_scopes without building a
    // string from preset IDs. A later label can offset an earlier expansion.
    let search = trim_search_text(search);
    let mut bytes = search.len();
    let mut lengths = HashMap::new();
    for scope in search_scopes(search) {
        if scope.name.is_empty() || is_tag_scope(scope.name) {
            continue;
        }
        let id_bytes = match lengths.entry(scope.name) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => *entry.insert(resolve(scope.name)?),
        };
        bytes = bytes - scope.prefix.len() + id_bytes;
    }
    validate_search_size(bytes).map_err(AppError::InvalidInput)
}

fn same_named_search_source(
    saved: &ColumnMeta,
    actual: &ColumnMeta,
    original: &[ColumnMeta],
    target: &[ColumnMeta],
) -> bool {
    let saved_source = fold_case(&saved.source);
    let actual_source = fold_case(&actual.source);
    if saved_source == actual_source {
        return true;
    }
    let label = fold_case(&saved.label);
    if label.is_empty() || label.starts_with('/') || label != fold_case(&actual.label) {
        return false;
    }
    let is_pointer_for_label = |source: &str| source.strip_prefix('/') == Some(label.as_ref());
    let csv_and_pointer = (saved_source == label && is_pointer_for_label(&actual_source))
        || (actual_source == label && is_pointer_for_label(&saved_source));
    // CSV headings and JSON pointer labels can name the same field. A schema
    // containing both representations makes that correspondence ambiguous.
    csv_and_pointer
        && !original
            .iter()
            .any(|column| fold_case(&column.source) == actual_source)
        && !target
            .iter()
            .any(|column| fold_case(&column.source) == saved_source)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(id: &str, label: &str, source: &str) -> ColumnMeta {
        ColumnMeta {
            id: id.into(),
            label: label.into(),
            source: source.into(),
            source_position: None,
            source_occurrence: None,
            origin: None,
            alias: None,
            order: 0,
        }
    }

    #[test]
    fn explicit_search_terms_ignore_the_picker_unless_a_rule_needs_it() {
        let columns = [
            column("c000001", "User", "User"),
            column("c000002", "Message", "Message"),
        ];
        for (search, qualified) in [
            ("User:alice|bob", true),
            (r#"-"User":"a b" @tag:*"#, true),
            ("User:alice read", false),
            ("User:alice | :bob", false),
            (r#""User:alice""#, false),
            (r#""":alice"#, false),
        ] {
            for rule in [None, QuerySpec::literal("read").filters.condition] {
                let has_rule = rule.is_some();
                let mut spec = QuerySpec::default();
                spec.filters.condition = rule;
                spec.filters.search = Some(search.into());
                spec.filters.search_columns = Some(vec!["c000002".into()]);
                assert_eq!(
                    spec.resolve_search_labels(&columns).unwrap(),
                    qualified,
                    "{search}"
                );
                assert_eq!(
                    spec.filters.search_columns.is_some(),
                    !qualified || has_rule,
                    "{search}"
                );
            }
        }
    }

    #[test]
    fn only_scopes_change_while_quotes_negation_and_or_carry_keep_their_syntax() {
        let columns = vec![
            column("c000001", "Cohort", "/cohort"),
            column("c000002", "message", "/message"),
            column("c000003", "column 3", ""),
        ];
        let input = " Cohort:keep|drop -MESSAGE:deny /cohort:\"keep value\" \"message:literal\" message:urn:value";
        assert_eq!(rewrite_scopes(input, &columns).unwrap(),
            " c000001:keep|drop -c000002:deny c000001:\"keep value\" \"message:literal\" c000002:urn:value");
        assert_eq!(
            rewrite_scopes("\"literal\"message:allow :needle", &columns).unwrap(),
            "\"literal\"c000002:allow :needle"
        );
    }

    #[test]
    fn explicit_ids_win_and_ambiguous_labels_fail_without_arbitrary_selection() {
        let columns = vec![
            column("c000001", "duplicate", "a"),
            column("c000002", "duplicate", "b"),
            column("c000003", "c000001", "c"),
        ];
        assert_eq!(
            rewrite_scopes("C000001:value", &columns).unwrap(),
            "c000001:value"
        );
        assert!(rewrite_scopes("duplicate:value", &columns)
            .unwrap_err()
            .to_string()
            .contains("Ambiguous search column: duplicate"));
        assert_eq!(
            rewrite_scopes("unknown:value \"duplicate:value\"", &columns).unwrap(),
            "unknown:value \"duplicate:value\""
        );
    }

    #[test]
    fn labels_and_sources_use_unicode_simple_case_folding() {
        let columns = [
            column("c000001", "ΟΣ", "/named"),
            column("c000002", "other", "/K"),
            column("c000003", "İ", "/dotted"),
        ];
        assert_eq!(
            rewrite_scopes(
                "οσ:value ος:value /k:value İ:value i\u{307}:value",
                &columns
            )
            .unwrap(),
            "c000001:value c000001:value c000002:value c000003:value i\u{307}:value"
        );
    }

    #[test]
    fn simple_fold_equivalent_aliases_are_ambiguous() {
        let columns = [
            column("c000001", "ΟΣ", "/named"),
            column("c000002", "other", "οσ"),
        ];
        let error = rewrite_scopes("ΟΣ:value", &columns)
            .unwrap_err()
            .to_string();
        assert!(error.contains("Ambiguous search column: ΟΣ"));
        assert!(error.contains("c000001 or c000002"));
    }

    #[test]
    fn reserved_tag_scope_does_not_steal_the_real_tag_source_column() {
        let columns = vec![
            column("c000001", "@tag", "@tag"),
            column("c000002", "tag", "tag"),
        ];
        assert_eq!(
            rewrite_scopes(
                "@tag:review tag:review c000001:source \"@tag:literal\"",
                &columns
            )
            .unwrap(),
            "@tag:review c000002:review c000001:source \"@tag:literal\""
        );
    }
}
