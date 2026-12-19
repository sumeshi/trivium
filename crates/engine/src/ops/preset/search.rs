use std::collections::HashSet;

use crate::error::AppError;
use crate::models::ColumnMeta;
use crate::ops::query::resolve_search_column;
use crate::search::{fold_case, is_tag_scope, search_scopes};

/// Reuse the query's binding rules without changing the user's search text.
pub(super) fn validate_qualified_search(
    search: &str,
    columns: &[ColumnMeta],
    original: Option<&[ColumnMeta]>,
) -> Result<(), AppError> {
    let mut checked = HashSet::new();
    for scope in search_scopes(search) {
        let column = scope.name;
        if column.is_empty() || is_tag_scope(column) || !checked.insert(column.to_owned()) {
            continue;
        }
        let actual = resolve_search_column(column, columns)?
            .ok_or_else(|| AppError::Message(format!("Unknown preset search column: {column}")))?;
        let Some(original) = original else {
            continue;
        };
        let saved = resolve_search_column(column, original)?
            .ok_or_else(|| AppError::Message(format!("Unknown preset search column: {column}")))?;
        let positional =
            actual.id.eq_ignore_ascii_case(column) || saved.id.eq_ignore_ascii_case(column);
        if actual.source_position != saved.source_position
            || (actual.source != saved.source
                && (positional || !same_named_search_source(saved, actual, original, columns)))
        {
            return Err(AppError::Message(format!(
                "Preset search column {column} refers to a different source. Use source column names."
            )));
        }
        if !positional && !saved.source.is_empty() {
            continue;
        }
        if [original, columns].iter().any(|schema| {
            schema
                .iter()
                .filter(|field| field.source == saved.source)
                .nth(1)
                .is_some()
        }) {
            return Err(AppError::Message(format!(
                "Preset search column {column} is ambiguous after the source columns changed."
            )));
        }
    }
    Ok(())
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
