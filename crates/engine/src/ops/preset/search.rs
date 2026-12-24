use std::collections::HashSet;

use crate::error::AppError;
use crate::models::ColumnMeta;
use crate::ops::query::ColumnIndex;
use crate::search::{fold_case, is_tag_scope, search_scopes};

/// Reuse the query's binding rules without changing the user's search text.
pub(super) fn validate_qualified_search(
    search: &str,
    columns: &[ColumnMeta],
    original: Option<&[ColumnMeta]>,
) -> Result<(), AppError> {
    let current = std::cell::OnceCell::new();
    let previous = std::cell::OnceCell::new();
    let mut checked = HashSet::new();
    for scope in search_scopes(search) {
        let column = scope.name;
        if column.is_empty() || is_tag_scope(column) || !checked.insert(column.to_owned()) {
            continue;
        }
        let actual = current
            .get_or_init(|| ColumnIndex::new(columns))
            .resolve(column)?
            .ok_or_else(|| AppError::InvalidInput(format!("Unknown preset search column: {column}")))?;
        let Some(original) = original else {
            continue;
        };
        let saved = previous
            .get_or_init(|| ColumnIndex::new(original))
            .resolve(column)?
            .ok_or_else(|| AppError::InvalidInput(format!("Unknown preset search column: {column}")))?;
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
