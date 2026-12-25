use std::collections::HashMap;

use crate::{
    models::ColumnMeta,
    search::{fold_case, is_tag_scope},
};

use super::column_id;

pub(crate) fn identify(sources: &[String], json: bool) -> Vec<ColumnMeta> {
    let mut columns: Vec<_> = sources
        .iter()
        .enumerate()
        .map(|(order, source)| {
            let label = if json {
                source.strip_prefix('/').unwrap_or(source)
            } else {
                source
            };
            ColumnMeta {
                id: column_id(order),
                label: label.to_owned(),
                source: source.clone(),
                source_position: None,
                source_occurrence: None,
                origin: None,
                alias: None,
                order,
            }
        })
        .collect();
    resolve_names(&mut columns, json);
    columns
}

pub(crate) fn blank(name: &str) -> bool {
    name.chars().all(|c| c.is_whitespace() || c == '\u{feff}')
}

pub(crate) fn reserved(name: &str) -> bool {
    is_tag_scope(name) || is_positional_query_scope(name)
}

fn raw_position(c: &ColumnMeta) -> bool {
    c.origin.is_none() && c.source_position.is_some() && c.label == c.source
}

// Column pickers and accessible names collapse whitespace. Keep this separate
// from the exact source names used by searches and portable rules.
pub(crate) fn display_key(name: &str) -> String {
    let mut key = String::with_capacity(name.len());
    for word in name.split_whitespace() {
        if !key.is_empty() {
            key.push(' ');
        }
        key.push_str(word);
    }
    key
}

/// Resolve exact identity before projection. Search names must also be unique
/// against case-folded headings, JSON pointers and reserved query scopes.
fn resolve_names(columns: &mut [ColumnMeta], json: bool) {
    let mut exact = HashMap::new();
    let mut names = HashMap::<String, usize>::new();
    let mut displayed = HashMap::<String, usize>::new();
    for c in columns.iter_mut() {
        if json && blank(&c.label) && c.source.starts_with('/') {
            c.label.clone_from(&c.source);
        }
        exact.entry(c.source.clone()).or_insert((0, 0)).0 += 1;
        if !blank(&c.source) {
            let label = fold_case(&c.label);
            *displayed.entry(display_key(&label)).or_default() += 1;
            if c.source != c.label {
                let source = fold_case(&c.source);
                if source != label {
                    *names.entry(source.into_owned()).or_default() += 1;
                }
            }
            *names.entry(label.into_owned()).or_default() += 1;
        }
    }
    for c in columns {
        let position = c.source_position.unwrap_or(c.order + 1);
        let unnamed = blank(&c.source) || blank(&c.label);
        let (total, seen) = exact.get_mut(&c.source).unwrap();
        *seen += 1;
        if unnamed || *total > 1 {
            c.source_position = Some(position);
        }
        let folded = fold_case(&c.label);
        let collision = names.get(folded.as_ref()).is_some_and(|&n| n > 1);
        // A CSV containing both host and /host must not accept a JSON alias
        // for the other field after one of the two headers has been omitted.
        let pointer_twin =
            !json && !folded.starts_with('/') && names.contains_key(&format!("/{folded}"));
        if c.source_occurrence.is_none() && (*total > 1 || collision || pointer_twin) {
            c.source_occurrence = (position == c.order + 1).then_some(*seen);
        }
        let visually_repeated = displayed.get(&display_key(&folded)).is_some_and(|&n| n > 1);
        if !unnamed && !collision && !visually_repeated && !raw_position(c) && !reserved(&c.label) {
            continue;
        }
        if !unnamed && visually_repeated && !c.needs_source_identity() {
            c.alias = Some(c.label.clone());
        }
        let suffix = if unnamed {
            c.label = format!("column {position}");
            " (unnamed)".to_string()
        } else {
            format!(" (column {position})")
        };
        loop {
            let key = fold_case(&c.label);
            let display = display_key(&key);
            if !names.contains_key(key.as_ref())
                && !names.contains_key(&display)
                && !displayed.contains_key(&display)
            {
                names.insert(key.into_owned(), 1);
                displayed.insert(display, 1);
                break;
            }
            c.label.push_str(&suffix);
        }
    }
}

pub(crate) fn is_positional_query_scope(scope: &str) -> bool {
    let [b'c' | b'C', digits @ ..] = scope.as_bytes() else {
        return false;
    };
    // IDs are one-based and padded to six digits. Other c-prefixed names
    // remain ordinary source names.
    digits.len() >= 6
        && (digits.len() == 6 || digits[0] != b'0')
        && digits.iter().all(u8::is_ascii_digit)
        && digits.iter().any(|&digit| digit != b'0')
}

/// Full schemas normally follow ID order. Never assume that a projection does.
pub(crate) fn column_by_id<'a, T>(
    columns: &'a [T],
    id: &str,
    name: impl Fn(&T) -> &str,
) -> Option<&'a T> {
    let slot = id
        .strip_prefix(['c', 'C'])
        .and_then(|digits| digits.parse::<usize>().ok())
        .and_then(|number| number.checked_sub(1));
    slot.and_then(|i| columns.get(i))
        .filter(|c| name(c).eq_ignore_ascii_case(id))
        .or_else(|| columns.iter().find(|c| name(c) == id))
        .or_else(|| columns.iter().find(|c| name(c).eq_ignore_ascii_case(id)))
}

#[test]
fn positional_ids_are_verified_against_the_actual_schema() {
    let ids = ["c000002", "c000001", "c000004"];
    let find = |id| column_by_id(&ids, id, |name| *name).copied();
    assert_eq!(find("C000001"), Some("c000001"));
    assert_eq!(find("c000004"), Some("c000004"));
    assert_eq!(find("c000003"), None);
    assert_eq!(find("c2"), None);
    assert_eq!(find("c000000"), None);
}
