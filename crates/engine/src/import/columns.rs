use std::collections::{HashMap, HashSet};

use crate::{models::ColumnMeta, search::fold_case};

use super::column_id;

pub(crate) fn identify(sources: &[String], json: bool) -> Vec<ColumnMeta> {
    let mut columns: Vec<_> = sources
        .iter()
        .enumerate()
        .map(|(order, source)| ColumnMeta {
            id: column_id(order),
            label: if json {
                source.strip_prefix('/').unwrap_or(source).to_owned()
            } else {
                source.clone()
            },
            source: source.clone(),
            source_position: None,
            source_occurrence: None,
            order,
        })
        .collect();
    resolve_names(&mut columns);
    columns
}

/// Only upgrade raw headings. Custom labels and already resolved names are
/// part of the saved schema, even if two aliases happen to be identical.
pub(crate) fn resolve_saved(columns: &mut [ColumnMeta]) {
    if columns.iter().any(|c| {
        c.source_occurrence.is_some()
            || (!blank(&c.source)
                && c.label != c.source
                && c.source.strip_prefix('/') != Some(c.label.as_str()))
    }) {
        return;
    }
    let mut seen = HashSet::new();
    if columns.iter().any(|c| {
        blank(&c.label)
            || (c.source_position.is_some() && c.label == c.source)
            || (c.source_position.is_none() && blank(&c.source))
            || !seen.insert(fold_case(&c.label))
    }) {
        resolve_names(columns);
    }
}

/// Count exact occurrences before projection. Query scopes also need to know
/// when different source names collide under Unicode case folding.
fn resolve_names(columns: &mut [ColumnMeta]) {
    let mut exact = HashMap::new();
    let mut names = HashMap::new();
    for column in columns.iter() {
        exact.entry(column.source.clone()).or_insert((0, 0)).0 += 1;
        if !blank(&column.source) {
            *names
                .entry(fold_case(&column.label).into_owned())
                .or_insert(0) += 1;
        }
    }
    for column in columns {
        let position = column.source_position.unwrap_or(column.order + 1);
        let unnamed = blank(&column.source) || blank(&column.label);
        let (total, seen) = exact.get_mut(&column.source).unwrap();
        *seen += 1;
        if unnamed || *total > 1 {
            column.source_position = Some(position);
        }
        if *total > 1 || (!unnamed && names[fold_case(&column.label).as_ref()] > 1) {
            // An older projection may have omitted earlier occurrences.
            column.source_occurrence = (position == column.order + 1).then_some(*seen);
        }
        if !column.needs_source_identity() {
            continue;
        }
        let suffix = if unnamed {
            column.label = format!("column {position}");
            " (unnamed)".to_string()
        } else {
            format!(" (column {position})")
        };
        while names.contains_key(fold_case(&column.label).as_ref()) {
            column.label.push_str(&suffix);
        }
    }
}

fn blank(name: &str) -> bool {
    name.chars().all(|c| c.is_whitespace() || c == '\u{feff}')
}
