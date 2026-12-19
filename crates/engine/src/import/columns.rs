use std::collections::{HashMap, HashSet};

use crate::{models::ColumnMeta, search::fold_case};

use super::column_id;

/// Count exact occurrences before projection. Query scopes also need to know
/// when different source names collide under Unicode case folding.
pub(crate) fn identify(sources: &[String], json: bool) -> Vec<ColumnMeta> {
    let mut exact = HashMap::new();
    let labels: Vec<_> = sources
        .iter()
        .map(|s| {
            if json {
                s.strip_prefix('/').unwrap_or(s)
            } else {
                s.as_str()
            }
        })
        .collect();
    let mut names = HashMap::new();
    for (source, label) in sources.iter().zip(&labels) {
        exact.entry(source).or_insert((0, 0)).0 += 1;
        *names.entry(fold_case(label)).or_insert(0) += 1;
    }
    sources
        .iter()
        .zip(labels)
        .enumerate()
        .map(|(order, (source, name))| {
            let position = order + 1;
            let mut label = name.to_owned();
            let unnamed = blank(name);
            let (total, seen) = exact.get_mut(source).unwrap();
            *seen += 1;
            let source_position = (unnamed || *total > 1).then_some(position);
            let source_occurrence = (names[&fold_case(name)] > 1).then_some(*seen);
            if unnamed {
                label = format!("column {position}");
            }
            if unnamed || source_occurrence.is_some() {
                let suffix = if unnamed {
                    " (unnamed)".to_string()
                } else {
                    format!(" (column {position})")
                };
                while names.contains_key(fold_case(&label).as_ref()) {
                    label.push_str(&suffix);
                }
            }
            ColumnMeta {
                id: column_id(order),
                label,
                source: source.clone(),
                source_position,
                source_occurrence,
                order,
            }
        })
        .collect()
}

/// Saved schemas may still contain raw duplicate labels. Keep stored IDs and
/// paths intact, and never infer a new position for an already projected field.
pub(crate) fn resolve_saved(columns: &mut [ColumnMeta]) {
    let mut seen = HashSet::new();
    if columns.iter().any(ColumnMeta::needs_source_identity)
        || columns
            .iter()
            .all(|c| !blank(&c.label) && seen.insert(fold_case(&c.label)))
    {
        return;
    }
    let names: Vec<_> = columns
        .iter()
        .map(|c| {
            if c.source.is_empty() {
                String::new()
            } else {
                c.label.clone()
            }
        })
        .collect();
    for (column, resolved) in columns.iter_mut().zip(identify(&names, false)) {
        column.label = resolved.label;
        column.source_position = resolved.source_position;
        column.source_occurrence = resolved.source_occurrence;
    }
}

fn blank(name: &str) -> bool {
    name.chars().all(|c| c.is_whitespace() || c == '\u{feff}')
}
