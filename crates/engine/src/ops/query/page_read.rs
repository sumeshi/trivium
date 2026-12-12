//! Page-read helpers.
//!
//! The query entry point in `mod.rs` uses these to decide which columns the
//! resolver needs, which page rows to read, and how to obtain page annotations
//! without materializing the whole frame.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use polars::prelude::DataFrame;
use rusqlite::Connection;

use crate::{
    condition::Node,
    error::AppError,
    jobs::JobContext,
    models::{ColorRule, ProjectMeta, ProjectRow},
    project_io::INTERNAL_ORIGINAL,
    storage::load_color_rules_on,
};

use super::page::is_unrestricted_flag_filter;
use super::search::{formats::is_json_source, PreparedQuery};
use super::target::QuerySpec;

pub(in crate::ops) fn is_unconditional_page(spec: &QuerySpec) -> bool {
    is_source_order_unsearched(spec)
        && is_unrestricted_flag_filter(spec.filters.flag_filter.as_deref())
        && spec.filters.bookmarked_only != Some(true)
}

pub(super) fn is_source_order_unsearched(spec: &QuerySpec) -> bool {
    let search_empty = spec
        .filters
        .search
        .as_deref()
        .map(str::trim)
        .is_none_or(str::is_empty);
    let sort_empty = spec
        .sort_key
        .as_deref()
        .map(str::trim)
        .is_none_or(str::is_empty);
    search_empty && spec.filters.condition.is_none() && sort_empty
}

// Plan the page projection without compiling or retaining all patterns at once.
fn color_inputs(node: &Node, json: bool, needed: &mut HashSet<String>) {
    match node {
        Node::Format(_) if json => {
            needed.insert(INTERNAL_ORIGINAL.to_owned());
        }
        Node::Group(group) => {
            for child in &group.children {
                color_inputs(child, json, needed);
            }
        }
        _ => node.visit_columns(&mut |name| {
            needed.insert(name.to_ascii_lowercase());
        }),
    }
}

pub(super) fn load_page_color_rules(
    db: &Connection,
    project_dir: &Path,
    meta: &ProjectMeta,
    projection: &mut Vec<String>,
) -> Vec<ColorRule> {
    let rules = match load_color_rules_on(db) {
        Ok(Some(rules)) if !rules.is_empty() => rules,
        Ok(_) => return Vec::new(),
        Err(err) => {
            eprintln!("[colors] failed to load color rules for {project_dir:?}: {err}");
            return Vec::new();
        }
    };
    let mut needed = HashSet::new();
    for rule in &rules {
        color_inputs(&rule.condition, is_json_source(meta), &mut needed);
    }
    if needed.remove("") {
        needed.extend(
            meta.columns
                .iter()
                .map(|column| column.id.to_ascii_lowercase()),
        );
    }
    for name in projection.iter() {
        needed.remove(&name.to_ascii_lowercase());
    }
    for column in &meta.columns {
        if needed.contains(&column.id.to_ascii_lowercase()) {
            projection.push(column.id.clone());
        }
    }
    if needed.contains(INTERNAL_ORIGINAL) {
        projection.push(INTERNAL_ORIGINAL.to_owned());
    }
    rules
}

pub(super) fn apply_page_colors(
    rows: &mut [ProjectRow],
    df: &DataFrame,
    rules: &[ColorRule],
    meta: &ProjectMeta,
    job: &JobContext,
) -> Result<(), AppError> {
    if rows.is_empty() || rules.is_empty() {
        return Ok(());
    }
    let columns: Vec<_> = meta
        .columns
        .iter()
        .map(|column| column.id.clone())
        .collect();
    let mut eligible = vec![true; rows.len()];
    let flags = HashMap::new();
    for rule in rules {
        job.check_cancelled()?;
        if !eligible.iter().any(|&uncolored| uncolored) {
            break;
        }
        // Invalid saved colors must not prevent the page from loading.
        let Ok(mut query) = PreparedQuery::prepare(&columns, None, None, Some(&rule.condition))
        else {
            continue;
        };
        if query.configure_project_formats(meta, &columns).is_err() {
            continue;
        }
        let Ok(Some(mask)) = query.evaluate(df, &flags, 0, Some(&eligible), job) else {
            job.check_cancelled()?;
            continue;
        };
        for (index, matched) in mask.into_iter().enumerate() {
            if matched {
                rows[index].color = Some(rule.color.clone());
                eligible[index] = false;
            }
        }
    }
    Ok(())
}
