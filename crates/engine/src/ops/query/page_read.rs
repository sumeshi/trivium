//! Page-read helpers.
//!
//! The query entry point in `mod.rs` uses these to decide which columns the
//! resolver needs, which page rows to read, and how to obtain page annotations
//! without materializing the whole frame.

use std::collections::HashSet;
use std::path::Path;

use polars::prelude::DataFrame;
use rusqlite::Connection;

use crate::{
    condition::PreparedNode,
    error::AppError,
    jobs::JobContext,
    models::{ColorRule, ProjectMeta, ProjectRow},
    storage::load_color_rules_on,
};

use super::page::is_unrestricted_flag_filter;
use super::search::{append_searchable, borrow_text};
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

pub(super) struct PageColorRule {
    rule: ColorRule,
    pub(super) columns: Vec<String>,
}

pub(super) fn load_page_color_rules(
    db: &Connection,
    project_dir: &Path,
    data_columns: &[String],
) -> Vec<PageColorRule> {
    // Colors are decorative: a missing or malformed colors setting must never
    // fail a query, so fall back to "no rules" instead of propagating.
    match load_color_rules_on(db) {
        Ok(rules) => rules
            .unwrap_or_default()
            .into_iter()
            .map(|rule| {
                let names: HashSet<_> = rule
                    .condition
                    .columns()
                    .into_iter()
                    .map(str::to_ascii_lowercase)
                    .collect();
                let columns = data_columns
                    .iter()
                    .filter(|id| names.contains("") || names.contains(&id.to_ascii_lowercase()))
                    .cloned()
                    .collect();
                PageColorRule { rule, columns }
            })
            .collect(),
        Err(err) => {
            eprintln!(
                "[colors] failed to load color rules for {:?}: {:?}",
                project_dir, err
            );
            Vec::new()
        }
    }
}

pub(super) fn apply_page_colors(
    rows: &mut [ProjectRow],
    df: &DataFrame,
    rules: &[PageColorRule],
    meta: &ProjectMeta,
    job: &JobContext,
) -> Result<(), AppError> {
    for PageColorRule { rule, columns } in rules {
        job.check_cancelled()?;
        // A malformed rule saved by an earlier version cannot block the table.
        // Compile one rule per page, retaining at most one compiled tree.
        let Ok(mut node) = PreparedNode::prepare(&rule.condition) else {
            continue;
        };
        let column_index = |name: &str| {
            columns
                .iter()
                .position(|column| column.eq_ignore_ascii_case(name))
        };
        if meta.datetime_formats.is_some()
            && node
                .configure_datetime_formats(&|name| {
                    column_index(name)
                        .map_or(Ok(None), |index| meta.datetime_format(&columns[index]))
                })
                .is_err()
        {
            continue;
        }
        // A rule may refer to a column absent from this case. The bound
        // evaluator treats an out-of-range slot as a missing cell.
        let bound = node.bind_columns(&|name| column_index(name).unwrap_or(columns.len()));
        let series = columns
            .iter()
            .map(|column| df.column(column.as_str()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(anyhow::Error::from)?;
        let mut cells = Vec::with_capacity(columns.len());
        let mut joined = String::new();
        let needs_joined = node.needs_joined_text();
        for (position, row) in rows.iter_mut().enumerate() {
            job.check_cancelled()?;
            if row.color.is_some() {
                continue;
            }
            cells.clear();
            joined.clear();
            for column in &series {
                let text = borrow_text(column.get(position).map_err(anyhow::Error::from)?);
                if needs_joined {
                    if let Some(text) = &text {
                        append_searchable(&mut joined, text);
                    }
                }
                cells.push(text);
            }
            if bound.eval_with_tags_and_check(
                &cells,
                &cells,
                needs_joined.then_some(joined.as_str()),
                &[],
                &mut || job.check_cancelled(),
            )? {
                row.color = Some(rule.color.clone());
            }
        }
    }
    Ok(())
}
