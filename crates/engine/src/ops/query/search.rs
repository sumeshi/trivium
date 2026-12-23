use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

pub(super) mod formats;
mod text;

use polars::prelude::*;

use crate::condition::{
    eval::{validate_pair, TagPredicate},
    parse_resolved_search_node, Node, PreparedNode,
};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::FlagEntry;
use crate::value_utils::anyvalue_to_search_string;

/// Fixed evaluation batch. Cancellation is checked at each boundary.
const EVAL_BATCH_ROWS: usize = 1024;

/// Compiled once per search. Only unscoped predicates need the selected search columns.
pub struct PreparedQuery {
    node: Option<PreparedNode>,
    required_columns: Vec<String>,
    join_columns: Vec<String>,
    needs_joined_text: bool,
    reads_tags: bool,
    inputs: formats::SourceInputs,
}

impl PreparedQuery {
    pub(super) fn prepare(
        column_names: &[String],
        requested_columns: Option<&[String]>,
        search: Option<&str>,
        condition: Option<&Node>,
    ) -> Result<Self, AppError> {
        let search_node =
            parse_resolved_search_node(search.unwrap_or_default()).map_err(AppError::Message)?;
        if let (Some(search_node), Some(condition)) = (&search_node, condition) {
            validate_pair(search_node, condition).map_err(AppError::from)?;
        }
        let search_node = search_node
            .as_ref()
            .map(PreparedNode::prepare_search)
            .transpose()
            .map_err(AppError::from)?;
        let condition = condition
            .map(PreparedNode::prepare)
            .transpose()
            .map_err(AppError::from)?;
        let mut node = match (search_node, condition) {
            (Some(search_node), Some(condition)) => Some(search_node.and(condition)),
            (Some(search_node), None) => Some(search_node),
            (None, Some(condition)) => Some(condition),
            (None, None) => None,
        };
        let mut query = Self::from_compiled_nodes(column_names, requested_columns, node.iter())?;
        if let ([column], Some(node)) = (query.join_columns.as_slice(), node.as_mut()) {
            node.resolve_single_scope(column);
            if !query.required_columns.contains(column) {
                query.required_columns.push(column.clone());
            }
            query.join_columns.clear();
            query.needs_joined_text = false;
        }
        query.node = node;
        Ok(query)
    }

    fn from_compiled_nodes<'a>(
        column_names: &[String],
        requested_columns: Option<&[String]>,
        nodes: impl Iterator<Item = &'a PreparedNode>,
    ) -> Result<Self, AppError> {
        // An empty search scope is the same as "every data column".
        let requested_scope = requested_columns.filter(|columns| !columns.is_empty());
        let mut required_columns = Vec::new();
        let mut seen = HashSet::new();
        let mut needs_unscoped_cells = false;
        let mut needs_joined_text = false;
        let mut reads_tags = false;
        for node in nodes {
            needs_joined_text |= node.needs_joined_text();
            reads_tags |= node.reads_tags();
            for column in node.columns() {
                if column.is_empty() {
                    needs_unscoped_cells = true;
                    continue;
                }
                let actual = resolve_column(column_names, column)?;
                if seen.insert(actual) {
                    required_columns.push(actual.to_string());
                }
            }
        }

        Ok(Self {
            node: None,
            required_columns,
            // Search-bar and structured predicates share the selected scope.
            join_columns: match (needs_unscoped_cells, requested_scope) {
                (false, _) => Vec::new(),
                (true, None) => column_names.to_vec(),
                (true, Some(scope)) => resolve_columns(column_names, scope)?,
            },
            needs_joined_text,
            reads_tags,
            inputs: Default::default(),
        })
    }

    pub(super) fn tag_predicates(&self) -> Option<std::sync::Arc<TagPredicate>> {
        self.node
            .as_ref()
            .filter(|_| self.reads_tags)
            .map(|node| TagPredicate::project(node).into())
    }

    /// Removes conjunction prefixes already satisfied by a cached result.
    /// Preparation of the complete query must validate every predicate first.
    pub(super) fn refine(
        &mut self,
        column_names: &[String],
        requested_columns: Option<&[String]>,
        search_prefix: usize,
        condition_prefix: usize,
        search_terms: usize,
        condition_terms: usize,
    ) -> Result<bool, AppError> {
        let Some(total_terms) = search_terms.checked_add(condition_terms) else {
            return Ok(false);
        };
        let actual_terms = self
            .node
            .as_ref()
            .map_or(0, |node| node.conjunction().len());
        if actual_terms != total_terms
            || search_prefix > search_terms
            || condition_prefix > condition_terms
        {
            return Ok(false);
        }
        let Some(node) = self.node.as_ref() else {
            return Ok(true);
        };
        let retain = |index: usize| {
            if index < search_terms {
                index >= search_prefix
            } else {
                index - search_terms >= condition_prefix
            }
        };
        // Resolve residual bindings before consuming the tree, leaving the
        // complete query intact if caller-supplied column metadata is invalid.
        let mut residual = Self::from_compiled_nodes(
            column_names,
            requested_columns,
            node.conjunction()
                .iter()
                .enumerate()
                .filter_map(|(index, child)| retain(index).then_some(child)),
        )?;
        let children = self
            .node
            .take()
            .expect("validated conjunction")
            .into_conjunction()
            .into_iter()
            .enumerate()
            .filter_map(|(index, child)| retain(index).then_some(child))
            .collect();
        residual.node = Some(PreparedNode::from_conjunction(children));
        *self = residual;
        Ok(true)
    }

    /// Required source columns for both projection and evaluation. Unscoped
    /// conditions use exactly the same selected scope as search-bar terms.
    pub(super) fn projection(&self) -> Vec<String> {
        let mut columns = self.required_columns.clone();
        if !self.join_columns.is_empty() {
            let required: HashSet<_> = self.required_columns.iter().collect();
            let extra = self.join_columns.iter().filter(|id| !required.contains(id));
            columns.extend(extra.cloned());
        }
        self.inputs.project(&mut columns);
        columns
    }

    pub(super) fn has_predicate(&self) -> bool {
        self.node.is_some()
    }

    pub(super) fn evaluate(
        &self,
        df: &DataFrame,
        flags: &HashMap<usize, FlagEntry>,
        row_offset: usize,
        eligible: Option<&[bool]>,
        job: &JobContext,
    ) -> Result<Option<Vec<bool>>, AppError> {
        let Some(node) = &self.node else {
            return Ok(None);
        };
        let required_series = self.series(df, &self.required_columns)?;
        if let Some(mask) = text::evaluate_exact(
            node,
            &required_series,
            df,
            &self.inputs,
            row_offset,
            eligible,
            job,
        )? {
            return Ok(Some(mask));
        }
        let join_series = self.series(df, &self.join_columns)?;
        if let Some(mask) = text::evaluate(
            node,
            &required_series,
            &join_series,
            df.height(),
            eligible,
            job,
        )? {
            return Ok(Some(mask));
        }
        let slots: HashMap<_, _> = self
            .required_columns
            .iter()
            .enumerate()
            .map(|(slot, id)| (id.as_str(), slot))
            .collect();
        let bound = node.bind_columns(&|column| {
            slots
                .get(column)
                .copied()
                .or_else(|| {
                    self.required_columns
                        .iter()
                        .position(|id| id.eq_ignore_ascii_case(column))
                })
                .expect("validated query column")
        });
        let mut inputs = self.inputs.bind(df)?;
        let row_count = df.height();
        let mut mask = vec![false; row_count];
        let mut cells = Vec::with_capacity(required_series.len());
        let mut unscoped_cells = Vec::with_capacity(join_series.len());
        let mut joined = String::new();
        #[cfg(feature = "test-support")]
        let mut required_counts = vec![0; required_series.len()];
        #[cfg(feature = "test-support")]
        let mut joined_counts = vec![0; join_series.len()];

        let outcome = (|| {
            let mut batch_start = 0;
            while batch_start < row_count {
                job.check_cancelled()?;
                let batch_end = (batch_start + EVAL_BATCH_ROWS).min(row_count);
                // This index addresses several parallel column series and the mask.
                #[allow(clippy::needless_range_loop)]
                for row_idx in batch_start..batch_end {
                    if eligible.is_some_and(|eligible| !eligible[row_idx]) {
                        continue;
                    }
                    cells.clear();
                    for (_, series) in &required_series {
                        let text = series.get(row_idx).ok().and_then(borrow_text);
                        #[cfg(feature = "test-support")]
                        {
                            required_counts[cells.len()] += u64::from(text.is_some());
                        }
                        cells.push(text);
                    }
                    unscoped_cells.clear();
                    joined.clear();
                    for (_, series) in &join_series {
                        let text = series.get(row_idx).ok().and_then(borrow_text);
                        #[cfg(feature = "test-support")]
                        {
                            joined_counts[unscoped_cells.len()] += u64::from(text.is_some());
                        }
                        if self.needs_joined_text {
                            if let Some(text) = &text {
                                append_searchable(&mut joined, text);
                            }
                        }
                        unscoped_cells.push(text);
                    }
                    let tags = if self.reads_tags {
                        flags
                            .get(&(row_offset + row_idx))
                            .map_or(&[][..], |entry| entry.tags.as_slice())
                    } else {
                        &[]
                    };
                    mask[row_idx] = bound.eval_with_source(
                        &cells,
                        &unscoped_cells,
                        self.needs_joined_text.then_some(joined.as_str()),
                        tags,
                        inputs.row(row_idx, row_offset + row_idx)?,
                        &mut || job.check_cancelled(),
                    )?;
                }
                batch_start = batch_end;
            }
            Ok(Some(mask))
        })();
        #[cfg(feature = "test-support")]
        for ((name, _), count) in required_series.iter().zip(required_counts) {
            crate::value_utils::record_stringified_column_count(name, count);
        }
        #[cfg(feature = "test-support")]
        for ((name, _), count) in join_series.iter().zip(joined_counts) {
            crate::value_utils::record_stringified_column_count(name, count);
        }
        outcome
    }

    fn series<'a>(
        &'a self,
        df: &'a DataFrame,
        columns: &'a [String],
    ) -> Result<Vec<(&'a str, &'a Series)>, AppError> {
        columns
            .iter()
            .map(|name| {
                df.column(name.as_str())
                    .map(|column| (name.as_str(), column.as_materialized_series()))
                    .map_err(|_| AppError::Message(format!("Unknown column: {}", name)))
            })
            .collect()
    }
}

fn borrow_text(value: AnyValue<'_>) -> Option<Cow<'_, str>> {
    match value {
        AnyValue::Null => None,
        AnyValue::String(text) => Some(Cow::Borrowed(text)),
        other => anyvalue_to_search_string(&other).map(Cow::Owned),
    }
}

fn append_searchable(joined: &mut String, text: &str) {
    if text.is_empty() {
        return;
    }
    if !joined.is_empty() {
        joined.push(' ');
    }
    // Exact equality and regex predicates use the original selected text.
    // Case-insensitive text operators fold it in PreparedCondition::eval_text.
    joined.push_str(text);
}

fn resolve_columns(column_names: &[String], requested: &[String]) -> Result<Vec<String>, AppError> {
    let mut resolved = Vec::new();
    let mut seen = HashSet::new();
    for column in requested {
        let actual = resolve_column(column_names, column)?;
        if seen.insert(actual) {
            resolved.push(actual.to_string());
        }
    }
    Ok(resolved)
}

fn resolve_column<'a>(column_names: &'a [String], column: &str) -> Result<&'a str, AppError> {
    crate::import::columns::column_by_id(column_names, column, String::as_str)
        .map(String::as_str)
        .ok_or_else(|| AppError::Message(format!("Unknown column: {}", column)))
}

#[cfg(test)]
mod refinement_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn refinement_removes_separate_prefixes_and_keeps_remaining_order() {
        let columns =
            ["old_search", "new_search", "old_condition", "new_condition"].map(str::to_string);
        let condition: Node = serde_json::from_value(json!({
            "kind": "and",
            "children": [
                {"column": "old_condition", "op": "regex", "values": ["^old$"]},
                {"column": "new_condition", "op": "regex", "values": ["^pass$"]}
            ]
        }))
        .unwrap();
        let mut query = PreparedQuery::prepare(
            &columns,
            None,
            Some("old_search:old new_search:yes"),
            Some(&condition),
        )
        .unwrap();
        assert!(query.refine(&columns, None, 1, 1, 2, 2).unwrap());
        assert_eq!(query.projection(), ["new_search", "new_condition"]);
        let frame = DataFrame::new_infer_height(vec![
            Series::new("new_search".into(), ["yes", "yes", "no"]).into(),
            Series::new("new_condition".into(), ["pass", "fail", "pass"]).into(),
        ])
        .unwrap();
        assert_eq!(
            query
                .evaluate(&frame, &HashMap::new(), 0, None, &JobContext::none())
                .unwrap(),
            Some(vec![true, false, false])
        );
    }

    #[test]
    fn refinement_recomputes_unscoped_text_and_tag_requirements() {
        let columns = ["value".to_string(), "other".to_string()];
        let scope = &columns;
        let condition: Node = serde_json::from_value(json!({
            "column": "", "op": "regex", "values": ["^exact value$"]
        }))
        .unwrap();
        let mut query =
            PreparedQuery::prepare(&columns, Some(scope), Some("@tag:review"), Some(&condition))
                .unwrap();
        assert!(query.reads_tags && query.needs_joined_text);
        assert!(query.refine(&columns, Some(scope), 1, 0, 1, 1).unwrap());
        assert!(!query.reads_tags && query.needs_joined_text);
        assert_eq!(query.projection(), ["value", "other"]);
        let frame = DataFrame::new_infer_height(vec![
            Series::new("value".into(), ["exact", "other"]).into(),
            Series::new("other".into(), ["value", "value"]).into(),
        ])
        .unwrap();
        assert_eq!(
            query
                .evaluate(&frame, &HashMap::new(), 0, None, &JobContext::none())
                .unwrap(),
            Some(vec![true, false])
        );
        assert!(query.refine(&columns, Some(scope), 0, 1, 0, 1).unwrap());
        assert!(query.projection().is_empty());
        assert!(!query.reads_tags && !query.needs_joined_text);
    }

    #[test]
    fn combined_search_and_condition_share_the_tree_budget() {
        use crate::condition::{Condition, Group, GroupKind, Op};

        let columns = ["value".to_string()];
        let search = vec!["value:keep"; 64].join(" | ");
        assert!(PreparedQuery::prepare(&columns, None, Some(&search), None).is_ok());

        let leaf = Node::Condition(Condition {
            column: "value".into(),
            op: Op::Eq,
            values: vec!["keep".into()],
            negated: false,
        });
        let mut deep = leaf.clone();
        for index in 0..63 {
            deep = Node::Group(Group {
                kind: if index % 2 == 0 {
                    GroupKind::And
                } else {
                    GroupKind::Or
                },
                children: vec![deep],
            });
        }
        assert!(PreparedNode::prepare(&deep).is_ok());
        let error = PreparedQuery::prepare(&columns, None, Some(&search), Some(&deep))
            .err()
            .expect("combined depth must be rejected")
            .to_string();
        assert!(error.contains("64 nested levels"), "{error}");

        let wide_search = vec!["value:keep"; 32].join(" | ");
        assert!(PreparedQuery::prepare(&columns, None, Some(&wide_search), None).is_ok());
        let wide = Node::Group(Group {
            kind: GroupKind::And,
            children: vec![leaf; 990],
        });
        assert!(PreparedNode::prepare(&wide).is_ok());
        let error = PreparedQuery::prepare(&columns, None, Some(&wide_search), Some(&wide))
            .err()
            .expect("combined node count must be rejected")
            .to_string();
        assert!(error.contains("1024 nodes"), "{error}");
    }

    #[test]
    fn invalid_refinement_leaves_the_prepared_query_unchanged() {
        let columns = ["value".to_string()];
        let mut query =
            PreparedQuery::prepare(&columns, None, Some("value:keep value:yes"), None).unwrap();
        let original = format!("{:?}", query.node);
        for (search_prefix, condition_prefix, search_terms, condition_terms) in [
            (1, 0, 1, 0),
            (3, 0, 2, 0),
            (0, 1, 2, 0),
            (0, 0, usize::MAX, 1),
        ] {
            assert!(!query
                .refine(
                    &columns,
                    None,
                    search_prefix,
                    condition_prefix,
                    search_terms,
                    condition_terms,
                )
                .unwrap());
            assert_eq!(format!("{:?}", query.node), original);
            assert_eq!(query.projection(), ["value"]);
        }
    }
}
