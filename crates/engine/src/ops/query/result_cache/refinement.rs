//! Reuse completed conjunction prefixes without retaining another row-id index.

use crate::ops::row_set::RowSet;

use crate::condition::{eval::checked_search_node, GroupKind, Node};

use super::{is_unrestricted_flag_filter, QueryCacheKey, QuerySpec, ResultCache};

#[derive(Debug)]
pub(crate) struct CachedRefinement {
    /// Original row IDs in the requested sort order, before applying new clauses.
    pub ids: RowSet,
    pub search_prefix: usize,
    pub condition_prefix: usize,
    pub search_terms: usize,
    pub condition_terms: usize,
}

/// One key for both equality and prefix lookup. Keep each AND term intact so
/// refinement never has to deserialize old conditions under the cache lock.
#[derive(Debug, Default, PartialEq, Eq, Hash)]
pub(super) struct Clauses {
    pub(super) options: String,
    sort_key: Option<String>,
    search: Vec<String>,
    condition: Vec<String>,
    // A condition, even a literal empty AND, requests a result token.
    has_condition: bool,
}

impl Clauses {
    #[cfg(test)]
    pub(super) fn test_key(text: &str) -> Self {
        Self {
            options: text.into(),
            ..Default::default()
        }
    }

    pub(super) fn analysis(selection: &impl serde::Serialize) -> Option<Self> {
        Some(Self {
            options: format!("analysis:{}", serde_json::to_string(selection).ok()?),
            ..Default::default()
        })
    }

    pub(super) fn new(spec: &QuerySpec) -> Option<Self> {
        let filters = &spec.filters;
        let search =
            checked_search_node(filters.search.as_deref(), filters.condition.as_ref()).ok()?;
        let options = serde_json::to_string(&(
            filters
                .search_columns
                .as_ref()
                .filter(|ids| !ids.is_empty()),
            filters
                .flag_filter
                .as_deref()
                .filter(|flag| !is_unrestricted_flag_filter(Some(flag))),
            filters.bookmarked_only.unwrap_or(false),
            spec.sort_direction.as_deref().unwrap_or("asc"),
        ))
        .ok()?;
        Some(Self {
            options,
            sort_key: spec.sort_key.clone().filter(|key| !key.is_empty()),
            search: conjunction(search.as_ref())?,
            condition: conjunction(filters.condition.as_ref())?,
            has_condition: filters.condition.is_some(),
        })
    }

    pub(super) fn heap_bytes(&self) -> usize {
        size_of::<Self>()
            + 2 * size_of::<usize>()
            + self.options.capacity()
            + self.sort_key.as_ref().map_or(0, String::capacity)
            + (self.search.capacity() + self.condition.capacity()) * size_of::<String>()
            + self
                .search
                .iter()
                .chain(&self.condition)
                .map(String::capacity)
                .sum::<usize>()
    }

    fn len(&self) -> usize {
        self.search.len() + self.condition.len()
    }

    fn extends(&self, prefix: &Self) -> bool {
        self.len() > prefix.len()
            && self.options == prefix.options
            && self.sort_key == prefix.sort_key
            && self.search.starts_with(&prefix.search)
            && self.condition.starts_with(&prefix.condition)
    }
}

fn conjunction(node: Option<&Node>) -> Option<Vec<String>> {
    let mut clauses = Vec::new();
    if let Some(node) = node {
        let mut pending = vec![node];
        while let Some(node) = pending.pop() {
            match node {
                Node::Group(group) if group.kind == GroupKind::And => {
                    pending.extend(group.children.iter().rev());
                }
                node => clauses.push(serde_json::to_string(node).ok()?),
            }
        }
    }
    Some(clauses)
}

impl ResultCache {
    pub(super) fn refinement(
        &mut self,
        key: &QueryCacheKey,
        limit: usize,
    ) -> Option<CachedRefinement> {
        let requested_clauses = &key.spec;
        let mut best: Option<(usize, CachedRefinement)> = None;
        for (position, (base_key, result)) in self.entries.iter().enumerate() {
            if base_key.project_id != key.project_id
                || base_key.within != key.within
                || base_key.data_revision != key.data_revision
                || base_key.datetime_formats != key.datetime_formats
                || (base_key.annotation_token.is_some()
                    && base_key.annotation_token != key.annotation_token)
            {
                continue;
            }
            let base_clauses = &base_key.spec;
            if !requested_clauses.extends(base_clauses)
                || result.ids.len() > limit
                || (requested_clauses.sort_key.is_none()
                    && base_clauses.len() == 0
                    && result.ids.len() == limit)
            {
                continue;
            }
            let improves = best.as_ref().is_none_or(|(_, known)| {
                result.ids.len() < known.ids.len()
                    || (result.ids.len() == known.ids.len()
                        && base_clauses.len() > known.search_prefix + known.condition_prefix)
            });
            if improves {
                best = Some((
                    position,
                    CachedRefinement {
                        ids: result.ids.clone(),
                        search_prefix: base_clauses.search.len(),
                        condition_prefix: base_clauses.condition.len(),
                        search_terms: requested_clauses.search.len(),
                        condition_terms: requested_clauses.condition.len(),
                    },
                ));
            }
        }
        let (position, refinement) = best?;
        let entry = self.entries.remove(position);
        self.entries.push(entry);
        self.hits += 1;
        Some(refinement)
    }
}

#[cfg(test)]
mod tests;
