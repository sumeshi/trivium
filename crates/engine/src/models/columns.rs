use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use super::{AppError, ProjectMeta};

/// Generated names are local to their result, never portable source headers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub enum ColumnOrigin {
    Generated,
    Computed,
    Group {
        source: String,
        granularity: crate::analysis::group_time::GroupGranularity,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        input: Option<Box<ColumnOrigin>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[ts(optional)]
        missing: Option<String>,
    },
}

/// Where a data column came from and how it is displayed.
///
/// Internal ids (`c000001`) keep query addressing separate from display labels
/// and original source paths.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
pub struct ColumnMeta {
    /// Internal column id, such as `c000001`.
    pub id: String,
    /// Display label shared by the table, scoped search and timelines.
    pub label: String,
    /// Original CSV header or JSON Pointer.
    pub source: String,
    /// One-based position for repeated or unnamed headings, before exclusions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub source_position: Option<usize>,
    /// Exact occurrence before exclusions, for names ambiguous in search.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub source_occurrence: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub origin: Option<ColumnOrigin>,
    /// Saved custom heading when the display name needs disambiguation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub alias: Option<String>,
    /// Zero-based position in storage.
    pub order: usize,
}

pub(crate) type SourceKey<'a> = (
    &'a str,
    Option<&'a ColumnOrigin>,
    Option<usize>,
    Option<usize>,
);

impl ColumnMeta {
    pub(crate) fn original_source(&self) -> &str {
        match &self.origin {
            Some(ColumnOrigin::Group { source, .. }) => source,
            _ => &self.source,
        }
    }

    pub(crate) fn group_missing_label(&self) -> Option<&str> {
        match &self.origin {
            Some(ColumnOrigin::Group { missing, .. }) => missing.as_deref(),
            _ => None,
        }
    }

    pub(crate) fn is_calendar_group(&self) -> bool {
        // Regrouping a column with missing values wraps its origin in an exact group.
        let mut origin = self.origin.as_ref();
        while let Some(ColumnOrigin::Group {
            granularity, input, ..
        }) = origin
        {
            if *granularity != crate::analysis::group_time::GroupGranularity::Exact {
                return true;
            }
            origin = input.as_deref();
        }
        false
    }

    pub(crate) fn source_key(&self) -> SourceKey<'_> {
        // A case-only collision affects searches, not an exact source match.
        (
            self.original_source(),
            self.origin.as_ref(),
            self.source_position,
            self.source_position.and(self.source_occurrence),
        )
    }

    pub(crate) fn needs_source_identity(&self) -> bool {
        self.origin.is_some() || self.source_position.is_some() || self.source_occurrence.is_some()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
pub struct JsonParent {
    pub id: String,
    pub children: Vec<String>,
    /// The object retains source values omitted or transformed in the derived table.
    pub partial: bool,
}

pub type JsonParents = Vec<JsonParent>;

impl JsonParent {
    pub(crate) fn project(
        parents_in_order: &[Self],
        remap: &HashMap<&String, (&String, bool)>,
    ) -> JsonParents {
        let mut parents = Vec::new();
        let mut descendants = HashMap::new();
        for parent in parents_in_order {
            let mut partial = parent.partial;
            let mut children = Vec::new();
            for child in &parent.children {
                if let Some(&(id, transformed)) = remap.get(child) {
                    partial |= transformed;
                    children.push(id.clone());
                } else {
                    partial = true;
                    if let Some(retained) = descendants.remove(child) {
                        children.extend(retained);
                    }
                }
            }
            if let Some(&(id, false)) = remap.get(&parent.id) {
                parents.push(JsonParent {
                    id: id.clone(),
                    children,
                    partial,
                });
            } else {
                descendants.insert(&parent.id, children);
            }
        }
        parents
    }
}

impl ProjectMeta {
    pub(crate) fn column_ids(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.id.clone()).collect()
    }

    pub(crate) fn column(&self, id: &str) -> Option<&ColumnMeta> {
        crate::import::columns::column_by_id(&self.columns, id, |c| &c.id)
    }

    pub(crate) fn require_column(&self, id: &str) -> Result<&ColumnMeta, AppError> {
        self.column(id)
            .ok_or_else(|| AppError::NotFound("Column not found.".into()))
    }

    pub(crate) fn column_set<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a String>,
    ) -> Result<HashSet<&str>, AppError> {
        ids.into_iter()
            .map(|id| self.require_column(id).map(|c| c.id.as_str()))
            .collect()
    }

    pub(crate) fn resolve_column(&self, id: &str, label: &str) -> Result<&ColumnMeta, AppError> {
        if id.trim().is_empty() {
            return Err(AppError::InvalidInput(
                "Column IDs must not be empty.".into(),
            ));
        }
        self.column(id).ok_or_else(|| {
            AppError::NotFound(format!("Column '{id}' not found in project {label}."))
        })
    }

    pub(crate) fn resolve_columns<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a str>,
        label: &str,
    ) -> Result<Vec<&ColumnMeta>, AppError> {
        ids.into_iter()
            .map(|id| self.resolve_column(id, label))
            .collect()
    }

    pub(crate) fn is_json(&self) -> bool {
        matches!(
            self.source_format.as_deref(),
            Some("json" | "jsonl" | "ndjson")
        )
    }

    pub(crate) fn incomplete_json_parents(&self, selected: &HashSet<&str>) -> HashSet<String> {
        let mut incomplete = HashSet::new();
        if let Some(parents) = &self.json_parents {
            // Children precede ancestors, so a hidden descendant propagates up the tree.
            for JsonParent {
                id,
                children,
                partial,
            } in parents
            {
                if selected.contains(id.as_str())
                    && (*partial
                        || children.iter().any(|child| {
                            !selected.contains(child.as_str()) || incomplete.contains(child)
                        }))
                {
                    incomplete.insert(id.clone());
                }
            }
        }
        incomplete
    }

    pub(crate) fn resolve_json_parents(&mut self) {
        if self.json_parents.is_some() || !self.is_json() {
            return;
        }
        let paths: HashMap<_, _> = self
            .columns
            .iter()
            .map(|column| (column.source.as_str(), &column.id))
            .collect();
        let mut parents = BTreeMap::<_, Vec<String>>::new();
        for column in &self.columns {
            // Only materialized ancestors have cells. Link to the closest one
            // so a deep path costs one edge regardless of nesting depth.
            let mut path = column.source.as_str();
            while let Some((parent, _)) = path.rsplit_once('/') {
                if let Some(id) = paths.get(parent) {
                    parents
                        .entry((parent.len(), *id))
                        .or_default()
                        .push(column.id.clone());
                    break;
                }
                path = parent;
            }
        }
        self.json_parents = Some(
            parents
                .into_iter()
                .rev()
                .map(|((_, id), children)| JsonParent {
                    id: id.clone(),
                    children,
                    partial: false,
                })
                .collect(),
        );
    }
}
