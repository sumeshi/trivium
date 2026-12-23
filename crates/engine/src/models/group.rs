use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::CellKind;
use crate::analysis::group_time::{GroupGranularity, GroupTimeRange};

#[derive(Debug, Default, Clone, Copy, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "lowercase")]
pub enum GroupSortKey {
    #[default]
    Count,
    Name,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "lowercase")]
pub enum GroupSortDirection {
    Asc,
    #[default]
    Desc,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SavedGroupPanel {
    pub open: bool,
    pub columns: Vec<String>,
    #[ts(type = "Record<string, GroupGranularity>")]
    pub granularities: BTreeMap<String, GroupGranularity>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub time_column: Option<String>,
    pub sort_by: GroupSortKey,
    pub sort_direction: GroupSortDirection,
    #[serde(deserialize_with = "Option::deserialize")]
    pub filter: Option<SavedGroupFilter>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub struct SavedGroupFilter {
    pub ids: Vec<String>,
    pub selection: GroupSelection,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub struct GroupSelection {
    pub columns: Vec<String>,
    pub path: Vec<SavedGroupNode>,
}

/// A selected path keeps the exact label and never includes a result subtree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct SavedGroupNode {
    pub label: String,
    #[serde(deserialize_with = "Option::deserialize")]
    pub value: Option<String>,
    pub count: usize,
    pub children: [(); 0],
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub value_kind: Option<CellKind>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    #[ts(as = "Option<bool>", optional)]
    pub quoted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub range: Option<GroupTimeRange>,
}
