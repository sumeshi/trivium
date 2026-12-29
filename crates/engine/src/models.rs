use std::collections::{BTreeMap, HashMap};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{analysis::datetime::DateTimeFormat, error::AppError};

mod cell_kind;
mod columns;
mod group;

pub use cell_kind::CellKind;
pub use group::{
    GroupSelection, GroupSortDirection, GroupSortKey, SavedGroupFilter, SavedGroupNode,
    SavedGroupPanel,
};

pub(crate) use columns::SourceKey;
pub use columns::{ColumnMeta, ColumnOrigin, JsonParent, JsonParents};

#[derive(Debug, Clone, Serialize, Deserialize, ts_rs::TS)]
pub struct ProjectMeta {
    pub id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub total_records: usize,
    // Saved metadata omits this derived field; the store fills it from SQLite.
    #[serde(default)]
    pub flagged_records: usize,
    pub source_sha256: Option<String>,
    /// Original file name as selected by the user.
    pub source_file_name: Option<String>,
    /// `csv`, `json`, `jsonl`, or `ndjson` when known.
    pub source_format: Option<String>,
    /// Size of the imported bytes. The recorded hash covers the same bytes.
    #[ts(type = "number | null")]
    pub source_size: Option<u64>,
    /// Absolute path of the evidence file as it was when the project was
    /// created. Export refuses to overwrite this file, even with consent.
    pub source_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub source_identity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub import_issues_sha256: Option<String>,
    /// Decoding choices and recovery diagnostics for imported data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub import_report: Option<crate::import::options::ImportReport>,
    pub created_with_version: String,
    /// Generated CSV views can carry JSON cell types alongside ordinary strings.
    pub has_json_types: bool,
    pub columns: Vec<ColumnMeta>,
    /// Materialized JSON parents and retained children, deepest first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub json_parents: Option<JsonParents>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub datetime_formats: Option<BTreeMap<String, String>>,
}

impl ProjectMeta {
    pub(crate) fn creator_hint(&self) -> String {
        format!(" Created with Trivium {}.", self.created_with_version)
    }

    pub(crate) fn datetime_pattern(&self, column: &str) -> Option<&str> {
        self.datetime_formats
            .as_ref()?
            .get(column)
            .map(String::as_str)
    }

    pub(crate) fn datetime_patterns<'a>(
        &self,
        columns: impl Iterator<Item = &'a String>,
    ) -> BTreeMap<String, Option<String>> {
        columns
            .map(|id| (id.clone(), self.datetime_pattern(id).map(str::to_owned)))
            .collect()
    }

    pub(crate) fn datetime_format(&self, column: &str) -> Result<Option<DateTimeFormat>, AppError> {
        self.datetime_pattern(column)
            .map(DateTimeFormat::compile)
            .transpose()
    }
}

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct ProjectSummary<M = ProjectMeta> {
    pub meta: M,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct ProjectWarning {
    pub project_id: Option<Uuid>,
    pub message: String,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct ProjectListing<M = ProjectMeta> {
    pub projects: Vec<ProjectSummary<M>>,
    pub warnings: Vec<ProjectWarning>,
}

/// Fields used by Recent, the tab strip and duplicate confirmation.
#[derive(Debug, Serialize, ts_rs::TS)]
pub struct RecentMeta {
    pub id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub created_at: DateTime<Utc>,
    pub total_records: usize,
    pub flagged_records: usize,
    pub source_sha256: Option<String>,
    pub source_file_name: Option<String>,
    pub source_path: Option<String>,
    pub created_with_version: String,
}

pub type RecentProject = ProjectSummary<RecentMeta>;

impl From<ProjectSummary> for RecentProject {
    fn from(project: ProjectSummary) -> Self {
        Self {
            meta: project.meta.into(),
        }
    }
}

impl From<ProjectMeta> for RecentMeta {
    fn from(meta: ProjectMeta) -> Self {
        Self {
            id: meta.id,
            name: meta.name,
            description: meta.description,
            created_at: meta.created_at,
            total_records: meta.total_records,
            flagged_records: meta.flagged_records,
            source_sha256: meta.source_sha256,
            source_file_name: meta.source_file_name,
            source_path: meta.source_path,
            created_with_version: meta.created_with_version,
        }
    }
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct LogColumn {
    pub id: String,
    pub label: String,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct LogSchema {
    pub columns: Vec<LogColumn>,
    pub column_kinds: HashMap<String, String>,
}

/// Rebuildable view settings for one project.
///
/// This setting is independent from annotations: a missing or broken
/// view state must never prevent the evidence or annotations from loading.
/// `condition` keeps the frontend editor tree as-is; the engine does not
/// interpret it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub struct ViewState {
    #[serde(default)]
    pub search: String,
    #[serde(default, rename = "searchColumns")]
    pub search_columns: Vec<String>,
    /// A preset can define a join order that includes temporarily unchecked columns.
    #[serde(
        default,
        rename = "searchJoinOrder",
        skip_serializing_if = "Option::is_none"
    )]
    #[ts(optional)]
    pub search_join_order: Option<Vec<String>>,
    #[serde(default)]
    pub condition: Option<Value>,
    #[serde(default = "default_view_flag_filter", rename = "flagFilter")]
    pub flag_filter: String,
    #[serde(default, rename = "bookmarkedOnly")]
    pub bookmarked_only: bool,
    #[serde(default, rename = "sortKey")]
    pub sort_key: Option<String>,
    #[serde(default = "default_sort_direction", rename = "sortDirection")]
    pub sort_direction: String,
    #[serde(default, rename = "hiddenColumns")]
    pub hidden_columns: Vec<String>,
    /// Missing keeps first-visible-column freezing; empty unfreezes data.
    /// A column id freezes the display prefix through that id, excluding hidden widths.
    #[serde(
        default,
        rename = "frozenThrough",
        skip_serializing_if = "Option::is_none"
    )]
    #[ts(optional)]
    pub frozen_through: Option<String>,
    #[serde(default, rename = "columnWidths")]
    pub column_widths: BTreeMap<String, f64>,
    #[serde(
        default,
        rename = "noteColumnWidth",
        skip_serializing_if = "Option::is_none"
    )]
    #[ts(optional)]
    pub note_column_width: Option<f64>,
    #[serde(
        default,
        rename = "columnOrder",
        skip_serializing_if = "Option::is_none"
    )]
    #[ts(optional)]
    pub column_order: Option<Vec<String>>,
    #[serde(
        default,
        rename = "columnFormats",
        skip_serializing_if = "Option::is_none"
    )]
    #[ts(optional)]
    pub column_formats: Option<BTreeMap<String, String>>,
    /// Frontend grouping controls and the active drilldown's provenance.
    #[serde(
        default,
        rename = "groupPanel",
        skip_serializing_if = "Option::is_none"
    )]
    #[ts(optional)]
    pub group_panel: Option<SavedGroupPanel>,
    #[serde(default, rename = "logicalRow")]
    pub logical_row: usize,
}

fn default_view_flag_filter() -> String {
    "all".to_string()
}

fn default_sort_direction() -> String {
    "asc".to_string()
}

impl Default for ViewState {
    fn default() -> Self {
        Self {
            search: String::new(),
            search_columns: Vec::new(),
            search_join_order: None,
            condition: None,
            flag_filter: default_view_flag_filter(),
            bookmarked_only: false,
            sort_key: None,
            sort_direction: default_sort_direction(),
            hidden_columns: Vec::new(),
            frozen_through: None,
            column_widths: BTreeMap::new(),
            note_column_width: None,
            column_order: None,
            column_formats: None,
            group_panel: None,
            logical_row: 0,
        }
    }
}

/// One cell as the frontend should read it.
///
/// For list responses `text` is a preview truncated to a fixed number of
/// characters; `truncated` and `length` describe the original value. The
/// source Parquet data is never truncated. `get_cell` returns the full text in
/// the same shape with `truncated = false`.
///
/// `kind` describes the source cell type. Integers are always passed as decimal
/// strings, so a long integer never travels through a JavaScript `Number`.
#[derive(Debug, Clone, Serialize, PartialEq, ts_rs::TS)]
pub struct Cell {
    /// Preview text for list responses; full text from `get_cell`. `None` for
    /// null/missing.
    pub text: Option<String>,
    pub kind: CellKind,
    /// A source JSON string, including in views that also contain generated CSV fields.
    #[serde(rename = "jsonString", skip_serializing_if = "std::ops::Not::not")]
    #[ts(as = "Option<bool>", optional)]
    pub json_string: bool,
    /// A string that could be mistaken for a JSON literal or display marker.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[ts(as = "Option<bool>", optional)]
    pub quoted: bool,
    /// True when `text` is a prefix of the original value.
    #[serde(default)]
    pub truncated: bool,
    /// Original character count. `None` for null/missing.
    #[serde(default)]
    pub length: Option<usize>,
    /// Exact engine-recognized instant; source text remains unchanged.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub datetime_nanos: Option<String>,
    /// Source fractional digits for custom formats or truncated timestamps.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub datetime_fraction_digits: Option<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct RowTarget {
    pub project_id: Uuid,
    pub row_index: usize,
}

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct ProjectRow {
    pub row_index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub origin: Option<RowTarget>,
    /// Exact per-column cell DTOs. This is the only row-value map; display,
    /// copy and filter values all come from here.
    #[serde(default)]
    pub cells: HashMap<String, Cell>,
    pub flag: String,
    pub memo: Option<String>,
    pub tags: Vec<String>,
    pub bookmarked: bool,
}

/// A literal source-cell match, separate from the text-search language.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
pub struct IocCellMatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub kind: Option<CellKind>,
    pub column: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
pub struct IocEntry {
    pub flag: String,
    pub tag: String,
    pub query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub cell: Option<IocCellMatch>,
    /// The rule still needs to be applied to the project rows.
    #[serde(
        default,
        rename = "pendingApply",
        skip_serializing_if = "std::ops::Not::not"
    )]
    #[ts(as = "Option<bool>", optional)]
    pub pending_apply: bool,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(untagged)]
pub enum ExpectedIocs {
    Rules(Vec<IocEntry>),
    Unreadable(String),
}

impl From<Vec<IocEntry>> for ExpectedIocs {
    fn from(entries: Vec<IocEntry>) -> Self {
        Self::Rules(entries)
    }
}

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct IocLoadError {
    pub message: String,
    pub revision: String,
}

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct LoadProjectResponse {
    pub project: ProjectSummary,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    #[ts(as = "Option<bool>", optional)]
    pub read_only: bool,
    /// Data column ids in source order.
    pub columns: Vec<String>,
    /// Source columns containing annotations from a previous CSV export.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub annotation_source_columns: Vec<String>,
    /// Ambiguous CSV headers to review before sharing, never automatically excluded.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub possible_annotation_columns: Vec<String>,
    pub column_max_chars: HashMap<String, usize>,
    /// Effective kinds after applying explicit datetime formats.
    pub column_kinds: HashMap<String, String>,
    /// Original kinds for columns whose type changed under a datetime override.
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    #[ts(as = "Option<HashMap<String, String>>", optional)]
    pub inferred_column_kinds: HashMap<String, String>,
    pub iocs: Vec<IocEntry>,
    /// Set when saved IOC rules are unreadable; the rest of the project still opens.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub ioc_error: Option<IocLoadError>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ts_rs::TS)]
pub struct FlagEntry {
    pub flag: String,
    pub memo: Option<String>,
    /// User-defined tags.
    pub tags: Vec<String>,
    /// Independent bookmark flag.
    pub bookmarked: bool,
}

impl FlagEntry {
    pub fn is_flagged(&self) -> bool {
        crate::flags::recognized_flag_value(&self.flag).is_some_and(|flag| !flag.is_empty())
    }

    /// Preserve all annotation content, including unrecognized stored flag text.
    pub fn is_annotated(&self) -> bool {
        !self.flag.is_empty()
            || self.memo.as_deref().is_some_and(|memo| !memo.is_empty())
            || !self.tags.is_empty()
            || self.bookmarked
    }
}

/// Membership-relevant values before and after a committed annotation update.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct AnnotationChange {
    pub previous_flag: String,
    pub flag: String,
    pub bookmarked: bool,
    pub bookmark_changed: bool,
    pub tags_changed: bool,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct BulkApplied {
    pub updated: usize,
    #[ts(type = "number")]
    pub revision: u64,
    #[serde(skip_serializing_if = "Uuid::is_nil")]
    #[ts(as = "Option<Uuid>", optional)]
    pub generation: Uuid,
}

/// Result of a single-row annotation update.
///
/// The updated row data is not included: the frontend already has it and
/// applies only the annotation fields to its cache.
#[derive(Debug, Clone, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct UpdateFlagResponse {
    /// `None` when the patch removed the last annotation on the row.
    pub entry: Option<FlagEntry>,
    /// Revision within this copy of the project.
    #[ts(type = "number")]
    pub revision: u64,
    #[serde(skip_serializing_if = "Uuid::is_nil")]
    #[ts(as = "Option<Uuid>", optional)]
    pub generation: Uuid,
    /// Detect a replaced database even when this edit advanced by one revision.
    #[serde(skip_serializing_if = "Uuid::is_nil")]
    #[ts(as = "Option<Uuid>", optional)]
    pub previous_generation: Uuid,
    /// Whole-project count after applying this update.
    pub flagged_records: usize,
    /// `None` when the patch left the saved annotation unchanged.
    pub change: Option<AnnotationChange>,
    /// Only valid for the tag predicates supplied with the edit.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub tag_match_changed: Option<bool>,
}
