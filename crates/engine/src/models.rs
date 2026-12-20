use std::collections::{BTreeMap, HashMap, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{analysis::datetime::DateTimeFormat, error::AppError};

/// Generated names are local to their result, never portable source headers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub enum ColumnOrigin {
    Generated,
    Computed,
    Group {
        source: String,
        granularity: crate::analysis::group_time::GroupGranularity,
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
    pub(crate) fn source_key(&self) -> SourceKey<'_> {
        // A case-only collision affects searches, not an exact source match.
        (
            &self.source,
            self.origin.as_ref(),
            self.source_position,
            self.source_position.and(self.source_occurrence),
        )
    }

    pub(crate) fn needs_source_identity(&self) -> bool {
        self.origin.is_some() || self.source_position.is_some() || self.source_occurrence.is_some()
    }
}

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
    /// created. Export refuses to overwrite this file.
    pub source_path: Option<String>,
    /// Decoding choices and recovery diagnostics for imported data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub import_report: Option<crate::import::options::ImportReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub created_with_version: Option<String>,
    /// Version 3 also binds the Parquet footer to the case ID.
    pub storage_version: u32,
    pub columns: Vec<ColumnMeta>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub datetime_formats: Option<BTreeMap<String, String>>,
}

pub type JsonParents = Vec<(String, Vec<String>)>;

impl ProjectMeta {
    pub(crate) fn creator_hint(&self) -> String {
        self.created_with_version
            .as_deref()
            .map(|version| format!(" Created with Trivium {version}."))
            .unwrap_or_default()
    }

    pub(crate) fn column(&self, id: &str) -> Option<&ColumnMeta> {
        self.columns
            .iter()
            .find(|column| column.id.eq_ignore_ascii_case(id))
    }

    pub(crate) fn require_column(&self, id: &str) -> Result<&ColumnMeta, AppError> {
        self.column(id)
            .ok_or_else(|| AppError::Message("Column not found.".into()))
    }

    pub(crate) fn is_json(&self) -> bool {
        matches!(
            self.source_format.as_deref(),
            Some("json" | "jsonl" | "ndjson")
        )
    }

    pub(crate) fn incomplete_json_parents(&self, fields: &[String]) -> HashSet<String> {
        let parents = self.json_parents();
        let mut incomplete = HashSet::new();
        if !parents.is_empty() {
            let selected: HashSet<_> = fields.iter().collect();
            // Children precede ancestors, so a hidden descendant propagates up the tree.
            for (id, children) in parents {
                if selected.contains(&id)
                    && (children.is_empty()
                        || children
                            .iter()
                            .any(|child| !selected.contains(child) || incomplete.contains(child)))
                {
                    incomplete.insert(id);
                }
            }
        }
        incomplete
    }

    pub(crate) fn json_parents(&self) -> JsonParents {
        if !self.is_json() {
            return self
                .import_report
                .as_ref()
                .map(|report| report.derived_json_parents.clone())
                .unwrap_or_default();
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
        parents
            .into_iter()
            .rev()
            .map(|((_, id), children)| (id.clone(), children))
            .collect()
    }

    pub(crate) fn datetime_patterns<'a>(
        &self,
        columns: impl Iterator<Item = &'a String>,
    ) -> BTreeMap<String, Option<String>> {
        columns
            .map(|id| {
                let pattern = self
                    .datetime_formats
                    .as_ref()
                    .and_then(|formats| formats.get(id));
                (id.clone(), pattern.cloned())
            })
            .collect()
    }

    pub(crate) fn datetime_format(&self, column: &str) -> Result<Option<DateTimeFormat>, AppError> {
        self.datetime_formats
            .as_ref()
            .and_then(|formats| formats.get(column))
            .map(|pattern| DateTimeFormat::compile(pattern))
            .transpose()
    }
}

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct ProjectSummary {
    pub meta: ProjectMeta,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct ProjectWarning {
    pub project_id: Option<Uuid>,
    pub message: String,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct ProjectListing {
    pub projects: Vec<ProjectSummary>,
    pub warnings: Vec<ProjectWarning>,
}

/// Current on-disk version of the per-project view state.
pub const VIEW_STATE_VERSION: u32 = 1;

/// Rebuildable view settings for one project.
///
/// This setting is independent from annotations: a missing, broken, or newer
/// view state must never prevent the evidence or annotations from loading.
/// `condition` keeps the frontend editor tree as-is; the engine does not
/// interpret it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ts_rs::TS)]
#[serde(deny_unknown_fields)]
pub struct ViewState {
    pub version: u32,
    #[serde(default)]
    pub search: String,
    #[serde(default, rename = "searchColumns")]
    pub search_columns: Vec<String>,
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
    pub column_widths: HashMap<String, f64>,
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
    pub column_formats: Option<HashMap<String, String>>,
    /// Frontend grouping controls and the active drilldown's provenance.
    #[serde(
        default,
        rename = "groupPanel",
        skip_serializing_if = "Option::is_none"
    )]
    #[ts(optional)]
    pub group_panel: Option<Value>,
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
            version: VIEW_STATE_VERSION,
            search: String::new(),
            search_columns: Vec::new(),
            condition: None,
            flag_filter: default_view_flag_filter(),
            bookmarked_only: false,
            sort_key: None,
            sort_direction: default_sort_direction(),
            hidden_columns: Vec::new(),
            frozen_through: None,
            column_widths: HashMap::new(),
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
    /// "string" | "int" | "float" | "bool" | "array" | "object" | "null" | "missing" | "mixed"
    pub kind: String,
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

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct ProjectRow {
    pub row_index: usize,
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

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
pub struct LoadProjectResponse {
    pub project: ProjectSummary,
    /// Data column ids in source order.
    pub columns: Vec<String>,
    /// Display and source metadata for `columns`.
    pub columns_meta: Vec<ColumnMeta>,
    /// Source columns containing annotations from a previous CSV export.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub annotation_source_columns: Vec<String>,
    /// Ambiguous CSV headers to review before sharing, never automatically excluded.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub possible_annotation_columns: Vec<String>,
    /// JSON parent IDs and direct child IDs, deepest first. An empty list means a child was omitted.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<JsonParents>", optional)]
    pub json_parents: JsonParents,
    pub column_max_chars: HashMap<String, usize>,
    pub column_kinds: HashMap<String, String>,
    pub iocs: Vec<IocEntry>,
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
    /// Durable monotonic annotation revision for the project.
    #[ts(type = "number")]
    pub revision: u64,
    /// Whole-project count after applying this update.
    pub flagged_records: usize,
    /// `None` when the patch left the saved annotation unchanged.
    pub change: Option<AnnotationChange>,
}
