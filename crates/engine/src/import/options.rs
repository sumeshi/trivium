use crate::models::JsonParents;
use serde::{Deserialize, Serialize};

/// No encoding detection beyond an explicit Unicode byte-order mark.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
pub enum TextEncoding {
    #[default]
    #[serde(rename = "auto")]
    Auto,
    #[serde(rename = "utf-8")]
    Utf8,
    #[serde(rename = "utf-16le")]
    Utf16Le,
    #[serde(rename = "utf-16be")]
    Utf16Be,
    #[serde(rename = "utf-32le")]
    Utf32Le,
    #[serde(rename = "utf-32be")]
    Utf32Be,
    #[serde(rename = "windows-1252")]
    Windows1252,
    #[serde(rename = "shift-jis")]
    ShiftJis,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct ImportOptions {
    pub encoding: TextEncoding,
    pub has_headers: bool,
    pub recover: bool,
}

impl Default for ImportOptions {
    fn default() -> Self {
        Self {
            encoding: TextEncoding::Auto,
            has_headers: true,
            recover: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub enum ImportIssueAction {
    Skipped,
    Repaired,
    UnreadableTail,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct ImportIssue {
    /// Physical CSV/JSONL line or 1-based JSON array element, when known.
    pub source_record: Option<usize>,
    pub action: ImportIssueAction,
    pub reason: String,
}

/// Persistent, bounded provenance for decoding and explicitly requested recovery.
/// Unknown records after an unreadable JSON tail are never counted as skipped.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, ts_rs::TS)]
#[serde(default, rename_all = "camelCase")]
pub struct ImportReport {
    pub encoding: String,
    pub bom: bool,
    pub has_headers: Option<bool>,
    /// Actual separator used for CSV; absent on older reports and other formats.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub delimiter: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub recover: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub restore_annotations: Option<bool>,
    /// Original annotation IDs mapped into a generated CSV's columns.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub derived_annotation_columns: Option<Vec<String>>,
    /// JSON parent and child column IDs retained by a derived CSV.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<JsonParents>", optional)]
    pub derived_json_parents: JsonParents,
    /// True only after the complete, streamed diagnostic journal was finalized.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub full_diagnostics: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub diagnostics_project_id: Option<uuid::Uuid>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub warnings: Vec<String>,
    pub source_records: usize,
    pub imported_records: usize,
    pub skipped_records: usize,
    pub repaired_records: usize,
    pub generated_columns: usize,
    pub unreadable_tail: bool,
    pub issue_count: usize,
    pub issues: Vec<ImportIssue>,
}

impl ImportReport {
    pub const MAX_ISSUES: usize = 30;

    pub fn issue(
        &mut self,
        source_record: Option<usize>,
        action: ImportIssueAction,
        reason: impl AsRef<str>,
    ) {
        self.issue_count = self.issue_count.saturating_add(1);
        if self.issues.len() < Self::MAX_ISSUES {
            self.issues.push(ImportIssue {
                source_record,
                action,
                reason: reason.as_ref().chars().take(320).collect(),
            });
        }
    }
}
