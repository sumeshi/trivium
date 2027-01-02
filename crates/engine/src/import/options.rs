use crate::{error::AppError, models::ColumnMeta};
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
    /// Zero-based source positions paired with the exact preview header or JSON pointer.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<(usize, String)>>", optional)]
    pub excluded_columns: Vec<(usize, String)>,
    /// Ordered source names confirmed in the preview, before exclusions.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub expected_columns: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub expected_header_width: Option<usize>,
}

impl Default for ImportOptions {
    fn default() -> Self {
        Self {
            encoding: TextEncoding::Auto,
            has_headers: true,
            recover: false,
            excluded_columns: Vec::new(),
            expected_columns: Vec::new(),
            expected_header_width: None,
        }
    }
}

fn selection_mismatch() -> AppError {
    AppError::InvalidImportSource(
        "The column selection does not match this file. Check the import preview.".into(),
    )
}

impl ImportOptions {
    pub(crate) fn validate_annotation_restore(&self, restore: bool) -> Result<(), String> {
        if restore && !self.has_headers {
            return Err("Restoring Trivium annotations requires a header row.".into());
        }
        Ok(())
    }

    pub fn has_column_selection(&self) -> bool {
        !self.excluded_columns.is_empty()
            || !self.expected_columns.is_empty()
            || self.expected_header_width.is_some()
    }

    pub(crate) fn selected_indices<T>(
        &self,
        columns: &[T],
        name: impl Fn(&T) -> &str,
    ) -> Result<Vec<usize>, AppError> {
        if self.excluded_columns.is_empty() {
            return Ok((0..columns.len()).collect());
        }
        let mut keep = vec![true; columns.len()];
        for (position, source) in &self.excluded_columns {
            if columns.get(*position).map(&name) != Some(source.as_str()) || !keep[*position] {
                return Err(selection_mismatch());
            }
            keep[*position] = false;
        }
        Ok((0..columns.len()).filter(|&index| keep[index]).collect())
    }

    pub(super) fn select_columns(
        &self,
        columns: &mut Vec<ColumnMeta>,
        original_width: Option<usize>,
    ) -> Result<Vec<usize>, AppError> {
        // Only JSON fields and generated recovery columns can extend a sample.
        let expected = &self.expected_columns;
        let header_width = original_width.map(|width| if self.has_headers { width } else { 0 });
        if self.expected_header_width.is_some() && self.expected_header_width != header_width {
            return Err(selection_mismatch());
        }
        if !expected.is_empty()
            && (original_width.unwrap_or_default() > expected.len()
                || expected.len() > columns.len()
                || expected
                    .iter()
                    .zip(columns.iter())
                    .any(|(name, col)| name != &col.source))
        {
            return Err(selection_mismatch());
        }
        let positions = self.selected_indices(columns, |c| &c.source)?;
        if positions.len() == columns.len() {
            return Ok(positions);
        }
        if positions.is_empty() {
            return Err(AppError::InvalidImportSource(
                "Select at least one column to import.".into(),
            ));
        }
        let mut order = 0;
        columns.retain_mut(|column| {
            if positions.get(order) != Some(&column.order) {
                return false;
            }
            column.order = order;
            column.id = super::column_id(order);
            order += 1;
            true
        });
        Ok(positions)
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
#[serde(rename_all = "camelCase")]
pub struct ImportReport {
    pub encoding: String,
    pub bom: bool,
    pub has_headers: Option<bool>,
    /// Actual separator for CSV imports.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub delimiter: Option<String>,
    pub recover: bool,
    pub restore_annotations: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub excluded_column_count: Option<usize>,
    /// Original annotation IDs mapped into a generated CSV's columns.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub derived_annotation_columns: Option<Vec<String>>,
    /// Generated columns that contain possible annotation data under new headings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub derived_possible_annotation_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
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

    pub(super) fn with_options(mut self, recover: bool, excluded_columns: usize) -> Self {
        self.recover = recover;
        self.excluded_column_count = (excluded_columns > 0).then_some(excluded_columns);
        self
    }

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
