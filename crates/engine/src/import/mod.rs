pub(crate) mod columns;
pub mod csv;
pub mod diagnostics;
mod json_source;
pub mod jsonl;
pub mod options;
pub(crate) mod record_limit;
mod strict_json;
pub mod text_encoding;

pub(crate) use json_source::lines::{
    scan_lines as scan_json_lines, SampleLimits as JsonLineSample,
};
pub(crate) use json_source::{array_object, retain_fields, value_to_cell, visit_fields, JsonField};
pub use strict_json::from_reader as parse_json_value;

pub(crate) fn blank_json_line(line: &str) -> bool {
    line.bytes()
        .all(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n'))
}

/// Maximum data columns in an imported source and in any generated result
/// that must remain exportable and reimportable.
pub(crate) const MAX_DATA_COLUMNS: usize = 4_096;

pub(crate) fn check_generated_columns(columns: usize) -> Result<(), crate::error::AppError> {
    if columns > MAX_DATA_COLUMNS {
        return Err(crate::error::AppError::InvalidImportSource(format!(
            "A generated result supports at most {MAX_DATA_COLUMNS} columns; this result would have {columns}. Choose fewer source columns or open a narrower result."
        )));
    }
    Ok(())
}

/// The selected filename determines both preview and import format.
pub(crate) fn source_format(path: &std::path::Path) -> &'static str {
    let extension = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    ["json", "jsonl", "ndjson"]
        .into_iter()
        .find(|format| extension.eq_ignore_ascii_case(format))
        .unwrap_or("csv")
}

/// Internal column id for a source column position.
pub(crate) fn column_id(position: usize) -> String {
    format!("c{:06}", position + 1)
}
