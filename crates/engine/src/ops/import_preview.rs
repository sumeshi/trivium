//! A bounded, read-only sample. Preview never creates or hashes a project.
use std::{
    collections::BTreeMap,
    io::{Read, Seek, SeekFrom},
    path::Path,
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{error::AppError, import::options::ImportOptions, jobs::JobContext};

mod csv;
mod decode;
mod json;

pub const MAX_PREVIEW_BYTES: usize = 256 * 1024;
const MAX_ROWS: usize = 20;
const MAX_SAMPLE_RECORDS: usize = 200;
const MAX_COLUMNS: usize = 20;
const MAX_CELL_CHARS: usize = 200;
const MAX_DISPLAY_CHARS: usize = 20_000;

#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct PreviewImportPayload {
    pub path: String,
    #[serde(default)]
    pub delimiter: Option<String>,
    #[serde(default, rename = "importOptions")]
    pub import_options: Option<ImportOptions>,
    #[serde(default)]
    pub restore_annotations: Option<bool>,
}

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct ImportPreview {
    #[serde(skip)]
    #[ts(skip)]
    columns_only: bool,
    /// Identifies the ordered source names and CSV header width, including hidden fields.
    pub column_schema: String,
    /// Unclipped sources in sample order, including fields outside the displayed slice.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[ts(as = "Option<Vec<String>>", optional)]
    pub column_sources: Vec<String>,
    /// CSV names beyond this width were generated, even if they look like real headers.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub csv_header_width: Option<usize>,
    /// Generated display labels indexed by the original sample position.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    #[ts(as = "Option<BTreeMap<usize, String>>", optional)]
    pub column_labels: BTreeMap<usize, String>,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    /// Zero-based missing JSON column indices by displayed row. Explicit nulls are present.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    #[ts(as = "Option<BTreeMap<usize, Vec<usize>>>", optional)]
    pub missing_columns: BTreeMap<usize, Vec<usize>>,
    /// JSON strings that would otherwise look like literal values.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    #[ts(as = "Option<BTreeMap<usize, Vec<usize>>>", optional)]
    pub quoted_columns: BTreeMap<usize, Vec<usize>>,
    pub encoding: String,
    pub bom: bool,
    /// Identifies the source snapshot sampled by preview. Pass it to
    /// `create_project` to reject a file replaced before import.
    pub preview_token: String,
    pub truncated: bool,
    pub suggested_delimiter: Option<String>,
    pub warnings: Vec<String>,
}

fn schema_id(sample: &ImportPreview) -> String {
    let mut hash = Sha256::new();
    if let Some(width) = sample.csv_header_width {
        hash.update(b"csv");
        hash.update((width as u64).to_le_bytes());
    }
    for column in &sample.column_sources {
        hash.update((column.len() as u64).to_le_bytes());
        hash.update(column.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

impl ImportPreview {
    fn warning(&mut self, text: impl AsRef<str>) {
        if self.warnings.len() < 8 {
            self.warnings
                .push(text.as_ref().chars().take(240).collect());
        }
    }

    fn clip(&mut self, text: &str, limit: usize) -> String {
        let mut chars = text.chars();
        let mut result: String = chars.by_ref().take(limit).collect();
        if chars.next().is_some() {
            result.pop();
            result.push('…');
            self.truncated = true;
        }
        result
    }

    fn add_row(&mut self, cells: impl IntoIterator<Item = Option<String>>) -> bool {
        let row = cells
            .into_iter()
            .take(MAX_COLUMNS)
            .map(|value| value.map(|text| self.clip(&text, MAX_CELL_CHARS)))
            .collect::<Vec<_>>();
        let existing = self
            .rows
            .iter()
            .flatten()
            .flatten()
            .map(|text| text.chars().count())
            .sum::<usize>();
        let incoming = row
            .iter()
            .flatten()
            .map(|text| text.chars().count())
            .sum::<usize>();
        if self.rows.len() == MAX_ROWS || existing.saturating_add(incoming) > MAX_DISPLAY_CHARS {
            self.truncated = true;
            return false;
        }
        self.rows.push(row);
        true
    }
}

pub fn preview_import(payload: PreviewImportPayload) -> Result<ImportPreview, AppError> {
    preview_import_with_job(payload, &JobContext::none())
}

pub fn preview_import_with_job(
    payload: PreviewImportPayload,
    job: &JobContext,
) -> Result<ImportPreview, AppError> {
    preview_import_from_path_with_job(&payload, Path::new(&payload.path), false, job)
}

/// Read the approved source using the format of the selected filename.
pub fn preview_import_from_path_with_job(
    payload: &PreviewImportPayload,
    source: &Path,
    columns_only: bool,
    job: &JobContext,
) -> Result<ImportPreview, AppError> {
    job.check_cancelled()?;
    let options = payload.import_options.clone().unwrap_or_default();
    let path = Path::new(&payload.path);
    let mut input = crate::source_file::open_regular(source).map_err(|error| {
        let message = format!("Failed to open preview source: {error}");
        if matches!(
            error.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput
        ) {
            AppError::InvalidInput(message)
        } else {
            AppError::Message(message)
        }
    })?;
    let preview_token = crate::source_identity::fingerprint(&input)
        .map_err(|error| AppError::Message(format!("Failed to inspect preview source: {error}")))?;
    let (encoding, skip, bom) =
        crate::import::text_encoding::resolve_encoding(&mut input, options.encoding)?;
    input
        .seek(SeekFrom::Start(skip))
        .map_err(|error| AppError::Message(format!("Failed to read preview: {error}")))?;
    let mut bytes = Vec::new();
    let mut buffer = [0; 16 * 1024];
    while bytes.len() <= MAX_PREVIEW_BYTES {
        job.check_cancelled()?;
        let remaining = (MAX_PREVIEW_BYTES + 1 - bytes.len()).min(buffer.len());
        let count = match input.read(&mut buffer[..remaining]) {
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            result => result
                .map_err(|error| AppError::Message(format!("Failed to read preview: {error}")))?,
        };
        if count == 0 {
            break;
        }
        bytes.extend_from_slice(&buffer[..count]);
    }
    let complete = bytes.len() <= MAX_PREVIEW_BYTES;
    bytes.truncate(MAX_PREVIEW_BYTES);
    let mut result = ImportPreview {
        columns_only,
        column_schema: String::new(),
        column_sources: Vec::new(),
        csv_header_width: None,
        column_labels: BTreeMap::new(),
        columns: Vec::new(),
        rows: Vec::new(),
        missing_columns: BTreeMap::new(),
        quoted_columns: BTreeMap::new(),
        encoding: crate::import::text_encoding::label(encoding).into(),
        bom,
        preview_token,
        truncated: !complete,
        suggested_delimiter: None,
        warnings: Vec::new(),
    };
    let format = crate::import::source_format(path);
    let decode_text = |result: &mut ImportPreview| {
        let (text, decoded_complete) =
            decode::prefix(&bytes, encoding, complete, skip, result, job)?;
        result.truncated |= !decoded_complete;
        Ok::<_, AppError>((text, complete && decoded_complete))
    };
    match format {
        "jsonl" | "ndjson" => json::lines(&bytes, encoding, complete, &options, &mut result, job)?,
        "json" => {
            let (text, text_complete) = decode_text(&mut result)?;
            json::preview(&text, &options, text_complete, &mut result, job)?;
        }
        _ => {
            // Keep UTF-8 bytes intact so the CSV parser can recover at real
            // record boundaries, including quoted multiline fields.
            let decoded = if encoding != crate::import::options::TextEncoding::Utf8 {
                Some(decode_text(&mut result)?)
            } else {
                None
            };
            let (sample, sample_complete) = decoded
                .as_ref()
                .map_or((bytes.as_slice(), complete), |(text, text_complete)| {
                    (text.as_bytes(), *text_complete)
                });
            csv::preview(
                sample,
                sample_complete,
                payload.delimiter.as_deref(),
                &options,
                payload.restore_annotations.unwrap_or(false),
                &mut result,
                job,
            )?;
        }
    }
    if !columns_only {
        result.column_labels =
            crate::import::columns::identify(&result.column_sources, format != "csv")
                .into_iter()
                .filter(|c| {
                    c.label
                        != if format == "csv" {
                            &c.source
                        } else {
                            c.source.strip_prefix('/').unwrap_or(&c.source)
                        }
                })
                .map(|column| (column.order, column.label))
                .collect();
    }
    result.column_schema = schema_id(&result);
    job.check_cancelled()?;
    Ok(result)
}
