//! Full diagnostics go to an owned staging file; the metadata keeps 30 examples.
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::options::{ImportIssue, ImportIssueAction, ImportReport};
use crate::error::AppError;

pub const ISSUES_FILE: &str = "import-issues.jsonl";
pub const MAX_SKIPPED_PREVIEW_BYTES: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize, ts_rs::TS)]
pub struct SkippedRecordPreview {
    pub text: String,
    pub truncated: bool,
}

impl SkippedRecordPreview {
    pub fn from_bytes(bytes: &[u8], truncated: bool) -> Self {
        let end = bytes.len().min(MAX_SKIPPED_PREVIEW_BYTES);
        let truncated = truncated || end < bytes.len();
        let prefix = &bytes[..end];
        let incomplete_suffix = if truncated {
            prefix.utf8_chunks().last().map_or(0, |chunk| {
                let invalid = chunk.invalid();
                match std::str::from_utf8(invalid) {
                    Err(error) if error.error_len().is_none() => invalid.len(),
                    _ => 0,
                }
            })
        } else {
            0
        };
        Self {
            text: String::from_utf8_lossy(&prefix[..end - incomplete_suffix]).into_owned(),
            truncated,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct JournalEntry {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    #[serde(flatten)]
    pub issue: ImportIssue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<SkippedRecordPreview>,
}

#[derive(Clone)]
pub struct IssueSink {
    journal: Arc<Mutex<Journal>>,
    project_id: Uuid,
    previews: bool,
}

struct Journal {
    path: PathBuf,
    writer: Option<BufWriter<File>>,
    line: Vec<u8>,
    digest: Sha256,
    count: usize,
    error: Option<String>,
    finished: bool,
}

impl IssueSink {
    /// The path is inside the case's staging directory. A clean import creates
    /// no empty diagnostic file; the first issue claims its name atomically.
    pub fn create(path: &Path, project_id: Uuid) -> Result<Self, AppError> {
        match fs::symlink_metadata(path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => {
                return Err(AppError::Message(
                    "Import diagnostic file already exists.".into(),
                ))
            }
            Err(error) => return Err(failure(error)),
        }
        let journal = Journal {
            path: path.to_path_buf(),
            writer: None,
            line: Vec::new(),
            digest: Sha256::new(),
            count: 0,
            error: None,
            finished: false,
        };
        Ok(Self {
            journal: Arc::new(Mutex::new(journal)),
            project_id,
            previews: true,
        })
    }

    // A malformed record cannot be split reliably to remove excluded fields.
    pub(crate) fn with_previews(mut self, enabled: bool) -> Self {
        self.previews = enabled;
        self
    }

    fn record(&self, entry: &JournalEntry) {
        let mut journal = self.journal.lock();
        if journal.error.is_some() {
            return;
        }
        if journal.finished {
            journal.error = Some("Import diagnostics were written after completion.".into());
            return;
        }
        let result = (|| -> std::io::Result<()> {
            if journal.writer.is_none() {
                journal.writer = Some(BufWriter::new(
                    OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&journal.path)?,
                ));
            }
            let Journal {
                writer,
                line,
                digest,
                ..
            } = &mut *journal;
            line.clear();
            serde_json::to_writer(&mut *line, entry).map_err(std::io::Error::other)?;
            line.push(b'\n');
            writer.as_mut().unwrap().write_all(line)?;
            digest.update(line);
            Ok(())
        })();
        match result {
            Ok(()) => journal.count += 1,
            Err(error) => journal.error = Some(error.to_string()),
        }
    }

    /// A failed journal is an import failure, never an apparently complete
    /// report. Flush and close before the staging directory is published.
    pub fn finish(&self, expected_issues: usize) -> Result<Option<String>, AppError> {
        let mut journal = self.journal.lock();
        if let Some(error) = &journal.error {
            return Err(failure(error));
        }
        if journal.count != expected_issues {
            return Err(AppError::Message(
                "Import diagnostic count does not match the report.".into(),
            ));
        }
        if let Some(mut writer) = journal.writer.take() {
            let result = writer.flush().and_then(|()| writer.get_ref().sync_all());
            drop(writer);
            if let Err(error) = result {
                journal.error = Some(error.to_string());
                return Err(failure(error));
            }
        }
        journal.finished = true;
        Ok((journal.count != 0).then(|| format!("{:x}", journal.digest.clone().finalize())))
    }
}

pub(crate) fn skipped_record_with_preview(
    report: &mut ImportReport,
    sink: Option<&IssueSink>,
    line: usize,
    reason: impl AsRef<str>,
    preview: Option<SkippedRecordPreview>,
) {
    report.source_records += 1;
    skipped_issue_with_preview(report, sink, line, reason, preview);
}

pub(crate) fn skipped_issue_with_preview(
    report: &mut ImportReport,
    sink: Option<&IssueSink>,
    line: usize,
    reason: impl AsRef<str>,
    preview: Option<SkippedRecordPreview>,
) {
    report.skipped_records += 1;
    record_issue(
        report,
        sink,
        Some(line),
        ImportIssueAction::Skipped,
        reason,
        preview,
    );
}

/// Record once in both destinations, with the same bounded reason and order.
/// I/O errors are retained by the sink and must be checked with `finish`.
pub fn issue(
    report: &mut ImportReport,
    sink: Option<&IssueSink>,
    source_record: Option<usize>,
    action: ImportIssueAction,
    reason: impl AsRef<str>,
) {
    record_issue(report, sink, source_record, action, reason, None);
}

fn record_issue(
    report: &mut ImportReport,
    sink: Option<&IssueSink>,
    source_record: Option<usize>,
    action: ImportIssueAction,
    reason: impl AsRef<str>,
    preview: Option<SkippedRecordPreview>,
) {
    let entry = ImportIssue {
        source_record,
        action,
        reason: reason.as_ref().chars().take(320).collect(),
    };
    report.issue(entry.source_record, entry.action.clone(), &entry.reason);
    if let Some(sink) = sink {
        sink.record(&JournalEntry {
            project_id: sink.project_id,
            issue: entry,
            preview: preview.filter(|_| sink.previews),
        });
    }
}

fn failure(error: impl std::fmt::Display) -> AppError {
    AppError::Message(format!("Failed to save import diagnostics: {error}"))
}
