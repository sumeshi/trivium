//! Read an import's saved diagnostics without loading them all into RAM.
use std::{
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

use anyhow::Context;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::{
    error::AppError,
    export::atomic::{validate_destination, write_atomically},
    import::{
        diagnostics::{JournalEntry, SkippedRecordPreview, ISSUES_FILE},
        options::{ImportIssue, ImportIssueAction, ImportReport},
    },
    jobs::JobContext,
    store::ProjectsStore,
};

const MAX_ISSUE_LINE_BYTES: usize = 16 * 1024;
const SKIPPED_PAGE_SIZE: usize = 20;

#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(optional_fields = nullable)]
pub struct ExportImportReportPayload {
    pub project_id: Uuid,
    pub destination: String,
    #[serde(default)]
    #[ts(as = "Option<bool>", optional)]
    pub allow_overwrite: bool,
}

#[derive(Debug, Clone, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct ExportImportReportResult {
    pub destination: String,
    pub issues_written: usize,
    /// Whether every recorded issue is present, independently of source recovery.
    pub complete: bool,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
#[ts(optional_fields = nullable)]
pub struct PreviewSkippedRecordsPayload {
    pub project_id: Uuid,
    #[ts(as = "Option<f64>")]
    pub cursor: Option<u64>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct SkippedRecord {
    pub source_record: Option<usize>,
    pub reason: String,
    pub preview: Option<SkippedRecordPreview>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct SkippedRecordsPage {
    pub records: Vec<SkippedRecord>,
    #[ts(type = "number | null")]
    pub next_cursor: Option<u64>,
}

pub fn preview_skipped_records(
    store: &ProjectsStore,
    payload: PreviewSkippedRecordsPayload,
    job: &JobContext,
) -> Result<SkippedRecordsPage, AppError> {
    job.check_cancelled()?;
    let meta = store
        .try_find(&payload.project_id)?
        .ok_or_else(|| AppError::NotFound("Project not found.".into()))?;
    let report = meta
        .import_report
        .ok_or_else(|| AppError::NotFound("This case has no saved import report.".into()))?;
    let offset = payload.cursor.unwrap_or_default();
    let mut records = Vec::new();
    let mut next_cursor = None;
    if report.full_diagnostics != Some(true) {
        // Earlier imports may contain only the issue sample saved in metadata.
        for (index, issue) in report.issues.into_iter().filter(is_skipped).enumerate() {
            if (index as u64) < offset {
                continue;
            }
            if records.len() == SKIPPED_PAGE_SIZE {
                next_cursor = Some(index as u64);
                break;
            }
            records.push(skipped(issue, None));
        }
    } else if let Some(mut reader) = open_journal(&store.project_dir(&meta.id), meta.id, &report)? {
        if offset > 0 {
            reader
                .seek(SeekFrom::Start(offset - 1))
                .context("failed to seek within saved import diagnostics")?;
            let mut boundary = [0];
            if reader.read_exact(&mut boundary).is_err() || boundary[0] != b'\n' {
                return Err(AppError::InvalidInput(
                    "Invalid skipped record preview cursor.".into(),
                ));
            }
        }
        let mut position = offset;
        let mut line = Vec::new();
        while let Some(entry) = read_saved_issue(&mut reader, &mut line, &report, job)? {
            let start = position;
            position += line.len() as u64;
            if is_skipped(&entry.issue) {
                if records.len() == SKIPPED_PAGE_SIZE {
                    next_cursor = Some(start);
                    break;
                }
                records.push(skipped(entry.issue, entry.preview));
            }
        }
    }
    Ok(SkippedRecordsPage {
        records,
        next_cursor,
    })
}

fn is_skipped(issue: &ImportIssue) -> bool {
    issue.action == ImportIssueAction::Skipped
}

fn skipped(issue: ImportIssue, preview: Option<SkippedRecordPreview>) -> SkippedRecord {
    SkippedRecord {
        source_record: issue.source_record,
        reason: issue.reason,
        preview,
    }
}

pub fn export_import_report(
    store: &ProjectsStore,
    payload: ExportImportReportPayload,
) -> Result<ExportImportReportResult, AppError> {
    export_import_report_with_job(store, payload, &JobContext::none())
}

pub fn export_import_report_with_job(
    store: &ProjectsStore,
    payload: ExportImportReportPayload,
    job: &JobContext,
) -> Result<ExportImportReportResult, AppError> {
    job.check_cancelled()?;
    let meta = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::NotFound("Project not found.".into()))?;
    let report = meta
        .import_report
        .as_ref()
        .ok_or_else(|| AppError::NotFound("This case has no saved import report.".into()))?;
    if report.full_diagnostics != Some(true) || report.issues.len() > report.issue_count {
        return Err(invalid_journal());
    }
    let destination = PathBuf::from(&payload.destination);
    let mut summary_report = report.clone();
    summary_report.issues.clear();
    let written = write_atomically(
        &destination,
        job,
        || validate_destination(&destination, store, payload.allow_overwrite),
        |_, writer| {
            write_line(
                writer,
                &json!({
                    "type": "summary", "version": 1, "diagnosticsComplete": true,
                    "project": { "id": meta.id, "name": meta.name,
                        "sourceFileName": meta.source_file_name, "sourceSha256": meta.source_sha256,
                        "sourceFormat": meta.source_format, "sourceSize": meta.source_size },
                    "report": summary_report,
                }),
            )?;
            match open_journal(&store.project_dir(&meta.id), meta.id, report)? {
                Some(reader) => write_journal(reader, writer, report, job),
                None => Ok(0),
            }
        },
    )?;
    Ok(ExportImportReportResult {
        destination: payload.destination,
        issues_written: written,
        complete: true,
    })
}

fn open_journal(
    directory: &Path,
    project_id: Uuid,
    report: &ImportReport,
) -> Result<Option<BufReader<File>>, AppError> {
    if report
        .diagnostics_project_id
        .is_some_and(|id| id != project_id)
    {
        return Err(invalid_journal());
    }
    let path = directory.join(ISSUES_FILE);
    let metadata = match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && report.issue_count == 0 => {
            return Ok(None);
        }
        result => result.context("failed to inspect saved import diagnostics")?,
    };
    if !metadata.file_type().is_file() {
        return Err(AppError::Message(
            "Saved import diagnostics are not a regular case file.".into(),
        ));
    }
    let file = crate::source_file::open_regular(&path)
        .context("failed to open saved import diagnostics")?;
    Ok(Some(BufReader::new(file)))
}

fn read_saved_issue(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
    report: &ImportReport,
    job: &JobContext,
) -> Result<Option<JournalEntry>, AppError> {
    job.check_cancelled()?;
    line.clear();
    let length = reader
        .take((MAX_ISSUE_LINE_BYTES + 1) as u64)
        .read_until(b'\n', line)
        .context("failed to read saved import diagnostics")?;
    if length == 0 {
        return Ok(None);
    }
    if length > MAX_ISSUE_LINE_BYTES || line.last() != Some(&b'\n') {
        return Err(invalid_journal());
    }
    let entry: JournalEntry = serde_json::from_slice(line).map_err(|_| invalid_journal())?;
    // Check every entry, including pages read by seeking directly to a cursor.
    if entry.project_id != report.diagnostics_project_id || entry.issue.reason.chars().count() > 320
    {
        return Err(invalid_journal());
    }
    Ok(Some(entry))
}

fn write_journal(
    mut reader: impl BufRead,
    writer: &mut impl Write,
    report: &ImportReport,
    job: &JobContext,
) -> Result<usize, AppError> {
    let mut line = Vec::new();
    let mut count = 0;
    while let Some(entry) = read_saved_issue(&mut reader, &mut line, report, job)? {
        if count >= report.issue_count
            || report
                .issues
                .get(count)
                .is_some_and(|sample| sample != &entry.issue)
        {
            return Err(invalid_journal());
        }
        write_issue(writer, &entry.issue)?;
        count += 1;
    }
    if count != report.issue_count {
        return Err(invalid_journal());
    }
    Ok(count)
}

fn write_issue(writer: &mut impl Write, issue: &ImportIssue) -> Result<(), AppError> {
    write_line(
        writer,
        &json!({ "type": "issue", "sourceRecord": issue.source_record,
        "action": issue.action, "reason": issue.reason }),
    )
}

fn write_line(writer: &mut impl Write, value: &impl Serialize) -> Result<(), AppError> {
    serde_json::to_writer(&mut *writer, value).context("failed to write import report")?;
    writer
        .write_all(b"\n")
        .context("failed to write import report")?;
    Ok(())
}

fn invalid_journal() -> AppError {
    AppError::Message("Saved import diagnostics are incomplete or invalid.".into())
}
