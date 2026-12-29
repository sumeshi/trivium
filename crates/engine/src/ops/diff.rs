use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::Context as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::analysis::AGGREGATION_LIMITS;
use crate::error::AppError;
use crate::export::atomic::{validate_destination, write_atomically, PublishMode};
use crate::export::write_checked_csv;
use crate::import::csv::MAX_CSV_COLUMNS;
use crate::jobs::JobContext;
use crate::models::{CellKind, ColumnMeta, ProjectMeta};
use crate::project_io::ProjectBatchReader;
use crate::source_identity::DataRevision;
use crate::store::{ProjectData, ProjectsStore};
use crate::value_utils::{json_kind, CellColumns};

mod order;
use order::sort_pending_entries;

const DIFF_CSV_RESULT_COLUMNS: [&str; 3] = ["status", "count_a", "count_b"];

#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct DiffProjectsPayload {
    #[serde(rename = "projectIdA")]
    pub project_id_a: Uuid,
    #[serde(rename = "projectIdB")]
    pub project_id_b: Uuid,
    #[serde(rename = "keyColumns")]
    pub key_columns: Vec<String>,
    #[serde(default)]
    pub destination: Option<String>,
    #[serde(default, rename = "allowOverwrite")]
    #[ts(as = "Option<bool>", optional)]
    pub allow_overwrite: bool,
}

#[derive(Debug, Serialize, PartialEq, ts_rs::TS)]
pub struct DiffEntry {
    /// First encountered values for the key columns.
    pub key: HashMap<String, serde_json::Value>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    #[ts(as = "Option<HashMap<String, String>>", optional)]
    pub key_kinds: HashMap<String, &'static str>,
    pub count_a: usize,
    pub count_b: usize,
    /// "only_a" | "only_b" | "changed" | "same"
    #[ts(type = "\"only_a\" | \"only_b\" | \"changed\" | \"same\"")]
    pub status: String,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct DiffResult {
    pub entries: Vec<DiffEntry>,
    pub status_counts: HashMap<String, usize>,
}

/// Compares two projects by key columns, preserving duplicate counts.
pub fn diff_projects(
    store: &ProjectsStore,
    payload: DiffProjectsPayload,
) -> Result<DiffResult, AppError> {
    diff_projects_with_job(store, payload, &JobContext::none())
}

pub fn diff_projects_with_job(
    store: &ProjectsStore,
    payload: DiffProjectsPayload,
    job: &JobContext,
) -> Result<DiffResult, AppError> {
    job.check_cancelled()?;
    let mut seen = HashSet::new();
    let requested: Vec<&str> = payload
        .key_columns
        .iter()
        .map(|name| name.trim())
        .filter(|name| seen.insert(name.to_lowercase()))
        .collect();
    if requested.is_empty() {
        return Err(AppError::InvalidInput(
            "Key columns must not be empty.".into(),
        ));
    }
    let max_csv_keys = MAX_CSV_COLUMNS - DIFF_CSV_RESULT_COLUMNS.len();
    if payload.destination.is_some() && requested.len() > max_csv_keys {
        return Err(AppError::InvalidInput(format!(
            "Diff CSV supports at most {max_csv_keys} key columns plus its three result columns. Choose fewer keys or omit the CSV destination."
        )));
    }

    let open = |id| -> Result<_, AppError> {
        job.check_cancelled()?;
        let ProjectData { meta, revision, .. } = store.open_project_data(id)?;
        Ok((meta, revision))
    };
    let (a, source_a) = open(&payload.project_id_a)?;
    let fields_a = a.resolve_columns(requested.iter().copied(), "A")?;
    let (b, source_b) = open(&payload.project_id_b)?;
    let fields_b = b.resolve_columns(requested.iter().copied(), "B")?;

    let mut accum = KeyAccum::new();
    count_keys(&a, &source_a, &fields_a, 0, &mut accum, job)?;
    count_keys(&b, &source_b, &fields_b, 1, &mut accum, job)?;
    let names_a: Vec<_> = fields_a.into_iter().map(|c| c.id.clone()).collect();

    let mut typed = accum.typed;
    let remaining_bytes = accum.remaining_bytes;
    let mut pending = Vec::with_capacity(accum.keys.len());
    let mut status_counts: HashMap<String, usize> = ["only_a", "only_b", "changed", "same"]
        .into_iter()
        .map(|status| (status.to_string(), 0))
        .collect();
    for (index, (raw, counts)) in accum.keys.into_iter().enumerate() {
        if index % 1024 == 0 {
            job.check_cancelled()?;
        }
        let [count_a, count_b] = counts.totals;
        let status = match (count_a, count_b) {
            (a, b) if a > 0 && b > 0 && a == b => "same",
            (a, b) if a > 0 && b > 0 => "changed",
            (a, _) if a > 0 => "only_a",
            _ => "only_b",
        };
        if counts
            .values
            .iter()
            .any(|(_, kind)| *kind != CellKind::String)
        {
            typed = true;
        }
        *status_counts.entry(status.to_string()).or_insert(0) += 1;
        pending.push(PendingEntry {
            raw,
            values: counts.values,
            count_a,
            count_b,
            status,
        });
    }
    sort_pending_entries(&mut pending, remaining_bytes, job)?;
    job.check_cancelled()?;
    let mut entries = Vec::with_capacity(pending.len());
    for (index, pending) in pending.into_iter().enumerate() {
        if index % 1024 == 0 {
            job.check_cancelled()?;
        }
        let mut key = HashMap::with_capacity(names_a.len());
        let mut key_kinds = HashMap::new();
        for (name, (value, kind)) in names_a.iter().zip(pending.values) {
            if kind != CellKind::String {
                key_kinds.insert(name.clone(), kind.as_str());
            }
            key.insert(name.clone(), value);
        }
        entries.push(DiffEntry {
            key,
            key_kinds,
            count_a: pending.count_a,
            count_b: pending.count_b,
            status: pending.status.to_string(),
        });
    }

    job.check_cancelled()?;
    let verify_sources = || {
        source_a.verify()?;
        source_b.verify()
    };
    if let Some(destination) = payload.destination {
        let path = PathBuf::from(destination);
        let validate = || {
            let mode = validate_destination(&path, store, payload.allow_overwrite)?;
            verify_sources()?;
            Ok(mode)
        };
        write_diff_csv(&entries, &names_a, typed, &path, job, validate)?;
    } else {
        verify_sources()?;
    }

    Ok(DiffResult {
        entries,
        status_counts,
    })
}

struct PendingEntry {
    raw: Box<[u8]>,
    values: Vec<(Value, CellKind)>,
    count_a: usize,
    count_b: usize,
    status: &'static str,
}

struct KeyCounts {
    totals: [usize; 2],
    values: Vec<(Value, CellKind)>,
}

struct KeyAccum {
    keys: HashMap<Box<[u8]>, KeyCounts>,
    remaining_bytes: usize,
    typed: bool,
}

fn budget_error() -> AppError {
    AppError::InvalidInput(format!("Diff exceeds the {} MiB aggregation budget. Choose fewer key columns or compare smaller projects.", AGGREGATION_LIMITS.bytes >> 20))
}

impl KeyAccum {
    fn new() -> Self {
        Self {
            keys: HashMap::new(),
            remaining_bytes: AGGREGATION_LIMITS.bytes,
            typed: false,
        }
    }

    fn add(
        &mut self,
        key: &[u8],
        values: &mut Vec<(Value, CellKind)>,
        side: usize,
        column_bytes: usize,
    ) -> Result<(), AppError> {
        if let Some(counts) = self.keys.get_mut(key) {
            counts.totals[side] += 1;
            return Ok(());
        }
        if self.keys.len() >= AGGREGATION_LIMITS.distinct {
            return Err(AppError::InvalidInput(format!(
                "Diff exceeds {} distinct keys. Choose fewer key columns or compare smaller projects.", AGGREGATION_LIMITS.distinct
            )));
        }
        let mut bytes = key.len().saturating_add(256).saturating_add(column_bytes);
        for (value, _) in values.iter() {
            if let Value::String(text) = value {
                bytes = bytes.saturating_add(text.capacity());
            }
        }
        self.remaining_bytes = self
            .remaining_bytes
            .checked_sub(bytes)
            .ok_or_else(budget_error)?;
        let mut totals = [0; 2];
        totals[side] = 1;
        self.keys.insert(
            key.into(),
            KeyCounts {
                totals,
                values: std::mem::take(values),
            },
        );
        Ok(())
    }
}

fn count_keys(
    meta: &ProjectMeta,
    revision: &DataRevision,
    fields: &[&ColumnMeta],
    side: usize,
    accum: &mut KeyAccum,
    job: &JobContext,
) -> Result<(), AppError> {
    job.check_cancelled()?;
    let projection = CellColumns::projection(meta, fields.iter().copied());
    let mut reader = ProjectBatchReader::open(&revision.path, &projection)?;
    revision.verify()?;
    accum.typed |= json_kind::column(meta).is_some();
    let column_bytes = fields
        .iter()
        .map(|c| 2 * (c.id.len() + size_of::<(String, Value)>() + 64))
        .sum();
    let mut key = Vec::new();
    let mut values = Vec::new();
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch?;
        let columns = CellColumns::with_types(
            &batch.frame,
            fields.iter().copied(),
            json_kind::typed_width(meta),
        )?;
        for row in 0..batch.frame.height() {
            if row % 1024 == 0 {
                job.check_cancelled()?;
            }
            values.clear();
            columns.row_key(
                row,
                &mut key,
                AGGREGATION_LIMITS.bytes,
                budget_error,
                Some(&mut values),
            )?;
            accum.add(&key, &mut values, side, column_bytes)?;
        }
        job.report_progress(
            (batch.offset + batch.frame.height()) as u64,
            Some(reader.total_rows() as u64),
            Some("Comparing project keys".into()),
        );
    }
    job.check_cancelled()
}

fn write_diff_csv(
    entries: &[DiffEntry],
    key_names: &[String],
    typed: bool,
    destination: &Path,
    job: &JobContext,
    validate: impl Fn() -> Result<PublishMode, AppError>,
) -> Result<(), AppError> {
    write_atomically(destination, job, validate, |_, output| {
        write_checked_csv(output, |output| {
            let mut writer = csv::WriterBuilder::new()
                .has_headers(true)
                .from_writer(output);
            writer
                .write_record(
                    DIFF_CSV_RESULT_COLUMNS
                        .into_iter()
                        .chain(key_names.iter().map(String::as_str)),
                )
                .context("failed to write diff CSV header")?;
            for (index, entry) in entries.iter().enumerate() {
                if index % 1024 == 0 {
                    job.check_cancelled()?;
                }
                let mut record = vec![
                    entry.status.clone(),
                    entry.count_a.to_string(),
                    entry.count_b.to_string(),
                ];
                for name in key_names {
                    let value = &entry.key[name];
                    record.push(match value {
                        // Typed keys use JSON literals, so a blank field is unambiguous.
                        Value::Null
                            if entry.key_kinds.get(name).copied()
                                == Some(CellKind::Missing.as_str()) =>
                        {
                            String::new()
                        }
                        Value::String(text) if !typed || entry.key_kinds.contains_key(name) => {
                            text.clone()
                        }
                        _ => value.to_string(),
                    });
                }
                writer
                    .write_record(&record)
                    .context("failed to write diff CSV row")?;
            }
            writer.flush().context("failed to flush diff CSV")?;
            Ok(())
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_projects_share_one_budget_and_the_first_representative() {
        let mut accum = KeyAccum::new();
        let mut values = vec![(Value::String(" x ".into()), CellKind::String)];
        accum.add(b"x", &mut values, 0, 128).unwrap();
        accum.remaining_bytes = 1024;
        accum.add(b"x", &mut values, 1, 128).unwrap();
        assert_eq!(accum.remaining_bytes, 1024);
        assert_eq!(accum.keys[&b"x"[..]].totals, [1, 1]);
        assert_eq!(accum.keys[&b"x"[..]].values[0].0, " x ");
        values.push((Value::String("y".repeat(1024)), CellKind::String));
        let error = accum.add(b"y", &mut values, 1, 128).unwrap_err();
        assert!(error.to_string().contains("aggregation budget"));
        assert_eq!(accum.keys.len(), 1);
    }

    fn pending(raw: &[u8], value: &str, kind: CellKind, status: &'static str) -> PendingEntry {
        PendingEntry {
            raw: raw.into(),
            values: vec![(Value::String(value.to_owned()), kind)],
            count_a: 1,
            count_b: 0,
            status,
        }
    }

    #[test]
    fn semantic_order_uses_value_not_length_frames_and_observes_cancellation() {
        let mut entries = vec![
            pending(b"\x03b", "b", CellKind::String, "only_a"),
            pending(b"\x04aa", "aa", CellKind::String, "only_a"),
            pending(b"\x07int-10", "10", CellKind::Int, "only_a"),
            pending(b"\x03a", "a", CellKind::String, "only_a"),
            pending(b"\x07int-2", "2", CellKind::Int, "only_a"),
            pending(b"\x08other", "z", CellKind::String, "only_b"),
        ];
        sort_pending_entries(&mut entries, AGGREGATION_LIMITS.bytes, &JobContext::none()).unwrap();
        let ordered: Vec<_> = entries
            .iter()
            .map(|entry| {
                (
                    entry.values[0].1,
                    entry.values[0].0.as_str().unwrap_or_default().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            ordered,
            [
                (CellKind::Int, "2".into()),
                (CellKind::Int, "10".into()),
                (CellKind::String, "a".into()),
                (CellKind::String, "aa".into()),
                (CellKind::String, "b".into()),
                (CellKind::String, "z".into()),
            ]
        );

        let guard = crate::jobs::queue_job(crate::jobs::JobKind::Analysis, None).unwrap();
        crate::jobs::request_cancel(guard.id());
        let job = JobContext::with_job(guard, None);
        let error = sort_pending_entries(&mut entries, AGGREGATION_LIMITS.bytes, &job)
            .expect_err("cancelled diff sort");
        assert_eq!(error.to_string(), "Cancelled.");
        let error = sort_pending_entries(&mut entries, 1, &JobContext::none())
            .expect_err("diff sort scratch must obey the remaining budget");
        assert!(error.to_string().contains("aggregation budget"));
    }
}
