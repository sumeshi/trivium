use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::Context as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::AppError;
use crate::export::atomic::{validate_destination, write_atomically, PublishMode};
use crate::export::write_checked_csv;
use crate::import::csv::MAX_CSV_COLUMNS;
use crate::jobs::JobContext;
use crate::models::ProjectMeta;
use crate::project_io::{is_internal_column, read_project_schema_columns, ProjectBatchReader};
use crate::store::ProjectsStore;
use crate::value_utils::analysis_key;

const MAX_DISTINCT_KEYS: usize = 100_000;
const MAX_AGGREGATION_BYTES: usize = 256 * 1024 * 1024;
const DIFF_CSV_RESULT_COLUMNS: [&str; 3] = ["status", "count_a", "count_b"];

#[derive(Debug, Deserialize)]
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
    pub allow_overwrite: bool,
}

#[derive(Debug, Serialize, PartialEq)]
pub struct DiffEntry {
    /// First encountered values for the key columns.
    pub key: HashMap<String, serde_json::Value>,
    pub count_a: usize,
    pub count_b: usize,
    /// "only_a" | "only_b" | "changed" | "same"
    pub status: String,
}

#[derive(Debug, Serialize)]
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
        .filter(|name| !name.is_empty() && seen.insert(name.to_lowercase()))
        .collect();
    if requested.is_empty() {
        return Err(AppError::Message("Key columns must not be empty.".into()));
    }
    let max_csv_keys = MAX_CSV_COLUMNS - DIFF_CSV_RESULT_COLUMNS.len();
    if payload.destination.is_some() && requested.len() > max_csv_keys {
        return Err(AppError::Message(format!(
            "Diff CSV supports at most {max_csv_keys} key columns plus its three result columns. Choose fewer keys or omit the CSV destination."
        )));
    }

    let (_meta_a, mut reader_a, names_a) =
        load_keys(store, &payload.project_id_a, &requested, "A", job)?;
    let mut accum = KeyAccum::new();
    count_keys(&mut reader_a, &names_a, &mut accum, 0, job)?;
    drop(reader_a);
    let (_meta_b, mut reader_b, names_b) =
        load_keys(store, &payload.project_id_b, &requested, "B", job)?;
    count_keys(&mut reader_b, &names_b, &mut accum, 1, job)?;
    drop(reader_b);

    let mut keyed = Vec::with_capacity(accum.keys.len());
    let mut status_counts: HashMap<String, usize> = ["only_a", "only_b", "changed", "same"]
        .into_iter()
        .map(|status| (status.to_string(), 0))
        .collect();
    for (index, (key, counts)) in accum.keys.into_iter().enumerate() {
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
        let key_map = names_a.iter().cloned().zip(counts.values).collect();
        *status_counts.entry(status.to_string()).or_insert(0) += 1;
        keyed.push((
            key,
            DiffEntry {
                key: key_map,
                count_a,
                count_b,
                status: status.to_string(),
            },
        ));
    }
    job.check_cancelled()?;
    keyed.sort_by(|left, right| {
        status_rank(&left.1.status)
            .cmp(&status_rank(&right.1.status))
            .then_with(|| left.0.cmp(&right.0))
    });

    if let Some(destination) = payload.destination {
        let path = PathBuf::from(destination);
        let validate = || validate_destination(&path, store, payload.allow_overwrite);
        write_diff_csv(&keyed, &names_a, &path, job, validate)?;
    }

    job.check_cancelled()?;
    Ok(DiffResult {
        entries: keyed.into_iter().map(|(_, entry)| entry).collect(),
        status_counts,
    })
}

struct KeyCounts {
    totals: [usize; 2],
    values: Vec<Value>,
}

struct KeyAccum {
    keys: HashMap<String, KeyCounts>,
    remaining_bytes: usize,
}

impl KeyAccum {
    fn new() -> Self {
        Self {
            keys: HashMap::new(),
            remaining_bytes: MAX_AGGREGATION_BYTES,
        }
    }

    fn add(
        &mut self,
        key: String,
        values: Vec<Value>,
        side: usize,
        column_bytes: usize,
    ) -> Result<(), AppError> {
        let distinct = self.keys.len();
        let counts = match self.keys.entry(key) {
            Entry::Occupied(slot) => slot.into_mut(),
            Entry::Vacant(slot) => {
                if distinct >= MAX_DISTINCT_KEYS {
                    return Err(AppError::Message(format!(
                        "Diff exceeds {MAX_DISTINCT_KEYS} distinct keys. Choose fewer key columns or compare smaller projects."
                    )));
                }
                // Include both the framed comparison key and the original (untrimmed)
                // values, plus space for the output map, its names and allocations.
                let mut bytes = slot
                    .key()
                    .capacity()
                    .saturating_add(256)
                    .saturating_add(column_bytes);
                for value in &values {
                    if let Value::String(text) = value {
                        bytes = bytes.saturating_add(text.capacity());
                    }
                }
                self.remaining_bytes = self.remaining_bytes.checked_sub(bytes).ok_or_else(|| {
                    AppError::Message("Diff exceeds the 256 MiB aggregation budget. Choose fewer key columns or compare smaller projects.".into())
                })?;
                slot.insert(KeyCounts {
                    totals: [0; 2],
                    values,
                })
            }
        };
        counts.totals[side] += 1;
        Ok(())
    }
}

fn load_keys(
    store: &ProjectsStore,
    id: &Uuid,
    requested: &[&str],
    label: &str,
    job: &JobContext,
) -> Result<(ProjectMeta, ProjectBatchReader, Vec<String>), AppError> {
    job.check_cancelled()?;
    let meta = store
        .try_find(id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;
    let path = store.project_dir(&meta.id).join("data.parquet");
    if !path.exists() {
        return Err(AppError::Message("Project data file missing.".into()));
    }
    let schema = read_project_schema_columns(&path).map_err(AppError::from)?;
    let lookup = schema
        .iter()
        .filter(|name| !is_internal_column(name))
        .map(|name| (name.to_lowercase(), name))
        .collect::<HashMap<_, _>>();
    let names = requested
        .iter()
        .map(|name| {
            lookup
                .get(&name.to_lowercase())
                .map(|actual| (*actual).clone())
                .ok_or_else(|| {
                    AppError::Message(format!("Column '{}' not found in project {}.", name, label))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let reader = ProjectBatchReader::open(&path, &names).map_err(AppError::from)?;
    Ok((meta, reader, names))
}

/// Counts rows per key string and records the first row's values per key.
fn count_keys(
    reader: &mut ProjectBatchReader,
    names: &[String],
    accum: &mut KeyAccum,
    side: usize,
    job: &JobContext,
) -> Result<(), AppError> {
    let column_bytes = names
        .iter()
        .map(|name| name.len() + 2 * size_of::<(String, Value)>() + 64)
        .sum();
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let series = names
            .iter()
            .map(|name| batch.frame.column(name).expect("validated key column"))
            .collect::<Vec<_>>();
        for row_idx in 0..batch.frame.height() {
            if row_idx % 1024 == 0 {
                job.check_cancelled()?;
            }
            let mut key = String::new();
            let mut values = Vec::with_capacity(names.len());
            for column in &series {
                let (text, value) = column
                    .get(row_idx)
                    .map(|value| analysis_key(&value))
                    .unwrap_or_default();
                let text = text.trim();
                // Length framing keeps separator characters inside values
                // distinct while retaining the defined trim/null comparison semantics.
                key.push_str(&text.len().to_string());
                key.push(':');
                key.push_str(text);
                values.push(value);
            }
            accum.add(key, values, side, column_bytes)?;
        }
        job.report_progress(
            (batch.offset + batch.frame.height()) as u64,
            Some(reader.total_rows() as u64),
            Some("Comparing project keys".into()),
        );
    }
    job.check_cancelled()?;
    Ok(())
}

fn status_rank(status: &str) -> usize {
    match status {
        "only_a" => 0,
        "only_b" => 1,
        "changed" => 2,
        _ => 3,
    }
}

fn json_to_csv(value: &Value) -> String {
    match value {
        // Empty text and null share a comparison key; the text "null" has its own key.
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        Value::Bool(boolean) => boolean.to_string(),
        Value::Number(number) => number.to_string(),
        other => other.to_string(),
    }
}

fn write_diff_csv(
    entries: &[(String, DiffEntry)],
    key_names: &[String],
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
            for (index, (_, entry)) in entries.iter().enumerate() {
                if index % 1024 == 0 {
                    job.check_cancelled()?;
                }
                let mut record = vec![
                    entry.status.clone(),
                    entry.count_a.to_string(),
                    entry.count_b.to_string(),
                ];
                for name in key_names {
                    record.push(json_to_csv(entry.key.get(name).unwrap_or(&Value::Null)));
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
        accum
            .add("1:x".into(), vec![Value::String(" x ".into())], 0, 128)
            .unwrap();
        accum.remaining_bytes = 1024;
        accum
            .add("1:x".into(), vec![Value::String("x".into())], 1, 128)
            .unwrap();
        assert_eq!(accum.remaining_bytes, 1024);
        assert_eq!(accum.keys["1:x"].totals, [1, 1]);
        assert_eq!(accum.keys["1:x"].values[0], " x ");
        let error = accum
            .add(
                "1:y".into(),
                vec![Value::String(format!("y{}", " ".repeat(1024)))],
                1,
                128,
            )
            .unwrap_err();
        assert!(error.to_string().contains("aggregation budget"));
        assert_eq!(accum.keys.len(), 1);
    }
}
