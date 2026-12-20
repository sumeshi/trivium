use std::{collections::HashMap, fs, path::Path, time::UNIX_EPOCH};

use polars::prelude::DataFrame;
use serde::{Deserialize, Serialize};

use crate::{
    analysis::{infer::series_kind_with_job, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta},
    ops::analysis_data::analysis_values,
    project_io::{read_project_schema_and_row_count, ProjectBatchReader},
    storage::{
        compute_column_max_chars, load_setting_bytes, save_setting, COLUMN_WIDTH_SAMPLE_ROWS,
    },
};

const PROFILE_KEY: &str = "column_profile";
// Type hints are derived from parser semantics as well as Parquet contents.
// Increment when a parser change can alter column classification.
const INFERENCE_VERSION: u32 = 3;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Signature {
    bytes: u64,
    modified_nanos: String,
    rows: usize,
    schema: Vec<String>,
}

impl Signature {
    fn read(path: &Path, rows: usize, schema: &[String]) -> Result<Self, AppError> {
        let metadata = fs::metadata(path).map_err(anyhow::Error::from)?;
        let modified = metadata.modified().map_err(anyhow::Error::from)?;
        let nanos = modified
            .duration_since(UNIX_EPOCH)
            .map_err(|error| AppError::Message(format!("Invalid data modification time: {error}")))?
            .as_nanos()
            .to_string();
        Ok(Self {
            bytes: metadata.len(),
            modified_nanos: nanos,
            rows,
            schema: schema.to_vec(),
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct ColumnProfile {
    inference_version: u32,
    signature: Signature,
    pub kinds: HashMap<String, String>,
    pub widths: HashMap<String, usize>,
}

/// Merge complete batch classifications without losing mixed-type evidence.
/// Empty text/null batches contribute no type; datetime mixed with numbers is
/// text, while integer mixed with floating point remains numeric.
fn merge(left: ColumnKind, right: ColumnKind) -> ColumnKind {
    use ColumnKind::*;
    match (left, right) {
        (Null, other) | (other, Null) => other,
        (Int, Float) | (Float, Int) => Float,
        (left, right) if left == right => left,
        _ => String,
    }
}

#[derive(Default)]
pub(in crate::ops) struct KindAccumulator(HashMap<String, ColumnKind>);

impl KindAccumulator {
    pub fn observe(
        &mut self,
        frame: &DataFrame,
        columns: &[ColumnMeta],
        job: &JobContext,
    ) -> Result<(), AppError> {
        for column in columns {
            let name = &column.id;
            if self.0.get(name) == Some(&ColumnKind::String) {
                continue;
            }
            let values = analysis_values(frame, column)?;
            let kind = series_kind_with_job(&values, job)?;
            self.0
                .entry(name.clone())
                .and_modify(|old| *old = merge(*old, kind))
                .or_insert(kind);
        }
        Ok(())
    }

    pub fn kind(&self, column: &str) -> ColumnKind {
        self.0.get(column).copied().unwrap_or(ColumnKind::Null)
    }

    pub fn finish(mut self, columns: &[ColumnMeta]) -> HashMap<String, String> {
        for column in columns {
            let name = &column.id;
            self.0.entry(name.clone()).or_insert(ColumnKind::Null);
        }
        self.0
            .into_iter()
            .map(|(name, kind)| (name, kind.as_str().to_string()))
            .collect()
    }
}

fn read_matching_profile(
    project_dir: &Path,
    signature: &Signature,
) -> Result<Option<ColumnProfile>, AppError> {
    let cached = load_setting_bytes(project_dir, PROFILE_KEY).map_err(AppError::from)?;
    Ok(cached
        .and_then(|bytes| serde_json::from_slice::<ColumnProfile>(&bytes).ok())
        .filter(|profile| &profile.signature == signature))
}

/// An analysis only needs the whole-column hint when its own selection has no
/// present values. Reuse the profile without triggering a full profile rebuild.
pub(in crate::ops) fn cached_column_kind(
    path: &Path,
    column: &str,
) -> Result<Option<ColumnKind>, AppError> {
    let directory = path.parent().expect("project data has a case directory");
    let (schema, rows) = read_project_schema_and_row_count(path).map_err(AppError::from)?;
    let signature = Signature::read(path, rows, &schema)?;
    Ok(read_matching_profile(directory, &signature)?
        .filter(|profile| profile.inference_version == INFERENCE_VERSION)
        .and_then(|mut profile| serde_json::from_value(profile.kinds.remove(column)?.into()).ok()))
}

pub(super) fn save_import_profile(
    project_dir: &Path,
    rows: usize,
    schema: &[String],
    kinds: HashMap<String, String>,
    widths: HashMap<String, usize>,
) -> Result<(), AppError> {
    let signature = Signature::read(&project_dir.join("data.parquet"), rows, schema)?;
    let profile = ColumnProfile {
        inference_version: INFERENCE_VERSION,
        signature,
        kinds,
        widths,
    };
    save_setting(
        project_dir,
        PROFILE_KEY,
        &serde_json::to_value(profile).map_err(anyhow::Error::from)?,
    )
    .map_err(AppError::from)
}

/// Use a matching cached profile or rebuild it through projected batches.
pub(super) fn load_profile(
    project_dir: &Path,
    meta: &ProjectMeta,
    schema: &[String],
    job: &JobContext,
) -> Result<ColumnProfile, AppError> {
    job.check_cancelled()?;
    let path = project_dir.join("data.parquet");
    let rows = meta.total_records;
    let signature = Signature::read(&path, rows, schema)?;
    let mut matching_widths = None;
    if let Some(profile) = read_matching_profile(project_dir, &signature)?.filter(|profile| {
        meta.columns
            .iter()
            .all(|c| profile.kinds.contains_key(&c.id) && profile.widths.contains_key(&c.id))
    }) {
        if profile.inference_version == INFERENCE_VERSION {
            return Ok(profile);
        }
        // The data did not change. Only inferred types are stale;
        // retain the import-time width sample exactly.
        matching_widths = Some(profile.widths);
    }
    let ids = meta.column_ids();
    let mut remaining_width_rows = if matching_widths.is_some() {
        0
    } else {
        COLUMN_WIDTH_SAMPLE_ROWS
    };
    let mut widths = matching_widths.unwrap_or_else(|| {
        ids.iter()
            .map(|id| (id.clone(), id.chars().count()))
            .collect()
    });
    let mut inferred = KindAccumulator::default();
    let mut reader = ProjectBatchReader::open(&path, &ids).map_err(AppError::from)?;
    job.report_progress(0, Some(rows as u64), Some("Updating column types".into()));
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        inferred.observe(&batch.frame, &meta.columns, job)?;
        if remaining_width_rows > 0 {
            let sample = batch
                .frame
                .slice(0, remaining_width_rows.min(batch.frame.height()));
            for (id, width) in compute_column_max_chars(&sample) {
                widths
                    .entry(id)
                    .and_modify(|previous| *previous = (*previous).max(width))
                    .or_insert(width);
            }
            remaining_width_rows -= sample.height();
        }
        job.report_progress(
            (batch.offset + batch.frame.height()) as u64,
            Some(rows as u64),
            Some("Updating column types".into()),
        );
    }
    job.check_cancelled()?;
    let profile = ColumnProfile {
        inference_version: INFERENCE_VERSION,
        signature,
        kinds: inferred.finish(&meta.columns),
        widths,
    };
    save_setting(
        project_dir,
        PROFILE_KEY,
        &serde_json::to_value(&profile).map_err(anyhow::Error::from)?,
    )
    .map_err(AppError::from)?;
    Ok(profile)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn classification_merge_preserves_mixed_type_evidence() {
        use ColumnKind::*;
        assert_eq!(merge(Null, Datetime), Datetime);
        assert_eq!(merge(Int, Float), Float);
        assert_eq!(merge(Datetime, Int), String);
        assert_eq!(merge(Float, Datetime), String);
        assert_eq!(merge(String, Int), String);
    }
}
