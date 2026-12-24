use std::{collections::HashMap, path::Path};

use polars::prelude::DataFrame;
use serde::{Deserialize, Serialize};

use crate::{
    analysis::{infer::KindFlags, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta},
    ops::analysis_data::analysis_values,
    project_io::{read_project_schema_and_row_count, ProjectBatchReader},
    storage::{
        compute_column_max_chars, load_setting_bytes, save_setting, COLUMN_WIDTH_SAMPLE_ROWS,
    },
    value_utils::json_kind,
};

const PROFILE_KEY: &str = "column_profile";
// Type hints are derived from parser semantics as well as Parquet contents.
// Increment when a parser change can alter column classification.
const INFERENCE_VERSION: u32 = 7;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Signature {
    revision: [u8; 32],
    rows: usize,
    schema: Vec<String>,
}

impl Signature {
    fn read(path: &Path, rows: usize, schema: &[String]) -> Result<Self, AppError> {
        Ok(Self {
            revision: crate::source_identity::revision(path).map_err(anyhow::Error::from)?,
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

#[derive(Default)]
pub(super) struct KindAccumulator(HashMap<String, KindFlags>);

impl KindAccumulator {
    pub fn observe(
        &mut self,
        frame: &DataFrame,
        columns: &[ColumnMeta],
        meta: Option<&ProjectMeta>,
        job: &JobContext,
    ) -> Result<(), AppError> {
        let needs_legacy_originals = columns.iter().any(|column| {
            !self
                .0
                .get(&column.id)
                .is_some_and(|flags| flags.nonblank_kind() == ColumnKind::String)
        });
        let legacy_originals = match meta {
            Some(meta) if needs_legacy_originals && json_kind::uses_original_records(meta) => {
                json_kind::decoded_originals(meta, frame, job)?
            }
            _ => None,
        };
        for column in columns {
            let name = &column.id;
            if self
                .0
                .get(name)
                .is_some_and(|flags| flags.nonblank_kind() == ColumnKind::String)
            {
                continue;
            }
            let values = analysis_values(frame, column)?;
            let tags = match meta {
                Some(meta) if json_kind::column(meta).is_some() => {
                    if let Some(records) = &legacy_originals {
                        Some(json_kind::tags_from_records(records, column))
                    } else {
                        json_kind::frame_tags(meta, frame, column, job)?
                    }
                }
                _ => json_kind::stored_tag_column(frame, columns.len(), column.order)?,
            };
            let flags = self.0.entry(name.clone()).or_default();
            if let Some(tags) = tags {
                flags.observe_rows_tagged(values, &tags, 0..values.len(), job)?;
            } else {
                flags.observe_rows(values, 0..values.len(), job)?;
            }
        }
        Ok(())
    }

    pub fn finish(mut self, columns: &[ColumnMeta]) -> HashMap<String, String> {
        for column in columns {
            let name = &column.id;
            self.0.entry(name.clone()).or_default();
        }
        self.0
            .into_iter()
            .map(|(name, flags)| (name, flags.finish().as_str().to_string()))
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

fn profile_matches_columns(meta: &ProjectMeta, profile: &ColumnProfile) -> bool {
    meta.columns
        .iter()
        .all(|c| profile.kinds.contains_key(&c.id) && profile.widths.contains_key(&c.id))
}

/// Return a cached profile for the current data file without rebuilding it.
pub(super) fn cached_profile(
    project_dir: &Path,
    meta: &ProjectMeta,
    schema: &[String],
) -> Result<Option<ColumnProfile>, AppError> {
    let path = project_dir.join("data.parquet");
    let signature = Signature::read(&path, meta.total_records, schema)?;
    Ok(
        read_matching_profile(project_dir, &signature)?.filter(|profile| {
            profile.inference_version == INFERENCE_VERSION && profile_matches_columns(meta, profile)
        }),
    )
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
    if let Some(profile) = read_matching_profile(project_dir, &signature)?
        .filter(|profile| profile_matches_columns(meta, profile))
    {
        if profile.inference_version == INFERENCE_VERSION {
            return Ok(profile);
        }
        // The data did not change. Only inferred types are stale;
        // retain the import-time width sample exactly.
        matching_widths = Some(profile.widths);
    }
    let ids = meta.column_ids();
    let mut projection = ids.clone();
    if let Some(tag_column) = json_kind::column(meta) {
        projection.push(tag_column.to_owned());
    }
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
    let mut reader = ProjectBatchReader::open(&path, &projection).map_err(AppError::from)?;
    job.report_progress(0, Some(rows as u64), Some("Updating column types".into()));
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        inferred.observe(&batch.frame, &meta.columns, Some(meta), job)?;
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
