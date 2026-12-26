use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
};

use polars::prelude::DataFrame;
use serde::{Deserialize, Serialize};

use crate::{
    analysis::{datetime::DateTimeColumn, infer::KindFlags, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, ProjectMeta},
    ops::analysis_data::analysis_values,
    project_io::{read_project_schema_and_row_count, ProjectBatchReader},
    storage::{
        cache_setting, compute_column_max_chars, load_setting_bytes, load_setting_bytes_on,
        save_setting, ProjectAccess, COLUMN_WIDTH_SAMPLE_ROWS,
    },
    store::ProjectData,
    value_utils::json_kind,
};

const PROFILE_KEY: &str = "column_profile";
// Type hints are derived from parser semantics as well as Parquet contents.
// Increment when a parser change can alter column classification.
const INFERENCE_VERSION: u32 = 9;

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
pub(super) struct KindAccumulator {
    kinds: HashMap<String, KindFlags>,
    candidates: HashMap<String, DateTimeColumn>,
}

impl KindAccumulator {
    // Only original imports infer formats. Derived views inherit column settings
    // and rebuilding a cached profile must never undo a user's reset.
    pub fn for_import(columns: &[ColumnMeta], generated: bool) -> Self {
        let mut profile = Self::default();
        if !generated {
            for column in columns {
                if let Some(candidate) = DateTimeColumn::new(&column.source) {
                    profile.candidates.insert(column.id.clone(), candidate);
                }
            }
        }
        profile
    }

    pub fn datetime_formats(&self) -> Option<BTreeMap<String, String>> {
        let formats: BTreeMap<_, _> = self
            .candidates
            .iter()
            .filter_map(|(name, candidate)| Some((name.clone(), candidate.pattern()?.to_owned())))
            .collect();
        (!formats.is_empty()).then_some(formats)
    }

    pub fn observe(
        &mut self,
        frame: &DataFrame,
        columns: &[ColumnMeta],
        job: &JobContext,
    ) -> Result<(), AppError> {
        for column in columns {
            let name = &column.id;
            let complete = self
                .kinds
                .get(name)
                .is_some_and(|flags| flags.nonblank_kind() == ColumnKind::String);
            let candidate = self.candidates.get_mut(name);
            if complete && candidate.is_none() {
                continue;
            }
            let values = analysis_values(frame, column)?;
            if let Some(candidate) = candidate {
                let strings = values.str().map_err(anyhow::Error::from)?;
                for (row, text) in strings.iter().enumerate() {
                    if row % 1024 == 0 {
                        job.check_cancelled()?;
                    }
                    if text.is_some_and(|text| !candidate.accepts(text)) {
                        self.candidates.remove(name);
                        break;
                    }
                }
                if complete {
                    continue;
                }
            }
            let tags = json_kind::stored_tag_column(frame, columns.len(), column.order)?;
            let flags = self.kinds.entry(name.clone()).or_default();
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
            self.kinds.entry(name.clone()).or_default();
        }
        self.kinds
            .into_iter()
            .map(|(name, flags)| (name, flags.finish().as_str().to_string()))
            .collect()
    }
}

fn matching_profile(cached: Option<Vec<u8>>, signature: &Signature) -> Option<ColumnProfile> {
    cached
        .and_then(|bytes| serde_json::from_slice::<ColumnProfile>(&bytes).ok())
        .filter(|profile| &profile.signature == signature)
}

fn profile_matches_columns(meta: &ProjectMeta, profile: &ColumnProfile) -> bool {
    meta.columns
        .iter()
        .all(|c| profile.kinds.contains_key(&c.id) && profile.widths.contains_key(&c.id))
}

/// Reuse the source kind for whole-column scans and empty selections without rebuilding the profile.
pub(in crate::ops) fn cached_column_kind(
    path: &Path,
    column: &str,
) -> Result<Option<ColumnKind>, AppError> {
    let directory = path.parent().expect("project data has a case directory");
    let (schema, rows) = read_project_schema_and_row_count(path).map_err(AppError::from)?;
    let signature = Signature::read(path, rows, &schema)?;
    Ok(
        matching_profile(load_setting_bytes(directory, PROFILE_KEY)?, &signature)
            .filter(|profile| profile.inference_version == INFERENCE_VERSION)
            .and_then(|mut profile| {
                serde_json::from_value(profile.kinds.remove(column)?.into()).ok()
            }),
    )
}

pub(super) fn save_import_profile(
    project_dir: &Path,
    revision: [u8; 32],
    rows: usize,
    schema: &[String],
    kinds: HashMap<String, String>,
    widths: HashMap<String, usize>,
) -> Result<(), AppError> {
    let signature = Signature {
        revision,
        rows,
        schema: schema.to_vec(),
    };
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
    data: &mut ProjectData,
    job: &JobContext,
) -> Result<(ColumnProfile, ProjectAccess), AppError> {
    job.check_cancelled()?;
    let ProjectData {
        meta,
        schema,
        revision,
        db,
    } = data;
    let rows = meta.total_records;
    let signature = Signature {
        revision: revision.identity,
        rows,
        schema: schema.to_vec(),
    };
    let mut matching_widths = None;
    if let Some(profile) = matching_profile(load_setting_bytes_on(db, PROFILE_KEY)?, &signature)
        .filter(|profile| profile_matches_columns(meta, profile))
    {
        if profile.inference_version == INFERENCE_VERSION {
            revision.verify()?;
            return Ok((profile, ProjectAccess::check(db, revision)?));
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
    let mut reader =
        ProjectBatchReader::open(&revision.path, &projection).map_err(AppError::from)?;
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
    let access = cache_setting(db, PROFILE_KEY, &profile, revision)?;
    Ok((profile, access))
}
