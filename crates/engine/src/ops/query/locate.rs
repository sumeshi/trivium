//! Locate rows and bookmarks inside the same ordered population as paging.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    error::AppError, jobs::JobContext, project_io::read_project_row_count,
    storage::load_flag_snapshot, store::ProjectsStore,
};

use super::{
    page_read::is_unconditional_page, resolve_project_target, result_cache, target::QuerySpec,
};

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct LocateRowPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    /// Zero-based original row id, matching the table's one-based `#` minus 1.
    #[serde(rename = "rowIndex")]
    pub row_index: usize,
    #[serde(flatten)]
    pub spec: QuerySpec,
}

#[derive(Debug, Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct LocateRowResponse {
    /// Zero-based position inside the current filtered/sorted result, if any.
    pub position: Option<usize>,
    pub total_rows: usize,
    pub total_filtered_rows: usize,
}

#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct LocateBookmarkPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    /// Exclusive zero-based position in the current result. Omit to start at the beginning.
    #[serde(default, rename = "afterPosition")]
    pub after_position: Option<usize>,
    #[serde(flatten)]
    pub spec: QuerySpec,
}

#[derive(Debug, Serialize, PartialEq, Eq, ts_rs::TS)]
pub struct LocateBookmarkResponse {
    /// Next bookmarked position in the current result, wrapping at its end.
    pub position: Option<usize>,
    #[ts(type = "number")]
    pub annotation_revision: u64,
}

pub fn locate_project_row(
    store: &ProjectsStore,
    payload: LocateRowPayload,
) -> Result<LocateRowResponse, AppError> {
    locate_project_row_with_job(store, payload, &JobContext::none())
}

/// Lookup transfers only a position/counts, never page data or all resolved ids.
pub fn locate_project_row_with_job(
    store: &ProjectsStore,
    mut payload: LocateRowPayload,
    job: &JobContext,
) -> Result<LocateRowResponse, AppError> {
    job.check_cancelled()?;
    let meta = store
        .try_find(&payload.project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;
    payload.spec.resolve_search_labels(&meta.columns)?;
    let project_dir = store.project_dir(&meta.id);
    let parquet_path = project_dir.join("data.parquet");
    if !parquet_path.exists() {
        return Err(AppError::Message("Project data file missing.".into()));
    }

    job.report_progress(0, Some(3), Some("Reading project metadata".into()));
    let total_rows = read_project_row_count(&parquet_path).map_err(AppError::from)?;
    // The ordinary source-order view needs no schema scan or resolved-id vector.
    if is_unconditional_page(&payload.spec) {
        job.check_cancelled()?;
        job.report_progress(3, Some(3), Some("Row location ready".into()));
        return Ok(LocateRowResponse {
            position: (payload.row_index < total_rows).then_some(payload.row_index),
            total_rows,
            total_filtered_rows: total_rows,
        });
    }

    let annotation_token = if result_cache::spec_depends_on_annotations(&payload.spec) {
        Some(
            crate::storage::project_revision(&project_dir)
                .map_err(AppError::from)?
                .to_string(),
        )
    } else {
        None
    };
    let cache_key =
        result_cache::query_cache_key(meta.id, &payload.spec, &parquet_path, annotation_token);
    let ids = match cache_key
        .as_ref()
        .and_then(result_cache::cache_lookup_if_present)
    {
        Some(cached) => cached.ids,
        None => {
            let target = resolve_project_target(store, meta.id, &payload.spec, job)?;
            job.check_cancelled()?;
            target.ids
        }
    };

    job.check_cancelled()?;
    job.report_progress(2, Some(3), Some("Finding original row in result".into()));
    // Source-order results are already sorted by original ID. User-sorted
    // results keep the cancellable scan without retaining an inverse map.
    let mut position = None;
    if payload.row_index < total_rows {
        if payload
            .spec
            .sort_key
            .as_deref()
            .is_none_or(|key| key.trim().is_empty())
        {
            position = ids.binary_search(&payload.row_index).ok();
        } else {
            for (chunk_index, chunk) in ids.chunks(4096).enumerate() {
                job.check_cancelled()?;
                if let Some(index) = chunk.iter().position(|id| *id == payload.row_index) {
                    position = Some(chunk_index * 4096 + index);
                    break;
                }
            }
        }
    }
    job.check_cancelled()?;
    job.report_progress(3, Some(3), Some("Row location ready".into()));
    Ok(LocateRowResponse {
        position,
        total_rows,
        total_filtered_rows: ids.len(),
    })
}

pub fn locate_project_bookmark_with_job(
    store: &ProjectsStore,
    payload: LocateBookmarkPayload,
    job: &JobContext,
) -> Result<LocateBookmarkResponse, AppError> {
    job.check_cancelled()?;
    let LocateBookmarkPayload {
        project_id,
        after_position,
        spec,
    } = payload;
    job.report_progress(0, Some(3), Some("Finding bookmark".into()));
    job.check_cancelled()?;

    let (position, annotation_revision) = if is_unconditional_page(&spec) {
        // Positions are source IDs in this view. Inspect just its annotations.
        spec.validate_filter()?;
        store
            .try_find(&project_id)
            .map_err(AppError::from)?
            .ok_or_else(|| AppError::Message("Project not found.".into()))?;
        let path = store.project_dir(&project_id).join("data.parquet");
        let total_rows = read_project_row_count(&path).map_err(AppError::from)?;
        let (flags, revision) =
            load_flag_snapshot(&store.database_path(&project_id)).map_err(AppError::from)?;
        let mut best = None;
        for (index, (row_id, entry)) in flags.into_iter().enumerate() {
            if index % 4096 == 0 {
                job.check_cancelled()?;
            }
            if entry.bookmarked && row_id < total_rows {
                // Later bookmarks precede wrapped candidates.
                let candidate = (after_position.is_some_and(|after| row_id <= after), row_id);
                best = Some(best.map_or(candidate, |previous| candidate.min(previous)));
            }
        }
        (best.map(|(_, row_id)| row_id), revision)
    } else {
        let target = resolve_project_target(store, project_id, &spec, job)?;
        let start = after_position
            .map_or(0, |after| after.saturating_add(1))
            .min(target.ids.len());
        let positions = (start..target.ids.len()).chain(0..start);
        let mut position = None;
        for (index, candidate) in positions.enumerate() {
            if index % 4096 == 0 {
                job.check_cancelled()?;
            }
            if target
                .flags
                .get(&target.ids[candidate])
                .is_some_and(|entry| entry.bookmarked)
            {
                position = Some(candidate);
                break;
            }
        }
        (position, target.annotation_revision)
    };
    job.check_cancelled()?;
    job.report_progress(3, Some(3), Some("Bookmark lookup ready".into()));
    Ok(LocateBookmarkResponse {
        position,
        annotation_revision,
    })
}
