//! Resolve an original row id inside the same ordered population as paging.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{error::AppError, jobs::JobContext, store::ProjectsStore};

use super::{
    page::is_unconditional_page, project_target::resolve_project_target_with_resolved_labels,
    result_cache, target::QuerySpec,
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
    /// Same ordered result identifier as the corresponding page.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub result_token: Option<String>,
    pub total_rows: usize,
    pub total_filtered_rows: usize,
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
    let (meta, _) = store.project_data(&payload.project_id)?;
    payload.spec.resolve_search_labels(&meta.columns)?;
    let project_dir = store.project_dir(&meta.id);
    let parquet_path = project_dir.join("data.parquet");
    job.report_progress(0, Some(3), Some("Reading project metadata".into()));
    let total_rows = meta.total_records;
    if is_unconditional_page(&payload.spec) {
        job.check_cancelled()?;
        job.report_progress(3, Some(3), Some("Row location ready".into()));
        return Ok(LocateRowResponse {
            position: (payload.row_index < total_rows).then_some(payload.row_index),
            result_token: None,
            total_rows,
            total_filtered_rows: total_rows,
        });
    }

    let annotation_token = if result_cache::spec_depends_on_annotations(&payload.spec) {
        Some(crate::storage::annotation_version(&project_dir).map_err(AppError::from)?)
    } else {
        None
    };
    let cache_key = result_cache::query_cache_key(
        meta.id,
        &payload.spec,
        &parquet_path,
        meta.datetime_formats.as_ref(),
        annotation_token,
    );
    let (ids, result_token) = match cache_key
        .as_ref()
        .and_then(result_cache::cache_lookup_if_present)
    {
        Some(cached) => (cached.ids, cached.result_token),
        None if annotation_token.is_none() => {
            let columns: Vec<_> = meta.columns.iter().map(|col| col.id.clone()).collect();
            let result = super::project_target::resolve_ordered(
                store,
                &meta,
                &payload.spec,
                &columns,
                cache_key,
                super::QueryScope::default(),
                job,
            )?;
            (result.ids, result.result_token)
        }
        None => {
            let target =
                resolve_project_target_with_resolved_labels(store, &meta, &payload.spec, job)?;
            job.check_cancelled()?;
            (target.ids, target.result_token)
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
        result_token,
        total_rows,
        total_filtered_rows: ids.len(),
    })
}
