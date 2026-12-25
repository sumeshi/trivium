//! Resolve an original row id inside the same ordered population as paging.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{error::AppError, jobs::JobContext, store::ProjectsStore};

use super::{ordered_rows, page::is_unconditional_page, target::QuerySpec};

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
    #[ts(type = "number")]
    pub annotation_revision: u64,
    #[serde(skip_serializing_if = "Uuid::is_nil")]
    #[ts(as = "Option<Uuid>", optional)]
    pub annotation_generation: Uuid,
    pub total_rows: usize,
    pub total_filtered_rows: usize,
}

pub fn locate_project_row(
    store: &ProjectsStore,
    payload: LocateRowPayload,
) -> Result<LocateRowResponse, AppError> {
    locate_project_row_with_job(store, payload, &JobContext::none())
}

/// Resolve a position and snapshot without materializing a page.
pub fn locate_project_row_with_job(
    store: &ProjectsStore,
    mut payload: LocateRowPayload,
    job: &JobContext,
) -> Result<LocateRowResponse, AppError> {
    job.check_cancelled()?;
    let crate::store::ProjectData {
        meta,
        revision,
        mut db,
        ..
    } = store.open_project_data(&payload.project_id)?;
    payload.spec.resolve_search_labels(&meta.columns)?;
    job.report_progress(0, Some(3), Some("Reading project metadata".into()));
    let total_rows = meta.total_records;
    if is_unconditional_page(&payload.spec) {
        job.check_cancelled()?;
        job.report_progress(3, Some(3), Some("Row location ready".into()));
        revision.verify()?;
        let version = crate::storage::annotation_state(&db)?.version;
        db.finish_read()?;
        return Ok(LocateRowResponse {
            position: (payload.row_index < total_rows).then_some(payload.row_index),
            result_token: None,
            annotation_revision: version.revision,
            annotation_generation: version.generation,
            total_rows,
            total_filtered_rows: total_rows,
        });
    }

    let read = db.read_annotations()?;
    let version = read.state.version;
    let (_, result) = ordered_rows(store, &meta, &revision, &payload.spec, &read, None, job)?;
    drop(read);
    db.finish_read()?;
    let ids = result.ids;

    job.check_cancelled()?;
    job.report_progress(2, Some(3), Some("Finding original row in result".into()));
    // Source-order results are already sorted by original ID. User-sorted
    // results keep the cancellable scan without retaining an inverse map.
    let sorted = payload
        .spec
        .sort_key
        .as_deref()
        .is_some_and(|key| !key.trim().is_empty());
    let position = if payload.row_index >= total_rows {
        None
    } else if let Some(order) = ids.explicit().filter(|_| sorted) {
        let mut position = None;
        for (chunk_index, chunk) in order.chunks(4096).enumerate() {
            job.check_cancelled()?;
            if let Some(index) = chunk.iter().position(|id| *id == payload.row_index) {
                position = Some(chunk_index * 4096 + index);
                break;
            }
        }
        position
    } else {
        ids.source_position(payload.row_index)
    };
    job.check_cancelled()?;
    job.report_progress(3, Some(3), Some("Row location ready".into()));
    revision.verify()?;
    Ok(LocateRowResponse {
        position,
        result_token: result.result_token,
        annotation_revision: version.revision,
        annotation_generation: version.generation,
        total_rows,
        total_filtered_rows: ids.len(),
    })
}
