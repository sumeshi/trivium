use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::ProjectRow;
use crate::store::ProjectsStore;

use super::rows::{query_project_rows_with_job, QueryRowsPayload, QuerySpec};

#[derive(Debug, Deserialize)]
pub struct CrossSearchPayload {
    #[serde(rename = "projectIds")]
    pub project_ids: Vec<Uuid>,
    #[serde(flatten)]
    pub spec: QuerySpec,
    #[serde(default)]
    pub offset: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct CrossSearchHit {
    pub project_id: Uuid,
    pub total_filtered_rows: usize,
    pub rows: Vec<ProjectRow>,
}

/// Runs one query against each project. Hit counts match `query_project_rows`.
pub fn search_projects(
    store: &ProjectsStore,
    payload: CrossSearchPayload,
) -> Result<Vec<CrossSearchHit>, AppError> {
    search_projects_with_job(store, payload, &JobContext::none())
}

pub fn search_projects_with_job(
    store: &ProjectsStore,
    payload: CrossSearchPayload,
    job: &JobContext,
) -> Result<Vec<CrossSearchHit>, AppError> {
    job.check_cancelled()?;
    let mut hits = Vec::with_capacity(payload.project_ids.len());
    for project_id in payload.project_ids {
        job.check_cancelled()?;
        let response = query_project_rows_with_job(
            store,
            QueryRowsPayload {
                project_id,
                spec: payload.spec.clone(),
                offset: payload.offset,
                limit: payload.limit,
            },
            job,
        )?;
        hits.push(CrossSearchHit {
            project_id,
            total_filtered_rows: response.total_filtered_rows,
            rows: response.rows,
        });
    }
    Ok(hits)
}
