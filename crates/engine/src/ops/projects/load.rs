use std::collections::HashMap;

use uuid::Uuid;

use crate::{
    error::AppError,
    ioc::load_ioc_entries,
    jobs::JobContext,
    models::{LoadProjectResponse, ProjectSummary},
    project_io::ProjectColumns,
    store::ProjectsStore,
};

use super::{profile::load_profile, ProjectRequest};

/// Loads case metadata and its cached column profile.
pub fn load_project(
    store: &ProjectsStore,
    request: ProjectRequest,
) -> Result<LoadProjectResponse, AppError> {
    load_project_with_job(store, request, &JobContext::none())
}

pub fn load_column_kinds_with_job(
    store: &ProjectsStore,
    project_id: Uuid,
    job: &JobContext,
) -> Result<HashMap<String, String>, AppError> {
    job.check_cancelled()?;
    let (meta, schema) = store.project_data(&project_id)?;
    let dir = store.project_dir(&meta.id);
    let rows = meta.total_records;
    let columns = ProjectColumns::from_meta(&meta);
    Ok(effective_kinds(
        &meta,
        load_profile(&dir, rows, &schema, &columns, job)?.kinds,
    ))
}

pub fn load_project_with_job(
    store: &ProjectsStore,
    request: ProjectRequest,
    job: &JobContext,
) -> Result<LoadProjectResponse, AppError> {
    job.check_cancelled()?;
    let (meta, schema, db) = store.open_project_data(&request.project_id)?;
    crate::storage::annotation_state(&db)?;
    drop(db);
    let dir = store.project_dir(&meta.id);
    let rows = meta.total_records;
    let columns = ProjectColumns::from_meta(&meta);
    let profile = load_profile(&dir, rows, &schema, &columns, job)?;
    job.check_cancelled()?;
    let iocs = load_ioc_entries(&dir).map_err(AppError::from)?;
    job.check_cancelled()?;
    let annotations = crate::annotation_columns::annotation_sources(&meta);
    Ok(LoadProjectResponse {
        project: ProjectSummary { meta: meta.clone() },
        columns: columns.ids(),
        columns_meta: columns.columns().to_vec(),
        annotation_source_columns: annotations.known,
        possible_annotation_columns: annotations.possible,
        json_parents: meta
            .json_parents()
            .into_iter()
            .map(|parent| {
                (
                    parent.id,
                    if parent.partial {
                        Vec::new()
                    } else {
                        parent.children
                    },
                )
            })
            .collect(),
        column_max_chars: profile.widths,
        column_kinds: effective_kinds(&meta, profile.kinds),
        iocs,
    })
}

pub(super) fn effective_kinds(
    meta: &crate::models::ProjectMeta,
    mut kinds: HashMap<String, String>,
) -> HashMap<String, String> {
    if let Some(formats) = &meta.datetime_formats {
        for column in formats.keys() {
            if let Some(kind) = kinds.get_mut(column) {
                *kind = "datetime".into();
            }
        }
    }
    kinds
}
