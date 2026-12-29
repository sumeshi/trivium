use std::collections::HashMap;

use uuid::Uuid;

use crate::{
    error::AppError,
    ioc::read_ioc_rules,
    jobs::JobContext,
    models::{LoadProjectResponse, LogColumn, LogSchema, ProjectSummary},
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

pub fn load_log_schema_with_job(
    store: &ProjectsStore,
    project_id: Uuid,
    job: &JobContext,
) -> Result<LogSchema, AppError> {
    job.check_cancelled()?;
    let mut data = store.open_project_data(&project_id)?;
    let (profile, _) = load_profile(&mut data, job)?;
    data.db.finish_read()?;
    Ok(LogSchema {
        column_kinds: effective_kinds(&data.meta, profile.kinds),
        columns: data
            .meta
            .columns
            .into_iter()
            .map(|column| LogColumn {
                id: column.id,
                label: column.label,
            })
            .collect(),
    })
}

pub fn load_project_with_job(
    store: &ProjectsStore,
    request: ProjectRequest,
    job: &JobContext,
) -> Result<LoadProjectResponse, AppError> {
    job.check_cancelled()?;
    let mut data = store.open_project_data(&request.project_id)?;
    crate::storage::annotation_state(&data.db)?;
    let (profile, access) = load_profile(&mut data, job)?;
    job.check_cancelled()?;
    let meta = data.meta;
    let (iocs, ioc_error) = read_ioc_rules(&store.project_dir(&meta.id))?;
    job.check_cancelled()?;
    data.db.finish_read()?;
    let annotations = crate::annotation_columns::annotation_sources(&meta);
    let inferred_column_kinds = meta
        .datetime_formats
        .iter()
        .flat_map(|formats| formats.keys())
        .filter_map(|id| {
            let kind = profile.kinds.get(id)?;
            (kind != "datetime").then(|| (id.clone(), kind.clone()))
        })
        .collect();
    Ok(LoadProjectResponse {
        read_only: access == crate::storage::ProjectAccess::ReadOnly,
        columns: meta.column_ids(),
        annotation_source_columns: annotations.known,
        possible_annotation_columns: annotations.possible,
        column_max_chars: profile.widths,
        column_kinds: effective_kinds(&meta, profile.kinds),
        inferred_column_kinds,
        project: ProjectSummary { meta },
        iocs,
        ioc_error,
    })
}

fn effective_kinds(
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
