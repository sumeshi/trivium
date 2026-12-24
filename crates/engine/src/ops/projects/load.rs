use std::collections::HashMap;

use uuid::Uuid;

use crate::{
    error::AppError,
    ioc::load_ioc_entries,
    jobs::JobContext,
    models::{LoadProjectResponse, ProjectSummary},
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
    Ok(effective_kinds(
        &meta,
        load_profile(&dir, &meta, &schema, job)?.kinds,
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
    let profile = load_profile(&dir, &meta, &schema, job)?;
    job.check_cancelled()?;
    let (iocs, ioc_error) = match load_ioc_entries(&dir) {
        Ok(iocs) => (iocs, None),
        Err(error) => {
            eprintln!(
                "[projects] failed to load saved IOC rules for {}: {error}",
                meta.id
            );
            (
                Vec::new(),
                Some(
                    "Saved IOC rules could not be loaded. Import or save new rules to replace them."
                        .into(),
                ),
            )
        }
    };
    job.check_cancelled()?;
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
