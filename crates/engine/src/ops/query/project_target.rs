use std::{collections::HashMap, sync::Arc};

use polars::prelude::DataFrame;
use uuid::Uuid;

use super::{
    labels::unknown_sort_column,
    page::is_unrestricted_flag_filter,
    page_read::is_unconditional_page,
    result_cache::{self, CachedResult},
    search::PreparedQuery,
    singleflight,
    stream::{candidate_mask, resolve_source_order},
    target::{count_flagged_rows, record_resolution, resolve_target_prepared, QuerySpec},
};
use crate::{
    error::AppError,
    jobs::JobContext,
    models::{FlagEntry, ProjectMeta},
    project_io::{
        is_internal_column, read_project_columns_with_job, read_project_schema_and_row_count,
        record_column_read_projection,
    },
    storage::load_flag_snapshot,
    store::ProjectsStore,
};

#[cfg(test)]
mod tests;

/// An operation-scoped snapshot. Only IDs/counts enter the bounded result
/// cache; full annotation snapshots live only as long as the caller needs them.
pub struct ResolvedProjectTarget {
    pub total_rows: usize,
    pub columns: Vec<String>,
    pub ids: Arc<Vec<usize>>,
    pub annotated_total: usize,
    pub annotated_filtered: usize,
    pub flags: Arc<HashMap<usize, FlagEntry>>,
    pub annotation_revision: u64,
}

pub fn resolve_project_target(
    store: &ProjectsStore,
    project_id: Uuid,
    spec: &QuerySpec,
    job: &JobContext,
) -> Result<ResolvedProjectTarget, AppError> {
    resolve_project_target_and_meta(store, project_id, spec, job).map(|(_, target)| target)
}

pub(in crate::ops) fn resolve_project_target_and_meta(
    store: &ProjectsStore,
    project_id: Uuid,
    spec: &QuerySpec,
    job: &JobContext,
) -> Result<(ProjectMeta, ResolvedProjectTarget), AppError> {
    job.check_cancelled()?;
    let meta = store
        .try_find(&project_id)
        .map_err(AppError::from)?
        .ok_or_else(|| AppError::Message("Project not found.".into()))?;
    job.check_cancelled()?;
    let mut spec = spec.clone();
    spec.resolve_search_labels(&meta.columns)?;
    let target = resolve_project_target_with_resolved_labels(store, &meta, &spec, job)?;
    Ok((meta, target))
}

/// Resolve a search whose original input was checked before replacing its labels.
pub(super) fn resolve_project_target_with_resolved_labels(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    job: &JobContext,
) -> Result<ResolvedProjectTarget, AppError> {
    let path = store.project_dir(&meta.id).join("data.parquet");
    if !path.exists() {
        return Err(AppError::Message("Project data file missing.".into()));
    }
    let (schema, total_rows) = read_project_schema_and_row_count(&path).map_err(AppError::from)?;
    let columns: Vec<String> = schema
        .iter()
        .filter(|name| !is_internal_column(name))
        .cloned()
        .collect();
    job.check_cancelled()?;
    let snapshot = load_flag_snapshot(&store.database_path(&meta.id)).map_err(AppError::from)?;
    resolve_project_target_with_metadata(store, meta, spec, columns, total_rows, snapshot, job)
}

/// Reuse the caller's validated columns, row count, resolved search labels and annotation snapshot.
pub(super) fn resolve_project_target_with_metadata(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    columns: Vec<String>,
    total_rows: usize,
    snapshot: (HashMap<usize, FlagEntry>, u64),
    job: &JobContext,
) -> Result<ResolvedProjectTarget, AppError> {
    job.check_cancelled()?;
    let project_id = meta.id;
    let path = store.project_dir(&project_id).join("data.parquet");
    let (flags, revision) = snapshot;
    let flags = Arc::new(flags);
    let annotated_total = count_flagged_rows(&flags, total_rows);
    if is_unconditional_page(spec) {
        job.check_cancelled()?;
        return Ok(ResolvedProjectTarget {
            total_rows,
            columns,
            ids: Arc::new((0..total_rows).collect()),
            annotated_total,
            annotated_filtered: annotated_total,
            flags,
            annotation_revision: revision,
        });
    }
    let token = result_cache::spec_depends_on_annotations(spec).then(|| revision.to_string());
    let key = result_cache::query_cache_key(
        project_id,
        spec,
        &path,
        meta.datetime_formats.as_ref(),
        token,
    );
    let result = singleflight::resolve_once(key.clone(), job, || {
        let mut prepared = PreparedQuery::prepare(
            &columns,
            spec.filters.search_columns.as_deref(),
            spec.filters.search.as_deref(),
            spec.filters.condition.as_ref(),
        )?;
        // Validate the complete new query before reusing a narrower cached
        // population. Even an empty cached result must not hide invalid rules.
        let refinement = key
            .as_ref()
            .and_then(|key| result_cache::cache_refinement(key, total_rows));
        let candidates = match refinement {
            Some(refinement)
                if prepared.refine(
                    &columns,
                    spec.filters.search_columns.as_deref(),
                    refinement.search_prefix,
                    refinement.condition_prefix,
                    refinement.search_terms,
                    refinement.condition_terms,
                )? =>
            {
                Some(refinement.ids)
            }
            _ => None,
        };
        let candidates = candidates.as_deref();
        prepared.configure_project_formats(meta, &columns)?;
        let mut projection = prepared.projection();
        job.report_progress(1, Some(3), Some("Evaluating query".into()));
        let (filtered, annotated_filtered) = if candidates.is_some_and(Vec::is_empty) {
            record_resolution();
            (Vec::new(), 0)
        } else if let Some(sort_key) = spec
            .sort_key
            .as_deref()
            .filter(|key| !key.trim().is_empty())
        {
            // Validate the physical schema as well as metadata. Only a fresh
            // sort needs to project the sort key: refinement keeps cached order.
            let key = columns
                .iter()
                .find(|column| column.eq_ignore_ascii_case(sort_key))
                .ok_or_else(|| unknown_sort_column(sort_key))?;
            if candidates.is_none() && !projection.contains(key) {
                projection.push(key.clone());
            }
            let datetime_format = if candidates.is_none() {
                meta.datetime_format(key)?
            } else {
                None
            };
            let frame = if projection.is_empty() {
                record_column_read_projection(&projection);
                DataFrame::empty_with_height(total_rows)
            } else {
                read_project_columns_with_job(&path, &projection, job).map_err(AppError::from)?
            };
            let ordered_candidates =
                candidates.map(|rows| (rows.as_slice(), candidate_mask(rows, 0, total_rows)));
            resolve_target_prepared(
                &frame,
                spec,
                &flags,
                &prepared,
                ordered_candidates,
                datetime_format.as_ref(),
                job,
            )?
        } else {
            record_column_read_projection(&projection);
            resolve_source_order(
                &path,
                total_rows,
                &projection,
                spec,
                &prepared,
                &flags,
                candidates
                    .filter(|ids| ids.len() < total_rows)
                    .map(Vec::as_slice),
                job,
            )?
        };
        job.check_cancelled()?;
        if store
            .try_find(&project_id)
            .map_err(AppError::from)?
            .is_none()
        {
            return Err(AppError::Message("Project not found.".into()));
        }
        Ok(CachedResult::new(filtered, annotated_filtered, revision))
    })?;
    let annotated_filtered = if result.ids.len() == total_rows
        && is_unrestricted_flag_filter(spec.filters.flag_filter.as_deref())
    {
        annotated_total
    } else if result.annotation_revision == revision {
        result.annotated_filtered
    } else {
        result
            .ids
            .iter()
            .filter(|index| flags.get(index).is_some_and(FlagEntry::is_flagged))
            .count()
    };
    if result.annotation_revision != revision {
        if let Some(key) = key.as_ref() {
            result_cache::cache_refresh_filtered_count(key, revision, annotated_filtered);
        }
    }
    Ok(ResolvedProjectTarget {
        total_rows,
        columns,
        ids: result.ids,
        annotated_total,
        annotated_filtered,
        flags,
        annotation_revision: revision,
    })
}
