use std::{collections::HashMap, sync::Arc};

use sha2::{Digest, Sha256};
#[cfg(feature = "test-support")]
use uuid::Uuid;

use super::{
    labels::unknown_sort_column,
    page::{is_unconditional_page, FlagFilterMask},
    result_cache::{self, CachedResult},
    search::PreparedQuery,
    singleflight,
    sort::BatchSort,
    stream::resolve_batches,
    target::{count_flagged_rows, QuerySpec},
};
use crate::{
    error::AppError,
    jobs::JobContext,
    models::{FlagEntry, ProjectMeta},
    storage::{self, AnnotationVersion},
    store::ProjectsStore,
};

#[cfg(test)]
mod tests;

/// An operation-scoped snapshot. Only IDs/counts enter the bounded result
/// cache; full annotation snapshots live only as long as the caller needs them.
pub struct ResolvedProjectTarget {
    pub ids: Arc<Vec<usize>>,
    pub annotated_total: usize,
    pub annotated_filtered: usize,
    pub flags: Arc<HashMap<usize, FlagEntry>>,
    pub annotation_version: AnnotationVersion,
    pub(crate) result_token: Option<String>,
}

pub(in crate::ops) fn hash_row_ids(
    mut hash: Sha256,
    ids: &[usize],
    job: &JobContext,
) -> Result<String, AppError> {
    for (position, &id) in ids.iter().enumerate() {
        if position.is_multiple_of(4096) {
            job.check_cancelled()?;
        }
        hash.update((id as u64).to_le_bytes());
    }
    Ok(format!("{:x}", hash.finalize()))
}

#[cfg(feature = "test-support")]
pub fn resolve_project_target(
    store: &ProjectsStore,
    project_id: Uuid,
    spec: &QuerySpec,
    job: &JobContext,
) -> Result<ResolvedProjectTarget, AppError> {
    job.check_cancelled()?;
    let (meta, _) = store.project_data(&project_id)?;
    job.check_cancelled()?;
    let mut spec = spec.clone();
    spec.resolve_search_labels(&meta.columns)?;
    let columns = meta.column_ids();
    job.check_cancelled()?;
    let snapshot =
        storage::load_flag_snapshot(&store.database_path(&meta.id)).map_err(AppError::from)?;
    resolve_project_target_with_metadata(store, &meta, &spec, &columns, snapshot, job)
}

/// Reuse the caller's validated columns, row count, resolved search labels and annotation snapshot.
pub(super) fn resolve_project_target_with_metadata(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    columns: &[String],
    snapshot: (HashMap<usize, FlagEntry>, AnnotationVersion),
    job: &JobContext,
) -> Result<ResolvedProjectTarget, AppError> {
    job.check_cancelled()?;
    let total_rows = meta.total_records;
    let (flags, version) = snapshot;
    let flags = Arc::new(flags);
    let annotated_total = count_flagged_rows(&flags, total_rows);
    let (key, result) = resolve_population(
        store,
        meta,
        spec,
        columns,
        QueryScope {
            annotations: Some((&flags, version)),
            within: None,
        },
        job,
    )?;
    let annotated_filtered =
        result.filtered_flag_count(key.as_ref(), version, total_rows, annotated_total, || {
            Ok(result
                .ids
                .iter()
                .filter(|index| flags.get(index).is_some_and(FlagEntry::is_flagged))
                .count())
        })?;
    Ok(ResolvedProjectTarget {
        ids: result.ids,
        result_token: result.result_token,
        annotated_total,
        annotated_filtered,
        flags,
        annotation_version: version,
    })
}

#[derive(Default)]
pub(in crate::ops) struct QueryScope<'a> {
    pub annotations: Option<(&'a HashMap<usize, FlagEntry>, AnnotationVersion)>,
    pub within: Option<&'a CachedResult>,
}

pub(in crate::ops) struct OrderedRows {
    pub result: CachedResult,
    pub version: AnnotationVersion,
    pub flags: Option<HashMap<usize, FlagEntry>>,
}

/// A literal search can narrow the population before the user's filters run.
pub(in crate::ops) fn ordered_rows(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    mut db: rusqlite::Connection,
    within: Option<&CachedResult>,
    job: &JobContext,
) -> Result<OrderedRows, AppError> {
    job.check_cancelled()?;
    let tx = db.transaction().map_err(anyhow::Error::from)?;
    let version = storage::annotation_state(&tx)?.version;
    let flags = if result_cache::spec_depends_on_annotations(spec) {
        let key = population_key(store, meta, spec, Some(version), within);
        if let Some(result) = key.as_ref().and_then(result_cache::cache_lookup_if_present) {
            return Ok(OrderedRows {
                result,
                version,
                flags: None,
            });
        }
        Some(crate::ops::analysis_data::scoped_annotations(
            &tx,
            meta.total_records,
            within.map(|result| result.ids.as_slice()),
            job,
        )?)
    } else {
        None
    };
    drop(tx);
    drop(db);
    let scope = QueryScope {
        annotations: flags.as_ref().map(|flags| (flags, version)),
        within,
    };
    let columns = meta.column_ids();
    let (_, result) = resolve_population(store, meta, spec, &columns, scope, job)?;
    Ok(OrderedRows {
        result,
        version,
        flags,
    })
}

fn population_key(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    version: Option<AnnotationVersion>,
    within: Option<&CachedResult>,
) -> Option<result_cache::QueryCacheKey> {
    let path = store.project_dir(&meta.id).join("data.parquet");
    result_cache::query_cache_key(
        meta.id,
        spec,
        &path,
        meta.datetime_formats.as_ref(),
        version,
    )?
    .for_scope(within)
}

pub(in crate::ops) fn resolve_population(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    columns: &[String],
    scope: QueryScope<'_>,
    job: &JobContext,
) -> Result<(Option<result_cache::QueryCacheKey>, CachedResult), AppError> {
    job.check_cancelled()?;
    if is_unconditional_page(spec) {
        if let Some(base) = scope.within {
            return Ok((None, base.clone()));
        }
        return Ok((
            None,
            CachedResult::new((0..meta.total_records).collect(), 0, None),
        ));
    }
    let token = scope
        .annotations
        .filter(|_| result_cache::spec_depends_on_annotations(spec))
        .map(|(_, version)| version);
    let key = population_key(store, meta, spec, token, scope.within);
    let result = resolve_ordered(store, meta, spec, columns, key.clone(), scope, job)?;
    Ok((key, result))
}

pub(super) fn resolve_ordered(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    columns: &[String],
    key: Option<result_cache::QueryCacheKey>,
    scope: QueryScope<'_>,
    job: &JobContext,
) -> Result<CachedResult, AppError> {
    let project_id = meta.id;
    let total_rows = meta.total_records;
    let path = store.project_dir(&project_id).join("data.parquet");
    let empty = HashMap::new();
    let flags = scope.annotations.map_or(&empty, |(flags, _)| flags);
    let version = scope.annotations.map(|(_, version)| version);
    debug_assert!(scope.annotations.is_some() || !result_cache::spec_depends_on_annotations(spec));
    singleflight::resolve_once(key.clone(), job, || {
        let mut prepared = PreparedQuery::prepare(
            columns,
            spec.filters.search_columns.as_deref(),
            spec.filters.search.as_deref(),
            spec.filters.condition.as_ref(),
        )?;
        // Refinement can remove predicates that still govern the final result.
        let membership = if result_cache::spec_depends_on_annotations(spec) {
            Some(result_cache::Membership {
                flags: FlagFilterMask::parse(spec.filters.flag_filter.as_deref())?,
                bookmarks: spec.filters.bookmarked_only == Some(true),
                tags: prepared.tag_predicates(),
                source_order: scope.within.is_none()
                    && spec.sort_key.as_deref().is_none_or(str::is_empty),
            })
        } else {
            None
        };
        // Validate the complete new query before reusing a narrower cached
        // population. Even an empty cached result must not hide invalid rules.
        let refinement = key
            .as_ref()
            .and_then(|key| result_cache::cache_refinement(key, total_rows));
        let candidates = match refinement {
            Some(refinement)
                if prepared.refine(
                    columns,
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
        prepared.configure_project_formats(meta, columns)?;
        let mut projection = prepared.projection();
        let sort = if let Some(sort_key) = spec
            .sort_key
            .as_deref()
            .filter(|key| candidates.is_none() && !key.trim().is_empty())
        {
            let key = columns
                .iter()
                .find(|column| column.eq_ignore_ascii_case(sort_key))
                .ok_or_else(|| unknown_sort_column(sort_key))?;
            if !projection.contains(key) {
                projection.push(key.clone());
            }
            Some(BatchSort::new(key, meta.datetime_format(key)?))
        } else {
            None
        };
        job.report_progress(1, Some(3), Some("Evaluating query".into()));
        #[cfg(feature = "test-support")]
        crate::project_io::record_column_read_projection(&projection);
        let (filtered, annotated_filtered) = resolve_batches(
            &path,
            total_rows,
            &projection,
            spec,
            &prepared,
            flags,
            candidates
                .as_ref()
                .or_else(|| scope.within.map(|base| &base.ids))
                .map(|ids| ids.as_slice()),
            sort,
            job,
        )?;
        job.check_cancelled()?;
        if store
            .try_find(&project_id)
            .map_err(AppError::from)?
            .is_none()
        {
            return Err(AppError::NotFound("Project not found.".into()));
        }
        let mut result = CachedResult::new(filtered, annotated_filtered, version);
        result.membership = membership;
        // Saved datetime formats can change condition matches and sort order.
        // Hash IDs once per resolved result so unrelated edits remain harmless.
        if scope.within.is_some()
            || result.membership.is_some()
            || spec.filters.condition.is_some()
            || spec.sort_key.as_deref().is_some_and(|key| !key.is_empty())
        {
            let mut hash = Sha256::new();
            hash.update(project_id.as_bytes());
            result.result_token = Some(hash_row_ids(hash, &result.ids, job)?);
        }
        Ok(result)
    })
}
