use std::collections::HashMap;
#[cfg(feature = "test-support")]
use std::sync::Arc;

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
    target::QuerySpec,
};
use crate::{
    error::AppError,
    jobs::JobContext,
    models::{FlagEntry, ProjectMeta},
    ops::row_set::RowSet,
    source_identity::DataRevision,
    storage::{self, AnnotationVersion},
    store::ProjectsStore,
};

#[cfg(test)]
mod tests;

/// An operation-scoped snapshot. Only IDs/counts enter the bounded result
/// cache; full annotation snapshots live only as long as the caller needs them.
#[cfg(feature = "test-support")]
pub struct ResolvedProjectTarget {
    pub ids: Arc<Vec<usize>>,
    pub annotated_total: usize,
    pub annotated_filtered: usize,
    pub flags: Arc<HashMap<usize, FlagEntry>>,
    pub annotation_version: AnnotationVersion,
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
    let crate::store::ProjectData { meta, revision, .. } = store.open_project_data(&project_id)?;
    job.check_cancelled()?;
    let mut spec = spec.clone();
    spec.resolve_search_labels(&meta.columns)?;
    let columns = meta.column_ids();
    job.check_cancelled()?;
    let (flags, version) = storage::load_flag_snapshot(&store.database_path(&meta.id))?;
    let total_rows = meta.total_records;
    let flags = Arc::new(flags);
    let annotated_total = super::target::count_flagged_rows(&flags, total_rows);
    let (key, result) = resolve_population(
        store,
        &meta,
        &spec,
        &columns,
        QueryScope {
            revision: &revision,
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
    revision.verify()?;
    Ok(ResolvedProjectTarget {
        ids: result.ids.into_ids(),
        annotated_total,
        annotated_filtered,
        flags,
        annotation_version: version,
    })
}

pub(in crate::ops) struct QueryScope<'a> {
    pub revision: &'a DataRevision,
    pub annotations: Option<(&'a HashMap<usize, FlagEntry>, AnnotationVersion)>,
    pub within: Option<&'a CachedResult>,
}

pub(in crate::ops) struct OrderedRows {
    pub result: CachedResult,
    pub version: AnnotationVersion,
}

/// A literal search can narrow the population before the user's filters run.
pub(in crate::ops) fn ordered_rows(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    revision: &DataRevision,
    spec: &QuerySpec,
    tx: &rusqlite::Transaction<'_>,
    within: Option<&CachedResult>,
    job: &JobContext,
) -> Result<OrderedRows, AppError> {
    job.check_cancelled()?;
    let version = storage::annotation_state(tx)?.version;
    let flags = if result_cache::spec_depends_on_annotations(spec) {
        let key = population_key(revision, meta, spec, Some(version), within);
        if let Some(result) = key.as_ref().and_then(result_cache::cache_lookup_if_present) {
            return Ok(OrderedRows { result, version });
        }
        Some(crate::ops::analysis_data::scoped_annotations(
            tx,
            meta.total_records,
            within.map(|result| &result.ids),
            spec.filters.annotation_fields(),
            job,
        )?)
    } else {
        None
    };
    let scope = QueryScope {
        revision,
        annotations: flags.as_ref().map(|flags| (flags, version)),
        within,
    };
    let columns = meta.column_ids();
    let (_, result) = resolve_population(store, meta, spec, &columns, scope, job)?;
    Ok(OrderedRows { result, version })
}

fn population_key(
    revision: &DataRevision,
    meta: &ProjectMeta,
    spec: &QuerySpec,
    version: Option<AnnotationVersion>,
    within: Option<&CachedResult>,
) -> Option<result_cache::QueryCacheKey> {
    result_cache::query_cache_key(
        meta.id,
        spec,
        revision,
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
            CachedResult::new(RowSet::all(meta.total_records), 0, None),
        ));
    }
    let token = scope
        .annotations
        .filter(|_| result_cache::spec_depends_on_annotations(spec))
        .map(|(_, version)| version);
    let key = population_key(scope.revision, meta, spec, token, scope.within);
    let result = resolve_ordered(
        store,
        meta,
        QueryPlan::Table(spec, key.as_ref()),
        columns,
        scope,
        job,
    )?;
    Ok((key, result))
}

pub(in crate::ops) enum QueryPlan<'a> {
    Table(&'a QuerySpec, Option<&'a result_cache::QueryCacheKey>),
    LogValue(&'a str),
}

pub(in crate::ops) fn resolve_ordered(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    plan: QueryPlan<'_>,
    columns: &[String],
    scope: QueryScope<'_>,
    job: &JobContext,
) -> Result<CachedResult, AppError> {
    let plain;
    let log_key;
    let (spec, key, value) = match plan {
        QueryPlan::Table(spec, key) => (spec, key, None),
        QueryPlan::LogValue(literal) => {
            plain = QuerySpec::default();
            // A table Contains rule searches rendered cells, including JSON syntax.
            log_key =
                result_cache::analysis_cache_key(meta, scope.revision, &("log-value", literal));
            (&plain, log_key.as_ref(), Some(literal))
        }
    };
    let project_id = meta.id;
    let total_rows = meta.total_records;
    let empty = HashMap::new();
    let flags = scope.annotations.map_or(&empty, |(flags, _)| flags);
    let version = scope.annotations.map(|(_, version)| version);
    debug_assert!(scope.annotations.is_some() || !result_cache::spec_depends_on_annotations(spec));
    singleflight::resolve_once(key.cloned(), job, || {
        let mut prepared = if let Some(literal) = value {
            PreparedQuery::log_value(columns, literal)
        } else {
            PreparedQuery::prepare(
                columns,
                spec.filters.search_columns.as_deref(),
                spec.filters.search.as_deref(),
                spec.filters.condition.as_ref(),
            )?
        };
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
        let refinement = key.and_then(|key| result_cache::cache_refinement(key, total_rows));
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
            &scope.revision.path,
            total_rows,
            &projection,
            spec,
            &prepared,
            flags,
            candidates
                .as_ref()
                .or_else(|| scope.within.map(|base| &base.ids)),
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
        // Saved datetime formats can change condition matches and sort order.
        // Hash IDs once per resolved result so unrelated edits remain harmless.
        let token = if value.is_some()
            || scope.within.is_some()
            || membership.is_some()
            || spec.filters.condition.is_some()
            || spec.sort_key.as_deref().is_some_and(|key| !key.is_empty())
        {
            let mut hash = Sha256::new();
            hash.update(project_id.as_bytes());
            hash.update(scope.revision.identity);
            Some(hash_row_ids(hash, &filtered, job)?)
        } else {
            None
        };
        let rows = RowSet::matches(filtered, total_rows, job)?;
        let mut result = CachedResult::new(rows, annotated_filtered, version);
        result.membership = membership;
        result.result_token = token;
        Ok(result)
    })
}
