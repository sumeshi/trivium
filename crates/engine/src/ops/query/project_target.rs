use std::collections::HashMap;
#[cfg(feature = "test-support")]
use std::sync::Arc;

use sha2::{Digest, Sha256};
#[cfg(feature = "test-support")]
use uuid::Uuid;

use super::{
    labels::unknown_sort_column,
    page::is_unconditional_page,
    result_cache::{self, CachedResult},
    search::PreparedQuery,
    singleflight,
    sort::BatchSort,
    stream::resolve_batches,
    target::{QuerySpec, RowMatcher},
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
    ids: impl Iterator<Item = usize>,
    job: &JobContext,
) -> Result<String, AppError> {
    for (position, id) in ids.enumerate() {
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
    job.check_cancelled()?;
    let (flags, version) = storage::load_flag_snapshot(&store.database_path(&meta.id))?;
    let total_rows = meta.total_records;
    let flags = Arc::new(flags);
    let annotated_total = super::target::count_flagged_rows(&flags, total_rows);
    let (key, mut result) = resolve_population(
        store,
        &meta,
        &spec,
        QueryScope {
            revision: &revision,
            annotations: Some((&flags, version)),
            within: None,
        },
        job,
    )?;
    let annotated_filtered = result.filtered_flag_count(
        key.as_ref(),
        version,
        total_rows,
        annotated_total,
        |result| {
            Ok(result
                .ids
                .iter()
                .filter(|index| flags.get(index).is_some_and(FlagEntry::is_flagged))
                .count())
        },
    )?;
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

pub(in crate::ops) struct AnalysisQuery<'a> {
    pub store: &'a ProjectsStore,
    pub meta: &'a ProjectMeta,
    pub revision: &'a DataRevision,
    pub read: &'a storage::AnnotationRead<'a>,
    pub job: &'a JobContext,
}

impl AnalysisQuery<'_> {
    fn cached(&self, spec: &QuerySpec) -> Option<CachedResult> {
        let key = population_key(
            self.revision,
            self.meta,
            spec,
            Some(self.read.state.version),
            None,
        )?;
        result_cache::cache_lookup_if_present(&key)
    }

    pub fn ordered(
        &self,
        spec: &QuerySpec,
        within: Option<&CachedResult>,
    ) -> Result<CachedResult, AppError> {
        ordered_rows(
            self.store,
            self.meta,
            self.revision,
            spec,
            self.read,
            within,
            self.job,
        )
        .map(|(_, result)| result)
    }

    /// Aggregates need only membership on a cache miss.
    pub fn aggregate(&self, mut spec: QuerySpec) -> Result<CachedResult, AppError> {
        if spec.sort_key.is_some() {
            if let Some(result) = self.cached(&spec) {
                return Ok(result);
            }
            spec.sort_key = None;
            spec.sort_direction = None;
        }
        self.ordered(&spec, None)
    }

    /// Only the full query can verify a displayed result token.
    pub fn selected(
        &self,
        spec: &QuerySpec,
        rows: Vec<usize>,
        expected: Option<&str>,
    ) -> Result<RowSet, AppError> {
        use crate::ops::row_set::SelectionMode;
        let mode = SelectionMode::include(spec);
        let total = self.meta.total_records;
        let mut ids = if expected.is_none()
            && rows.len() <= super::sparse_limit(total)
            && !is_unconditional_page(spec)
        {
            let Some(cached) = self.cached(spec) else {
                let mut ids = RowSet::all(total);
                ids.select(rows, mode, self.job)?;
                // A tokenless base keeps partial results out of the shared query cache.
                let base = CachedResult::new(ids, 0, None);
                let subset = self.ordered(spec, Some(&base))?;
                if subset.ids.len() != base.ids.len() {
                    return Err(AppError::StaleResult(
                        crate::error::messages::SELECTION_CHANGED,
                    ));
                }
                return Ok(subset.ids);
            };
            cached.ids
        } else {
            let result = self.ordered(spec, None)?;
            crate::ops::analysis_data::check_result(result.result_token.as_deref(), expected)?;
            result.ids
        };
        ids.select(rows, mode, self.job)?;
        Ok(ids)
    }
}

/// A literal search can narrow the population before the user's filters run.
pub(in crate::ops) fn ordered_rows(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    revision: &DataRevision,
    spec: &QuerySpec,
    read: &storage::AnnotationRead<'_>,
    within: Option<&CachedResult>,
    job: &JobContext,
) -> Result<(Option<result_cache::QueryCacheKey>, CachedResult), AppError> {
    job.check_cancelled()?;
    let version = read.state.version;
    let flags = if result_cache::spec_depends_on_annotations(spec) {
        let key = population_key(revision, meta, spec, Some(version), within);
        if let Some(result) = key.as_ref().and_then(result_cache::cache_lookup_if_present) {
            return Ok((key, result));
        }
        let flags = crate::ops::analysis_data::scoped_annotations(
            read,
            meta.total_records,
            within.map(|result| &result.ids),
            spec.filters.annotation_fields(),
            job,
        )?;
        // Verify lock-free reads before publishing membership to the shared cache.
        read.snapshot.verify()?;
        Some(flags)
    } else {
        None
    };
    let scope = QueryScope {
        revision,
        annotations: flags.as_ref().map(|flags| (flags, version)),
        within,
    };
    resolve_population(store, meta, spec, scope, job)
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
        version.filter(|_| result_cache::spec_depends_on_annotations(spec)),
    )?
    .for_scope(within)
}

pub(in crate::ops) fn resolve_population(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    spec: &QuerySpec,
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
    let token = scope.annotations.map(|(_, version)| version);
    let key = population_key(scope.revision, meta, spec, token, scope.within);
    let result = resolve_ordered(
        store,
        meta,
        QueryPlan::Table(spec, key.as_ref()),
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
        let columns = &meta.column_ids();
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
        let filter = spec.filters.annotation_filter()?;
        let annotations = result_cache::spec_depends_on_annotations(spec);
        let tags = prepared.tag_predicates();
        // Validate the complete new query before reusing a narrower cached
        // population. Even an empty cached result must not hide invalid rules.
        let sort_key = spec
            .sort_key
            .as_deref()
            .filter(|key| !key.trim().is_empty());
        // Compare cached prefixes with what the full annotation predicate can
        // decide before reading data. A scoped base must always be respected.
        let refinement = key.and_then(|key| {
            let direct = sort_key.is_none() && !prepared.reads_source();
            let limit = if scope.within.is_none()
                && ((direct && flags.len() < total_rows.div_ceil(2))
                    || (flags.len() <= super::sparse_limit(total_rows)
                        && !filter.may_match(&prepared, None)))
            {
                flags.len()
            } else {
                total_rows
            };
            result_cache::cache_refinement(key, limit)
        });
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
        prepared.configure_project_formats(meta, &scope.revision.path, columns)?;
        let mut projection = prepared.projection();
        let sort = if let Some(sort_key) = sort_key.filter(|_| candidates.is_none()) {
            let key = columns
                .iter()
                .find(|column| column.eq_ignore_ascii_case(sort_key))
                .ok_or_else(|| unknown_sort_column(sort_key))?;
            if !projection.contains(key) {
                projection.push(key.clone());
            }
            Some((
                BatchSort::new(key, meta.datetime_format(key)?),
                spec.sort_direction.as_deref(),
            ))
        } else {
            None
        };
        job.report_progress(1, Some(3), Some("Evaluating query".into()));
        #[cfg(feature = "test-support")]
        crate::project_io::record_column_read_projection(&projection);
        let (rows, annotated_filtered) = resolve_batches(
            &scope.revision.path,
            total_rows,
            &projection,
            RowMatcher {
                prepared: &prepared,
                flags,
                filter,
            },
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
            || annotations
            || spec.filters.condition.is_some()
            || spec.sort_key.as_deref().is_some_and(|key| !key.is_empty())
        {
            let mut hash = Sha256::new();
            hash.update(project_id.as_bytes());
            hash.update(scope.revision.identity);
            Some(hash_row_ids(hash, rows.iter(), job)?)
        } else {
            None
        };
        let mut result = CachedResult::new(rows, annotated_filtered, version);
        if annotations && key.is_some() {
            result.track_membership(filter, tags, total_rows, job)?;
        }
        result.result_token = token;
        Ok(result)
    })
}
