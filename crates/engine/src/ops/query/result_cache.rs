//! Process-local cache of resolved row ids for repeated page requests.
//!
//! Only query keys, row ids, annotation predicates and counts are kept. Page data,
//! output columns, and cell values never enter this cache. The key omits
//! offset/limit so moving between pages of the same result is a hit.

use std::{collections::BTreeMap, fs, mem::size_of, path::Path, sync::OnceLock, time::UNIX_EPOCH};

use crate::{
    condition::eval::PreparedTag,
    models::AnnotationChange,
    storage::{AnnotationVersion, CommittedAnnotation},
};
use parking_lot::Mutex;
use uuid::Uuid;

use super::{
    page::{flag_population, is_unrestricted_flag_filter, FlagFilterMask},
    target::QuerySpec,
};

mod refinement;
pub(crate) use refinement::CachedRefinement;

const MAX_PER_PROJECT: usize = 8;
pub(crate) const MAX_RESULTS: usize = 128;
pub(crate) const MAX_RESULT_BYTES: usize = 64 * 1024 * 1024;
// Entry metadata plus the Arc counters and Vec header. Owned buffers are
// counted by capacity; allocator bookkeeping is outside this estimate.
const ENTRY_OVERHEAD_BYTES: usize =
    size_of::<(QueryCacheKey, CachedResult)>() + size_of::<Vec<usize>>() + 2 * size_of::<usize>();

#[derive(Debug, Clone)]
pub(super) struct Membership {
    pub flags: FlagFilterMask,
    pub bookmarks: bool,
    pub tags: std::sync::Arc<[PreparedTag]>,
}

impl Membership {
    fn affected(&self, edit: &CommittedAnnotation, change: &AnnotationChange) -> bool {
        let matches = |flag, bookmarked| {
            (!self.bookmarks || bookmarked) && self.flags.matches_population(flag_population(flag))
        };
        let before = matches(
            &change.previous_flag,
            change.bookmarked ^ change.bookmark_changed,
        );
        let after = matches(&change.flag, change.bookmarked);
        before != after
            || (after
                && change.tags_changed
                && self
                    .tags
                    .iter()
                    .any(|tag| tag.affected(&edit.previous_tags, edit.tags())))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CachedResult {
    pub(super) membership: Option<Membership>,
    pub ids: std::sync::Arc<Vec<usize>>,
    pub annotated_filtered: usize,
    pub result_token: Option<String>,
    /// Revision of the filtered count. Data-only results keep their ids across
    /// annotation edits and refresh this count from the new snapshot.
    pub annotation_version: Option<AnnotationVersion>,
    /// Row-id allocation and fixed entry overhead; key buffers are added on insert.
    pub estimated_bytes: usize,
}

impl CachedResult {
    pub(crate) fn new(
        ids: Vec<usize>,
        annotated_filtered: usize,
        annotation_version: Option<AnnotationVersion>,
    ) -> Self {
        let estimated_bytes = ids.capacity() * size_of::<usize>() + ENTRY_OVERHEAD_BYTES;
        Self {
            membership: None,
            ids: std::sync::Arc::new(ids),
            annotated_filtered,
            result_token: None,
            annotation_version,
            estimated_bytes,
        }
    }

    pub(super) fn filtered_flag_count(
        &self,
        key: Option<&QueryCacheKey>,
        version: AnnotationVersion,
        total_rows: usize,
        annotated_total: usize,
        recount: impl FnOnce() -> anyhow::Result<usize>,
    ) -> anyhow::Result<usize> {
        if self.ids.len() == total_rows {
            return Ok(annotated_total);
        }
        if self.annotation_version == Some(version) {
            return Ok(self.annotated_filtered);
        }
        let filtered = if self.ids.is_empty() || annotated_total == 0 {
            0
        } else if annotated_total == total_rows {
            self.ids.len()
        } else {
            recount()?
        };
        if let Some(key) = key {
            global_cache().lock().refresh_filtered_count(
                key,
                self.annotation_version,
                version,
                filtered,
            );
        }
        Ok(filtered)
    }
}

fn entry_bytes(key: &QueryCacheKey, result: &CachedResult) -> usize {
    let tag_bytes = result.membership.as_ref().map_or(0, |filter| {
        2 * size_of::<usize>()
            + std::mem::size_of_val(&*filter.tags)
            + filter
                .tags
                .iter()
                .map(PreparedTag::heap_bytes)
                .sum::<usize>()
    });
    result
        .estimated_bytes
        .saturating_add(tag_bytes)
        .saturating_add(key.data_revision.path.as_os_str().len())
        .saturating_add(key.spec.capacity())
        .saturating_add(key.within.as_ref().map_or(0, String::capacity))
        .saturating_add(result.result_token.as_ref().map_or(0, String::capacity))
        .saturating_add(key.datetime_formats.as_ref().map_or(0, String::capacity))
}

/// Statistics for tests and benchmark measurements.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResultCacheStats {
    pub entries: usize,
    /// Retained buffer capacities and entry metadata, excluding allocator overhead.
    pub total_bytes: usize,
    pub max_entries: usize,
    pub max_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DataRevision {
    // Portable copies can share a case UUID and revisions in different workspaces.
    path: Box<Path>,
    len: u64,
    modified_nanos: u128,
}

/// Cache key: project, normalized spec, data revision, saved input formats,
/// and the annotation token when the spec reads annotations.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct QueryCacheKey {
    project_id: Uuid,
    spec: String,
    within: Option<String>,
    data_revision: DataRevision,
    datetime_formats: Option<String>,
    annotation_token: Option<AnnotationVersion>,
}

impl QueryCacheKey {
    pub(super) fn for_scope(mut self, base: Option<&CachedResult>) -> Option<Self> {
        // A result without a stable row identity cannot key a subset.
        if let Some(base) = base {
            self.within = Some(base.result_token.clone()?);
        }
        Some(self)
    }
}

pub(crate) struct ResultCache {
    /// Least recently used first, most recently used last.
    entries: Vec<(QueryCacheKey, CachedResult)>,
    total_bytes: usize,
    max_entries: usize,
    max_bytes: usize,
    hits: u64,
    misses: u64,
    evictions: u64,
}

impl ResultCache {
    pub(crate) fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: Vec::new(),
            total_bytes: 0,
            max_entries,
            max_bytes,
            hits: 0,
            misses: 0,
            evictions: 0,
        }
    }

    pub(crate) fn get(&mut self, key: &QueryCacheKey) -> Option<CachedResult> {
        self.lookup(key, true)
    }

    fn lookup(&mut self, key: &QueryCacheKey, count_miss: bool) -> Option<CachedResult> {
        let Some(position) = self.entries.iter().position(|(known, _)| known == key) else {
            if count_miss {
                self.misses += 1;
            }
            return None;
        };
        let entry = self.entries.remove(position);
        let result = entry.1.clone();
        self.entries.push(entry);
        self.hits += 1;
        Some(result)
    }

    pub(crate) fn insert(&mut self, key: QueryCacheKey, result: CachedResult) {
        self.remove_key(&key);
        let bytes = entry_bytes(&key, &result);

        // Never hold an entry that by itself exceeds the budget: a later
        // request must not be able to report a hit for it.
        if bytes > self.max_bytes {
            return;
        }

        // Keep short histories for many open logs within one shared byte budget.
        if let Some((oldest, _)) = self
            .entries
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, (known, _))| known.project_id == key.project_id)
            .nth(MAX_PER_PROJECT - 1)
        {
            self.evict(oldest);
        }
        while !self.entries.is_empty()
            && (self.entries.len() >= self.max_entries
                || self.total_bytes.saturating_add(bytes) > self.max_bytes)
        {
            self.evict(0);
        }

        if self.entries.len() >= self.max_entries
            || self.total_bytes.saturating_add(bytes) > self.max_bytes
        {
            return;
        }

        self.total_bytes += bytes;
        self.entries.push((key, result));
    }

    fn evict(&mut self, index: usize) {
        let (key, evicted) = self.entries.remove(index);
        self.total_bytes = self.total_bytes.saturating_sub(entry_bytes(&key, &evicted));
        self.evictions += 1;
    }

    pub(crate) fn remove_project(&mut self, project_id: &Uuid) {
        let mut removed_bytes = 0;
        self.entries.retain(|(key, result)| {
            let keep = key.project_id != *project_id;
            if !keep {
                removed_bytes += entry_bytes(key, result);
            }
            keep
        });
        self.total_bytes = self.total_bytes.saturating_sub(removed_bytes);
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.total_bytes = 0;
        self.hits = 0;
        self.misses = 0;
        self.evictions = 0;
    }

    fn refresh_filtered_count(
        &mut self,
        key: &QueryCacheKey,
        previous: Option<AnnotationVersion>,
        version: AnnotationVersion,
        filtered: usize,
    ) {
        if let Some((_, result)) = self.entries.iter_mut().find(|(known, _)| known == key) {
            // A restored copy can have a lower counter. Replace only the snapshot we read.
            if result.annotation_version == previous {
                result.annotation_version = Some(version);
                result.annotated_filtered = filtered;
            }
        }
    }

    fn remove_key(&mut self, key: &QueryCacheKey) {
        if let Some(position) = self.entries.iter().position(|(known, _)| known == key) {
            let (key, old) = self.entries.remove(position);
            self.total_bytes = self.total_bytes.saturating_sub(entry_bytes(&key, &old));
        }
    }

    pub(crate) fn stats(&self) -> ResultCacheStats {
        ResultCacheStats {
            entries: self.entries.len(),
            total_bytes: self.total_bytes,
            max_entries: self.max_entries,
            max_bytes: self.max_bytes,
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
        }
    }
}

fn data_revision(path: &Path) -> Option<DataRevision> {
    let metadata = fs::metadata(path).ok()?;
    let modified = metadata.modified().ok()?;
    let modified_nanos = modified.duration_since(UNIX_EPOCH).ok()?.as_nanos();
    Some(DataRevision {
        path: path.into(),
        len: metadata.len(),
        modified_nanos,
    })
}

/// Normalizes spec fields whose different spellings mean the same query.
///
/// An empty `searchColumns` list is the same as omitting it (all data columns),
/// and blank search/`all` flag filters/false bookmark/`asc` are the defaults.
/// The serialized field order is fixed by `QuerySpec`, so equal specs produce
/// equal strings.
fn normalized_spec_json(spec: &QuerySpec) -> String {
    let mut normalized = spec.clone();
    if normalized
        .filters
        .search
        .as_deref()
        .is_some_and(|search| search.trim().is_empty())
    {
        normalized.filters.search = None;
    }
    if normalized
        .filters
        .search_columns
        .as_ref()
        .is_some_and(|columns| columns.is_empty())
    {
        normalized.filters.search_columns = None;
    }
    if is_unrestricted_flag_filter(normalized.filters.flag_filter.as_deref()) {
        normalized.filters.flag_filter = None;
    }
    if normalized.filters.bookmarked_only == Some(false) {
        normalized.filters.bookmarked_only = None;
    }
    if normalized.sort_key.as_deref().is_some_and(str::is_empty) {
        normalized.sort_key = None;
    }
    if normalized.sort_direction.as_deref() == Some("asc") {
        normalized.sort_direction = None;
    }
    serde_json::to_string(&normalized).unwrap_or_default()
}

/// True when the resolved ids depend on annotation state.
///
/// Data-only searches retain their ids across annotation edits. Flag,
/// bookmark and tag predicates must use the current revision.
pub(crate) fn spec_depends_on_annotations(spec: &QuerySpec) -> bool {
    spec.filters.filters_flags_or_bookmarks() || spec.filters.reads_tags()
}

pub(crate) fn query_cache_key(
    project_id: Uuid,
    spec: &QuerySpec,
    parquet_path: &Path,
    datetime_formats: Option<&BTreeMap<String, String>>,
    annotation_token: Option<AnnotationVersion>,
) -> Option<QueryCacheKey> {
    Some(QueryCacheKey {
        project_id,
        spec: normalized_spec_json(spec),
        within: None,
        data_revision: data_revision(parquet_path)?,
        datetime_formats: datetime_formats
            .filter(|formats| !formats.is_empty())
            .map(serde_json::to_string)
            .transpose()
            .ok()?,
        annotation_token,
    })
}

fn global_cache() -> &'static Mutex<ResultCache> {
    static CACHE: OnceLock<Mutex<ResultCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(ResultCache::new(MAX_RESULTS, MAX_RESULT_BYTES)))
}

pub(crate) fn cache_lookup(key: &QueryCacheKey) -> Option<CachedResult> {
    global_cache().lock().get(key)
}

/// Reuse an already validated conjunction prefix; the caller must validate
/// the complete new query before allowing any predicates to be skipped.
pub(crate) fn cache_refinement(key: &QueryCacheKey, total_rows: usize) -> Option<CachedRefinement> {
    global_cache().lock().refinement(key, total_rows)
}

/// Page/locator preflight counts a ready hit; a miss is counted by the shared
/// resolver exactly once, instead of again at every internal cache probe.
pub(crate) fn cache_lookup_if_present(key: &QueryCacheKey) -> Option<CachedResult> {
    global_cache().lock().lookup(key, false)
}

/// Owner-election race check is internal work, not another cache request.
pub(crate) fn cache_peek(key: &QueryCacheKey) -> Option<CachedResult> {
    global_cache()
        .lock()
        .entries
        .iter()
        .find(|(known, _)| known == key)
        .map(|(_, result)| result.clone())
}

pub(crate) fn cache_store(key: QueryCacheKey, result: CachedResult) {
    global_cache().lock().insert(key, result);
}

/// Only a committed, single-row edit proves which previous snapshot can be reused.
pub(crate) fn cache_after_edit(path: &Path, edit: &CommittedAnnotation) {
    let Some(change) = &edit.response.change else {
        return;
    };
    let mut cache = global_cache().lock();
    // A concurrent reader may already have published the new generation.
    if cache
        .entries
        .iter()
        .any(|(key, _)| key.annotation_token == Some(edit.current))
    {
        return;
    }
    for (key, result) in &mut cache.entries {
        if key.data_revision.path.as_ref() != path {
            continue;
        }
        if let Some(token) = key.annotation_token {
            if token != edit.previous
                || result
                    .membership
                    .as_ref()
                    .is_none_or(|filter| filter.affected(edit, change))
            {
                continue;
            }
            key.annotation_token = Some(edit.current);
        }
        if change.previous_flag == change.flag && result.annotation_version == Some(edit.previous) {
            result.annotation_version = Some(edit.current);
        }
    }
}

pub(crate) fn cache_remove_project(project_id: &Uuid) {
    global_cache().lock().remove_project(project_id);
}

/// Entry count, bytes, and hit/miss/eviction counters.
pub fn result_cache_stats() -> ResultCacheStats {
    global_cache().lock().stats()
}

/// Test hook: drops every cached result and resets the counters.
#[doc(hidden)]
pub fn clear_result_cache() {
    global_cache().lock().clear();
}

#[cfg(test)]
mod tests;

#[cfg(test)]
fn version(revision: u64) -> AnnotationVersion {
    let mut version = AnnotationVersion::default();
    version.revision = revision;
    version
}
