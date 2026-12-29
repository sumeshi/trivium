//! Shared immutable-data/query snapshot for analysis and export entry points.

mod column;
pub(crate) use column::{AnalysisColumn, ColumnCell};

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use polars::prelude::{DataFrame, Series};
use uuid::Uuid;

use crate::{
    analysis::{infer::KindFlags, ColumnKind},
    condition::eval::checked_search_node,
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, FlagEntry, ProjectMeta},
    project_io::ProjectBatchReader,
    source_identity::DataRevision,
    storage::{self, AnnotationFields},
    store::{ProjectData, ProjectsStore},
    value_utils::{json_kind, CellColumns},
};

use super::{
    logs::LogLiteral,
    projects::cached_column_kind,
    query::{self, QueryScope, QuerySpec},
    row_set::{RowSet, SelectedRows, SelectionMode},
};

pub(super) fn analysis_values<'a>(
    frame: &'a DataFrame,
    field: &ColumnMeta,
) -> Result<&'a Series, AppError> {
    Ok(frame
        .column(&field.id)
        .map_err(anyhow::Error::from)?
        .as_materialized_series())
}

pub(crate) struct AnalysisSource {
    pub meta: Arc<ProjectMeta>,
    pub revision: DataRevision,
    pub rows: RowSet,
    pub result_token: Option<String>,
    pub qualified_search: bool,
    pub annotation_version: storage::AnnotationVersion,
    snapshot: storage::DatabaseSnapshot,
}

/// Aggregates need display order only to verify a result token.
pub(crate) enum MatchScope<'a> {
    Table(Option<&'a str>),
    Aggregate(Option<&'a str>),
    Log(&'a LogLiteral),
}

pub(super) fn result_changed() -> AppError {
    AppError::StaleResult(crate::error::messages::CURRENT_RESULTS_CHANGED)
}

pub(super) fn check_result(actual: Option<&str>, expected: Option<&str>) -> Result<(), AppError> {
    if expected.is_some() && actual != expected {
        return Err(result_changed());
    }
    Ok(())
}

/// Resolve operation-specific columns before evaluating a filter or sort.
pub(crate) struct AnalysisInput<'a> {
    store: &'a ProjectsStore,
    job: &'a JobContext,
    pub meta: Arc<ProjectMeta>,
    revision: DataRevision,
    db: storage::ProjectDatabase,
}

impl<'a> AnalysisInput<'a> {
    pub fn open(
        store: &'a ProjectsStore,
        project_id: Uuid,
        job: &'a JobContext,
    ) -> Result<Self, AppError> {
        job.check_cancelled()?;
        let ProjectData {
            meta, revision, db, ..
        } = store.open_project_data(&project_id)?;
        Ok(Self {
            store,
            job,
            meta: Arc::new(meta),
            revision,
            db,
        })
    }

    pub fn selection(
        self,
        spec: QuerySpec,
        rows: Vec<usize>,
        expected: Option<&str>,
    ) -> Result<AnalysisSource, AppError> {
        let selection = SelectionMode::include(&spec);
        let job = self.job;
        let mut source = self.resolve(spec, MatchScope::Table(expected))?;
        source.rows.select(rows, selection, job)?;
        Ok(source)
    }

    pub fn resolve(
        self,
        spec: QuerySpec,
        scope: MatchScope<'_>,
    ) -> Result<AnalysisSource, AppError> {
        self.with_matches(spec, scope, None, |source, _| Ok(source))
    }

    /// Finish any annotation reads in the same snapshot that determined membership.
    pub(crate) fn with_matches<T>(
        self,
        mut spec: QuerySpec,
        scope: MatchScope<'_>,
        extra: Option<crate::condition::Node>,
        finish: impl FnOnce(AnalysisSource, storage::AnnotationRead<'_>) -> Result<T, AppError>,
    ) -> Result<T, AppError> {
        let Self {
            store,
            job,
            meta,
            revision,
            mut db,
        } = self;
        job.check_cancelled()?;
        let qualified_search = spec.resolve_search_labels(&meta.columns)?;
        // Keep internal predicates outside the user's condition budget.
        if extra.as_ref().is_some_and(|node| node.reads_tags()) {
            return Err(AppError::InvalidInput(
                "A cell match cannot refer to tags.".into(),
            ));
        }
        let extra = if matches!(scope, MatchScope::Log(_))
            && spec.filters.condition.is_none()
            && extra.is_some()
            && checked_search_node(spec.filters.search.as_deref(), extra.as_ref()).is_ok()
        {
            spec.filters.condition = extra;
            None
        } else {
            extra
        };
        let filter_scope = |within| QueryScope {
            revision: &revision,
            annotations: None,
            within,
        };
        let filter = |stage: QuerySpec, within| {
            query::resolve_population(store, &meta, &stage, filter_scope(within), job)
                .map(|(_, result)| result)
        };
        let matches = match scope {
            MatchScope::Table(_) | MatchScope::Aggregate(_) => None,
            MatchScope::Log(literal) => match literal {
                LogLiteral::Value(text) if text.is_empty() => None,
                LogLiteral::Value(text) if meta.has_json_types => Some(query::resolve_ordered(
                    store,
                    &meta,
                    query::QueryPlan::LogValue(text),
                    filter_scope(None),
                    job,
                )?),
                LogLiteral::Value(text) | LogLiteral::Cell { cell: text } => {
                    Some(filter(QuerySpec::literal(text), None)?)
                }
            },
        };
        let read = db.read_annotations()?;
        let result = match scope {
            MatchScope::Aggregate(None) => {
                query::aggregate_rows(store, &meta, &revision, spec, &read, job)?
            }
            _ => {
                query::ordered_rows(store, &meta, &revision, &spec, &read, matches.as_ref(), job)?.1
            }
        };
        if let MatchScope::Table(expected) | MatchScope::Aggregate(expected) = scope {
            check_result(result.result_token.as_deref(), expected)?;
        }
        let narrowed = extra
            .map(|node| filter(QuerySpec::condition(node), Some(&result)))
            .transpose()?;
        let (ids, result_token) = match scope {
            MatchScope::Table(_) => (
                narrowed.map_or(result.ids, |subset| subset.ids),
                result.result_token,
            ),
            MatchScope::Log(_) => {
                let events = narrowed.unwrap_or(result);
                (events.ids, events.result_token)
            }
            MatchScope::Aggregate(_) => (narrowed.map_or(result.ids, |subset| subset.ids), None),
        };
        read.snapshot.verify()?;
        finish(
            AnalysisSource {
                snapshot: read.snapshot.clone(),
                revision,
                meta,
                rows: ids,
                result_token,
                qualified_search,
                annotation_version: read.state.version,
            },
            read,
        )
    }

    pub fn column(&self, id: &str, label: &str) -> Result<String, AppError> {
        Ok(self.meta.resolve_column(id, label)?.id.clone())
    }

    pub fn columns(&self, requested: &[String], label: &str) -> Result<Vec<String>, AppError> {
        requested.iter().map(|id| self.column(id, label)).collect()
    }
}

impl AnalysisSource {
    pub(crate) fn verify_revision(&self) -> Result<(), AppError> {
        self.snapshot.verify()?;
        self.revision.verify()
    }

    pub(super) fn visit_batches(
        &self,
        projection: &[String],
        ids: impl Iterator<Item = usize>,
        job: &JobContext,
        mut visit: impl FnMut(
            &DataFrame,
            &mut dyn Iterator<Item = (usize, usize)>,
        ) -> Result<bool, AppError>,
    ) -> Result<(), AppError> {
        let mut reader = self.selected_reader(projection, job)?;
        let mut ids = ids.peekable();
        while let Some(first) = ids.next() {
            let page = reader.batch_at_row(first, job)?;
            let mut rows = page
                .ordered_ids(first, &mut ids)
                .map(|id| (id - page.offset, id));
            if !visit(&page.frame, &mut rows)? {
                break;
            }
        }
        job.check_cancelled()
    }

    pub fn exclude_rows(&mut self, rows: Vec<usize>, job: &JobContext) -> Result<(), AppError> {
        self.rows.select(rows, SelectionMode::Exclude, job)
    }

    pub fn annotations(
        &self,
        read: &storage::AnnotationRead<'_>,
        fields: AnnotationFields,
        job: &JobContext,
    ) -> Result<HashMap<usize, FlagEntry>, AppError> {
        scoped_annotations(read, self.meta.total_records, Some(&self.rows), fields, job)
    }

    pub(super) fn source_column_kind(
        &self,
        name: &str,
        job: &JobContext,
    ) -> Result<ColumnKind, AppError> {
        if let Ok(Some(kind)) = cached_column_kind(&self.revision.path, name) {
            job.check_cancelled()?;
            return Ok(kind);
        }
        let mut inferred = KindFlags::default();
        let field = self.meta.require_column(name)?;
        let projection = CellColumns::projection(&self.meta, [field]);
        let mut reader = ProjectBatchReader::open(&self.revision.path, &projection)?;
        while let Some(batch) = reader.next_with_job(job) {
            let batch = batch?;
            let series = analysis_values(&batch.frame, field)?;
            if let Some(tags) =
                json_kind::stored_tag_column(&batch.frame, self.meta.columns.len(), field.order)?
            {
                inferred.observe_rows_tagged(series, &tags, 0..series.len(), job)?;
            } else {
                inferred.observe_rows(series, 0..series.len(), job)?;
            }
            if inferred.nonblank_kind() == ColumnKind::String {
                break;
            }
        }
        job.check_cancelled()?;
        Ok(inferred.finish())
    }

    /// Aggregates check membership in source order without changing the displayed result.
    pub(super) fn aggregate_reader(
        &self,
        columns: &[String],
        job: &JobContext,
    ) -> Result<(ProjectBatchReader, SelectedRows), AppError> {
        job.check_cancelled()?;
        let selected = SelectedRows::new(self.meta.total_records, &self.rows, job)?;
        let reader = self.reader(columns, Some(&selected), job)?;
        Ok((reader, selected))
    }

    pub fn selected_reader(
        &self,
        columns: &[String],
        job: &JobContext,
    ) -> Result<ProjectBatchReader, AppError> {
        self.reader(columns, None, job)
    }

    fn reader(
        &self,
        columns: &[String],
        selected: Option<&SelectedRows>,
        job: &JobContext,
    ) -> Result<ProjectBatchReader, AppError> {
        job.check_cancelled()?;
        let mut seen = HashSet::new();
        let projection: Vec<_> = columns
            .iter()
            .filter(|id| seen.insert(id.as_str()))
            .cloned()
            .collect();
        let path = &self.revision.path;
        let total = self.meta.total_records;
        let reader = match &self.rows {
            RowSet::Range { excluded, .. } => {
                ProjectBatchReader::excluding(path, &projection, excluded)
            }
            RowSet::Ids { ids, .. } if ids.len() >= total => {
                ProjectBatchReader::open(path, &projection)
            }
            RowSet::Ids {
                ids,
                source_order: true,
            } => ProjectBatchReader::for_sorted_rows(path, &projection, ids),
            RowSet::Ids { ids, .. } if SelectedRows::prefer_bitmap(total, ids.len()) => {
                let temporary;
                let selected = match selected {
                    Some(existing) => existing,
                    None => {
                        temporary = SelectedRows::from_ids(total, ids, job)?;
                        &temporary
                    }
                };
                ProjectBatchReader::for_bitmap(path, &projection, |rows| selected.spans(rows), job)
            }
            RowSet::Ids { ids, .. } => ProjectBatchReader::for_rows(path, &projection, ids),
        };
        reader.map_err(AppError::from)
    }
}

pub(super) fn scoped_annotations(
    read: &storage::AnnotationRead<'_>,
    total: usize,
    rows: Option<&RowSet>,
    fields: AnnotationFields,
    job: &JobContext,
) -> Result<HashMap<usize, FlagEntry>, AppError> {
    job.check_cancelled()?;
    if read.state.flagged_count == 0 && fields.flags_only() {
        return Ok(HashMap::new());
    }
    let tx = &read.tx;
    // Probe only enough entries to decide whether indexed lookups beat scanning annotations.
    use storage::SCAN_RATIO;
    if let Some(ids) = rows
        .and_then(RowSet::explicit)
        .filter(|ids| ids.len() <= total / SCAN_RATIO)
    {
        let limit = ids.len() * SCAN_RATIO;
        let count = storage::annotation_count_up_to(tx, 0..=total.saturating_sub(1), limit)?;
        if count == 0 {
            return Ok(HashMap::new());
        }
        if count == limit {
            return Ok(storage::load_page_flags_on(tx, ids, fields, |_| {
                job.check_cancelled()?;
                Ok(())
            })?);
        }
    }
    if let Some(range @ RowSet::Range { .. }) = rows {
        return Ok(storage::load_matching_flags_on(tx, fields, |id| {
            job.check_cancelled()?;
            Ok(range.contains(id))
        })?);
    }
    let selected = rows
        .map(|rows| SelectedRows::new(total, rows, job))
        .transpose()?;
    Ok(storage::load_matching_flags_on(tx, fields, |id| {
        job.check_cancelled()?;
        Ok(selected.as_ref().is_none_or(|rows| rows.contains(id)))
    })?)
}
