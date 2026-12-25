//! Shared immutable-data/query snapshot for analysis and export entry points.

mod column;
pub(crate) use column::AnalysisColumn;

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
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
    storage::{self, AnnotationFields},
    store::ProjectsStore,
    value_utils::{json_kind, CellColumns},
};

use super::{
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
    pub meta: ProjectMeta,
    pub path: PathBuf,
    revision: [u8; 32],
    pub rows: RowSet,
    pub result_token: Option<String>,
    pub annotation_version: storage::AnnotationVersion,
}

/// Table actions guard the displayed rows. Timeline previews guard the final events.
pub(crate) enum MatchScope<'a> {
    Table { expected: Option<&'a str> },
    Log { literal: &'a str },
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

impl AnalysisSource {
    pub fn open_selection(
        store: &ProjectsStore,
        project_id: Uuid,
        spec: QuerySpec,
        rows: Vec<usize>,
        expected: Option<&str>,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        let selection = SelectionMode::include(&spec);
        let mut source = Self::open(store, project_id, spec, expected, job)?;
        source.rows.select(rows, selection, job)?;
        Ok(source)
    }

    pub fn open(
        store: &ProjectsStore,
        project_id: Uuid,
        spec: QuerySpec,
        expected: Option<&str>,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        Self::open_matching(
            store,
            project_id,
            spec,
            MatchScope::Table { expected },
            None,
            job,
            |source, _| Ok(source),
        )
    }

    /// Finish any annotation reads in the same snapshot that determined membership.
    pub(crate) fn open_matching<T>(
        store: &ProjectsStore,
        project_id: Uuid,
        mut spec: QuerySpec,
        scope: MatchScope<'_>,
        extra: Option<crate::condition::Node>,
        job: &JobContext,
        finish: impl FnOnce(Self, rusqlite::Transaction<'_>) -> Result<T, AppError>,
    ) -> Result<T, AppError> {
        job.check_cancelled()?;
        let path = store.project_dir(&project_id).join("data.parquet");
        let revision = crate::source_identity::revision(&path);
        let (meta, _, mut db) = store.open_project_data(&project_id)?;
        let revision = revision.map_err(anyhow::Error::from)?;
        spec.resolve_search_labels(&meta.columns)?;
        // Keep internal predicates outside the user's condition budget.
        if extra.as_ref().is_some_and(|node| node.reads_tags()) {
            return Err(AppError::InvalidInput(
                "A cell match cannot refer to tags.".into(),
            ));
        }
        let extra = if matches!(scope, MatchScope::Log { .. })
            && spec.filters.condition.is_none()
            && extra.is_some()
            && checked_search_node(spec.filters.search.as_deref(), extra.as_ref()).is_ok()
        {
            spec.filters.condition = extra;
            None
        } else {
            extra
        };
        let columns = std::cell::OnceCell::new();
        let filter = |stage: QuerySpec, within| {
            let ids: &Vec<String> = columns.get_or_init(|| meta.column_ids());
            query::resolve_population(
                store,
                &meta,
                &stage,
                ids,
                QueryScope {
                    annotations: None,
                    within,
                },
                job,
            )
            .map(|(_, result)| result)
        };
        let matches = match scope {
            MatchScope::Log { literal } if !literal.is_empty() => {
                Some(filter(QuerySpec::literal(literal), None)?)
            }
            _ => None,
        };
        let tx = db.transaction().map_err(anyhow::Error::from)?;
        let ordered = query::ordered_rows(store, &meta, &spec, &tx, matches.as_ref(), job)?;
        let result = ordered.result;
        if let MatchScope::Table { expected } = scope {
            check_result(result.result_token.as_deref(), expected)?;
        }
        let (ids, result_token) = if let Some(node) = extra {
            let narrowed = filter(QuerySpec::condition(node), Some(&result))?;
            let token = match scope {
                MatchScope::Table { .. } => result.result_token,
                MatchScope::Log { .. } => narrowed.result_token,
            };
            (narrowed.ids, token)
        } else {
            (result.ids, result.result_token)
        };
        finish(
            Self {
                path,
                revision,
                meta,
                rows: ids,
                result_token,
                annotation_version: ordered.version,
            },
            tx,
        )
    }

    pub(crate) fn verify_revision(&self) -> Result<(), AppError> {
        if crate::source_identity::revision(&self.path).map_err(anyhow::Error::from)?
            != self.revision
        {
            return Err(AppError::Conflict(
                "The source data changed. Try again.".into(),
            ));
        }
        Ok(())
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
        let mut reader = self.selected_reader(projection)?;
        let mut ids = ids.peekable();
        while let Some(first) = ids.next() {
            let page = reader.batch_at_row(first, job)?;
            let range = page.offset..page.offset + page.frame.height();
            let rest = std::iter::from_fn(|| ids.next_if(|id| range.contains(id)));
            let mut rows = std::iter::once(first)
                .chain(rest)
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

    pub fn membership(&self, job: &JobContext) -> Result<SelectedRows, AppError> {
        SelectedRows::new(self.meta.total_records, &self.rows, job)
    }

    pub fn annotations(
        &self,
        tx: &rusqlite::Transaction<'_>,
        fields: AnnotationFields,
        job: &JobContext,
    ) -> Result<HashMap<usize, FlagEntry>, AppError> {
        scoped_annotations(tx, self.meta.total_records, Some(&self.rows), fields, job)
    }

    pub fn columns(&self, requested: &[String], label: &str) -> Result<Vec<String>, AppError> {
        Ok(self
            .meta
            .resolve_columns(requested.iter().map(String::as_str), label)?
            .into_iter()
            .map(|field| field.id.clone())
            .collect())
    }

    pub(super) fn source_column_kind(
        &self,
        name: &str,
        job: &JobContext,
    ) -> Result<ColumnKind, AppError> {
        if let Ok(Some(kind)) = cached_column_kind(&self.path, name) {
            job.check_cancelled()?;
            return Ok(kind);
        }
        let mut inferred = KindFlags::default();
        let field = self.meta.require_column(name)?;
        let projection = CellColumns::projection(&self.meta, [field]);
        let mut reader = ProjectBatchReader::open(&self.path, &projection)?;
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

    pub fn selected_reader(&self, columns: &[String]) -> Result<ProjectBatchReader, AppError> {
        let mut seen = HashSet::new();
        let projection: Vec<_> = columns
            .iter()
            .filter(|id| seen.insert(id.as_str()))
            .cloned()
            .collect();
        let columns = &projection;
        let reader = match &self.rows {
            RowSet::Range { excluded, .. } => {
                ProjectBatchReader::excluding(&self.path, columns, excluded)
            }
            RowSet::Ids(ids) if ids.len() < self.meta.total_records => {
                ProjectBatchReader::for_rows(&self.path, columns, ids)
            }
            _ => ProjectBatchReader::open(&self.path, columns),
        };
        reader.map_err(AppError::from)
    }
}

pub(super) fn selected_annotations(
    store: &ProjectsStore,
    meta: &ProjectMeta,
    rows: &RowSet,
    job: &JobContext,
) -> Result<HashMap<usize, FlagEntry>, AppError> {
    job.check_cancelled()?;
    let mut db = storage::existing_annotation_connection(&store.database_path(&meta.id))?;
    let tx = db.transaction().map_err(anyhow::Error::from)?;
    scoped_annotations(
        &tx,
        meta.total_records,
        Some(rows),
        AnnotationFields::Full,
        job,
    )
}

pub(super) fn scoped_annotations(
    tx: &rusqlite::Transaction<'_>,
    total: usize,
    rows: Option<&RowSet>,
    fields: AnnotationFields,
    job: &JobContext,
) -> Result<HashMap<usize, FlagEntry>, AppError> {
    job.check_cancelled()?;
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
            Ok(range.source_position(id).is_some())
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
