//! Shared immutable-data/query snapshot for analysis and export entry points.

mod rows;
pub(crate) use rows::RowSet;

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    path::PathBuf,
};

use polars::prelude::{DataFrame, DataType, Series};
use uuid::Uuid;

use crate::{
    analysis::{datetime::DateTimeFormat, infer::KindFlags, ColumnKind},
    condition::eval::checked_search_node,
    error::AppError,
    jobs::JobContext,
    models::{ColumnMeta, FlagEntry, ProjectMeta},
    project_io::{
        read_page_rows_dataframe_with_job, read_project_columns_with_job, ProjectBatchReader,
    },
    storage,
    store::ProjectsStore,
    value_utils::{json_kind, CellColumns},
};

use super::{
    projects::cached_column_kind,
    query::{self, QueryScope, QuerySpec, SelectionMode},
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
    pub rows: RowSet,
    pub result_token: Option<String>,
    pub annotation_version: storage::AnnotationVersion,
    flags: Option<HashMap<usize, FlagEntry>>,
}

/// Table actions guard the displayed rows. Timeline previews guard the final events.
pub(super) enum MatchScope<'a> {
    Table { expected: Option<&'a str> },
    Log { literal: &'a str },
}

pub(super) struct AnalysisColumn<'a> {
    pub series: Series,
    pub rows: Cow<'a, [usize]>,
    pub datetime_format: Option<DateTimeFormat>,
    pub tags: Option<Vec<u8>>,
    source_rows: Option<&'a [usize]>,
}

impl AnalysisColumn<'_> {
    pub fn source_row(&self, row: usize) -> usize {
        self.source_rows.map_or(row, |ids| ids[row])
    }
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
        let mut source = Self::open(store, project_id, spec, expected, job)?;
        source.rows.select(rows, SelectionMode::Include, job)?;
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
        )
    }

    pub(super) fn open_matching(
        store: &ProjectsStore,
        project_id: Uuid,
        mut spec: QuerySpec,
        scope: MatchScope<'_>,
        extra: Option<crate::condition::Node>,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        job.check_cancelled()?;
        let (meta, _, db) = store.open_project_data(&project_id)?;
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
        let path = store.project_dir(&project_id).join("data.parquet");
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
        if matches.is_none() && extra.is_none() && query::is_unconditional_page(&spec) {
            if let MatchScope::Table { expected } = scope {
                check_result(None, expected)?;
            }
            return Ok(Self {
                rows: RowSet::Range {
                    total: meta.total_records,
                    excluded: Vec::new(),
                },
                path,
                meta,
                annotation_version: storage::annotation_state(&db)?.version,
                result_token: None,
                flags: None,
            });
        }
        let ordered = query::ordered_rows(store, &meta, &spec, db, matches.as_ref(), job)?;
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
        Ok(Self {
            path,
            meta,
            rows: RowSet::Ids(ids),
            result_token,
            annotation_version: ordered.version,
            flags: ordered.flags,
        })
    }

    pub fn exclude_rows(&mut self, rows: Vec<usize>, job: &JobContext) -> Result<(), AppError> {
        self.rows.select(rows, SelectionMode::Exclude, job)
    }

    pub fn membership(&self) -> SelectedRows {
        SelectedRows::from_iter(self.meta.total_records, self.rows.iter())
    }

    pub fn take_annotations(
        &mut self,
        store: &ProjectsStore,
        job: &JobContext,
    ) -> Result<HashMap<usize, FlagEntry>, AppError> {
        match self.flags.take() {
            Some(flags) => Ok(flags),
            None => selected_annotations(
                store,
                &self.meta,
                &self.rows,
                Some(self.annotation_version),
                job,
            ),
        }
    }

    pub fn columns(&self, requested: &[String], label: &str) -> Result<Vec<String>, AppError> {
        Ok(self
            .meta
            .resolve_columns(requested.iter().map(String::as_str), label)?
            .into_iter()
            .map(|field| field.id.clone())
            .collect())
    }

    /// Compact sparse selections and keep their source IDs for annotation lookups.
    pub(super) fn read_column(
        &self,
        column: &str,
        job: &JobContext,
    ) -> Result<AnalysisColumn<'_>, AppError> {
        job.check_cancelled()?;
        let field = self.meta.require_column(column)?;
        let datetime_format = self.meta.datetime_format(column)?;
        let projection = CellColumns::projection(&self.meta, [field]);
        let (frame, rows, source_rows) = if let Some(ids) = self
            .rows
            .explicit()
            .filter(|ids| ids.len() < self.meta.total_records)
        {
            let frame = if ids.is_empty() {
                ProjectBatchReader::for_rows(&self.path, &projection, ids)?.empty_frame()?
            } else {
                read_page_rows_dataframe_with_job(&self.path, &projection, ids, job)?
            };
            (frame, Cow::Owned((0..ids.len()).collect()), Some(ids))
        } else {
            (
                read_project_columns_with_job(&self.path, &projection, job)?,
                self.rows
                    .explicit()
                    .map(Cow::Borrowed)
                    .unwrap_or_else(|| Cow::Owned(self.rows.iter().collect())),
                None,
            )
        };
        let series = analysis_values(&frame, field)?.clone();
        let tags = json_kind::stored_tag_column(&frame, self.meta.columns.len(), field.order)?;
        job.check_cancelled()?;
        Ok(AnalysisColumn {
            series,
            rows,
            datetime_format,
            tags,
            source_rows,
        })
    }

    pub(super) fn column_kind(
        &self,
        column: &AnalysisColumn<'_>,
        as_datetime: bool,
        job: &JobContext,
    ) -> Result<ColumnKind, AppError> {
        if as_datetime || column.datetime_format.is_some() {
            return Ok(ColumnKind::Datetime);
        }
        let mut inferred = KindFlags::default();
        if let Some(tags) = &column.tags {
            inferred.observe_rows_tagged(&column.series, tags, 0..column.series.len(), job)?;
        } else {
            inferred.observe_rows(&column.series, 0..column.series.len(), job)?;
        }
        if inferred.nonblank_kind() != ColumnKind::Null
            || column.source_rows.is_none()
            || column.series.dtype() == &DataType::Null
        {
            return Ok(inferred.finish());
        }
        self.source_column_kind(column.series.name().as_str(), job)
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
        let reader = match self.rows.explicit() {
            Some(ids) if ids.len() < self.meta.total_records => {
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
    expected: Option<storage::AnnotationVersion>,
    job: &JobContext,
) -> Result<HashMap<usize, FlagEntry>, AppError> {
    job.check_cancelled()?;
    let mut db = storage::existing_annotation_connection(&store.database_path(&meta.id))?;
    let tx = db.transaction().map_err(anyhow::Error::from)?;
    let version = storage::annotation_state(&tx)?.version;
    if expected.is_some_and(|expected| expected != version) {
        return Err(result_changed());
    }
    match rows {
        RowSet::Range { total, excluded } => Ok(storage::load_matching_flags_on(&tx, |id| {
            job.check_cancelled()?;
            Ok(id < *total && excluded.binary_search(&id).is_err())
        })?),
        RowSet::Ids(ids) => scoped_annotations(&tx, meta.total_records, Some(ids), job),
    }
}

pub(super) fn scoped_annotations(
    tx: &rusqlite::Transaction<'_>,
    total: usize,
    ids: Option<&[usize]>,
    job: &JobContext,
) -> Result<HashMap<usize, FlagEntry>, AppError> {
    // Probe only enough entries to decide whether indexed lookups beat scanning annotations.
    const SCAN_RATIO: usize = 4;
    if let Some(ids) = ids.filter(|ids| ids.len() <= total / SCAN_RATIO) {
        let limit = ids.len() * SCAN_RATIO;
        let count = storage::annotation_count_up_to(tx, limit)?;
        if count == 0 {
            return Ok(HashMap::new());
        }
        if count == limit {
            return Ok(storage::load_page_flags_on(tx, ids, |_| {
                job.check_cancelled()?;
                Ok(())
            })?);
        }
    }
    let selected = ids.map(|ids| SelectedRows::new(total, ids));
    Ok(storage::load_matching_flags_on(tx, |id| {
        job.check_cancelled()?;
        Ok(selected.as_ref().is_none_or(|rows| rows.contains(id)))
    })?)
}

/// A compact membership bitmap, independent of the result's display order.
/// No bitmap is allocated when the result includes every source row.
pub(crate) struct SelectedRows {
    words: Option<Vec<u64>>,
    total: usize,
}

impl SelectedRows {
    pub fn new(total: usize, ids: &[usize]) -> Self {
        Self::from_iter(total, ids.iter().copied())
    }

    fn from_iter(total: usize, ids: impl ExactSizeIterator<Item = usize>) -> Self {
        let words = (ids.len() != total).then(|| {
            let mut words = vec![0u64; total.div_ceil(64)];
            for id in ids {
                if id < total {
                    words[id / 64] |= 1 << (id % 64);
                }
            }
            words
        });
        Self { words, total }
    }

    pub fn contains(&self, id: usize) -> bool {
        id < self.total
            && self
                .words
                .as_ref()
                .is_none_or(|words| words[id / 64] & (1 << (id % 64)) != 0)
    }
}
