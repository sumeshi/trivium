//! Shared immutable-data/query snapshot for analysis and export entry points.

use std::{borrow::Cow, path::PathBuf};

use polars::prelude::{DataType, Series};
use uuid::Uuid;

use crate::{
    analysis::{datetime::DateTimeFormat, infer::series_kind_with_job, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::ProjectMeta,
    project_io::{
        read_page_rows_dataframe_with_job, read_project_columns_with_job, ProjectBatchReader,
    },
    store::ProjectsStore,
};

use super::{
    projects::{cached_column_kind, KindAccumulator},
    query::{resolve_project_target_and_meta, QuerySpec, ResolvedProjectTarget},
};

pub(crate) struct AnalysisSource {
    pub meta: ProjectMeta,
    pub path: PathBuf,
    pub target: ResolvedProjectTarget,
}

pub(super) struct AnalysisColumn<'a> {
    pub series: Series,
    pub rows: Cow<'a, [usize]>,
    pub datetime_format: Option<DateTimeFormat>,
    source_rows: Option<&'a [usize]>,
}

impl AnalysisColumn<'_> {
    pub fn source_row(&self, row: usize) -> usize {
        self.source_rows.map_or(row, |ids| ids[row])
    }
}

impl AnalysisSource {
    pub fn open(
        store: &ProjectsStore,
        project_id: Uuid,
        spec: &QuerySpec,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        let (meta, target) = resolve_project_target_and_meta(store, project_id, spec, job)?;
        Ok(Self {
            path: store.project_dir(&project_id).join("data.parquet"),
            meta,
            target,
        })
    }

    pub fn columns(&self, requested: &[String], label: &str) -> Result<Vec<String>, AppError> {
        requested
            .iter()
            .map(|requested| {
                self.target
                    .columns
                    .iter()
                    .find(|column| column.eq_ignore_ascii_case(requested))
                    .cloned()
                    .ok_or_else(|| {
                        AppError::Message(format!(
                            "Column '{}' not found in project {}.",
                            requested, label
                        ))
                    })
            })
            .collect()
    }

    /// Compact sparse selections and keep their source IDs for annotation lookups.
    pub(super) fn read_column(
        &self,
        column: &str,
        job: &JobContext,
    ) -> Result<AnalysisColumn<'_>, AppError> {
        job.check_cancelled()?;
        let datetime_format = self.meta.datetime_format(column)?;
        let projection = [column.to_owned()];
        let ids = self.target.ids.as_slice();
        let (frame, rows, source_rows) = if ids.len() == self.target.total_rows {
            (
                read_project_columns_with_job(&self.path, &projection, job),
                Cow::Borrowed(ids),
                None,
            )
        } else {
            let frame = if ids.is_empty() {
                ProjectBatchReader::for_rows(&self.path, &projection, ids)?.empty_frame()
            } else {
                read_page_rows_dataframe_with_job(&self.path, &projection, ids, job)
            };
            (frame, Cow::Owned((0..ids.len()).collect()), Some(ids))
        };
        let series = frame?
            .column(column)
            .map_err(|error| AppError::Other(error.into()))?
            .as_materialized_series()
            .clone();
        job.check_cancelled()?;
        Ok(AnalysisColumn {
            series,
            rows,
            datetime_format,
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
        let kind = series_kind_with_job(&column.series, job)?;
        if kind != ColumnKind::Null
            || column.source_rows.is_none()
            || column.series.dtype() == &DataType::Null
        {
            return Ok(kind);
        }
        let name = column.series.name().as_str();
        if let Ok(Some(kind)) = cached_column_kind(&self.path, name) {
            job.check_cancelled()?;
            return Ok(kind);
        }
        // A stale/missing cache still keeps the old whole-column inference for
        // an empty result. Scan only this column without retaining its batches.
        let projection = [name.to_owned()];
        let mut reader = ProjectBatchReader::open(&self.path, &projection)?;
        let mut inferred = KindAccumulator::default();
        while let Some(batch) = reader.next_with_job(job) {
            inferred.observe(&batch?.frame, &projection, job)?;
            if inferred.kind(name) == ColumnKind::String {
                break;
            }
        }
        job.check_cancelled()?;
        Ok(inferred.kind(name))
    }

    pub fn selected_reader(&self, columns: &[String]) -> Result<ProjectBatchReader, AppError> {
        let mut projection = Vec::new();
        for column in columns {
            if !projection.contains(column) {
                projection.push(column.clone());
            }
        }
        let columns = &projection;
        let reader = if self.target.ids.len() == self.target.total_rows {
            ProjectBatchReader::open(&self.path, columns)
        } else {
            ProjectBatchReader::for_rows(&self.path, columns, &self.target.ids)
        };
        reader.map_err(AppError::from)
    }
}

/// A compact membership bitmap, independent of the result's display order.
/// No bitmap is allocated when the result includes every source row.
pub(crate) struct SelectedRows {
    words: Option<Vec<u64>>,
    total: usize,
}

impl SelectedRows {
    pub fn new(total: usize, ids: &[usize]) -> Self {
        let words = (ids.len() != total).then(|| {
            let mut words = vec![0u64; total.div_ceil(64)];
            for &id in ids {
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
