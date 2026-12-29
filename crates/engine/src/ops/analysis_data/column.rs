use polars::prelude::{DataFrame, DataType, Series};

use crate::{
    analysis::{datetime::DateTimeFormat, infer::KindFlags, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::ColumnMeta,
    project_io::{ProjectBatchReader, PROJECT_BATCH_ROWS},
    value_utils::{json_kind, CellColumns},
};

use super::{analysis_values, AnalysisSource, DatetimeUse};

/// Replay the chosen column in source order without expanding dense selections.
pub(crate) struct AnalysisColumn<'a> {
    data: ColumnData<'a>,
    pub datetime_format: Option<DateTimeFormat>,
}

enum ColumnData<'a> {
    Series(&'a Series, &'a [usize]),
    Project {
        source: &'a AnalysisSource,
        field: &'a ColumnMeta,
        projection: Vec<String>,
        cached: Option<DataFrame>,
    },
}

pub(crate) struct ColumnCell<'a> {
    pub series: &'a Series,
    pub row: usize,
    pub source: usize,
    pub tag: u8,
}

impl<'a> AnalysisColumn<'a> {
    pub(crate) fn series(series: &'a Series, rows: &'a [usize]) -> Self {
        Self {
            data: ColumnData::Series(series, rows),
            datetime_format: None,
        }
    }

    pub(crate) fn len(&self) -> usize {
        match &self.data {
            ColumnData::Series(_, rows) => rows.len(),
            ColumnData::Project { source, .. } => source.rows.len(),
        }
    }

    /// The same source IDs, in the same order, as a full visit.
    pub(crate) fn source_rows(&self) -> Box<dyn Iterator<Item = usize> + '_> {
        match &self.data {
            ColumnData::Series(_, rows) => Box::new(rows.iter().copied()),
            ColumnData::Project { source, .. } => Box::new(source.rows.iter()),
        }
    }

    pub(crate) fn visit(
        &self,
        job: &JobContext,
        mut visit: impl FnMut(ColumnCell<'_>) -> Result<(), String>,
    ) -> Result<(), AppError> {
        self.batches(job, None, |series, tags, rows| {
            for (position, (row, source)) in rows.enumerate() {
                if position.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                let tag = tags.map_or(json_kind::CSV, |tags| tags[row]);
                visit(ColumnCell {
                    series,
                    row,
                    source,
                    tag,
                })
                .map_err(AppError::InvalidInput)?;
            }
            Ok(true)
        })
    }

    /// Replay only the batches that contain requested result positions.
    pub(crate) fn visit_positions<T>(
        &self,
        job: &JobContext,
        items: &[T],
        position: impl Fn(&T) -> usize,
        mut visit: impl FnMut(&Series, usize, &T) -> Result<(), String>,
    ) -> Result<(), AppError> {
        let mut positions = items.iter().map(position);
        let mut pending = items.iter();
        self.batches(job, Some(&mut positions), |series, _, rows| {
            for (index, ((row, _), item)) in rows.zip(&mut pending).enumerate() {
                if index.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                visit(series, row, item).map_err(AppError::InvalidInput)?;
            }
            Ok(true)
        })
    }

    fn batches(
        &self,
        job: &JobContext,
        positions: Option<&mut dyn Iterator<Item = usize>>,
        mut visit: impl FnMut(
            &Series,
            Option<&[u8]>,
            &mut dyn Iterator<Item = (usize, usize)>,
        ) -> Result<bool, AppError>,
    ) -> Result<(), AppError> {
        job.check_cancelled()?;
        match &self.data {
            ColumnData::Series(series, rows) => {
                let mut all = 0..rows.len();
                let mut ids = positions.unwrap_or(&mut all).map(|i| (rows[i], rows[i]));
                visit(series, None, &mut ids)?;
            }
            ColumnData::Project {
                source,
                field,
                projection,
                cached,
            } => {
                let mut batch =
                    |frame: &DataFrame, rows: &mut dyn Iterator<Item = (usize, usize)>| {
                        let series = analysis_values(frame, field)?;
                        let tags = json_kind::stored_tag_column(
                            frame,
                            source.meta.columns.len(),
                            field.order,
                        )?;
                        visit(series, tags.as_deref(), rows)
                    };
                let mut all = source.rows.iter().enumerate();
                let mut selected =
                    positions.map(|indices| indices.map(|pos| (pos, source.rows.at(pos))));
                let rows: &mut dyn Iterator<Item = (usize, usize)> = match &mut selected {
                    Some(rows) => rows,
                    None => &mut all,
                };
                if let Some(frame) = cached {
                    batch(frame, rows)?;
                } else {
                    source.visit_batches(projection, rows.map(|(_, id)| id), job, batch)?;
                }
            }
        }
        job.check_cancelled()
    }
}

/// Even a short selection can span many large row groups.
fn cache_selection(
    mut reader: ProjectBatchReader,
    mut ids: &[usize],
    job: &JobContext,
) -> Result<Option<DataFrame>, AppError> {
    const REPLAY_BYTES: usize = 8 * 1024 * 1024;
    // Check full columns before decoding. Sparse selections can still fit
    // even when their source groups are much larger.
    if ids.len() == reader.total_rows()
        && reader
            .projected_uncompressed_bytes()
            .is_some_and(|bytes| bytes > REPLAY_BYTES)
    {
        return Ok(None);
    }
    let mut output = reader.empty_frame()?;
    // Polars counts payload bytes but excludes the 16-byte Arrow string and binary views.
    let mut bytes = ids.len().saturating_mul(output.width()).saturating_mul(16);
    if bytes > REPLAY_BYTES {
        return Ok(None);
    }
    while let Some(part) = reader.next_selected_frame(&mut ids, job)? {
        bytes = bytes.saturating_add(part.estimated_size());
        if bytes > REPLAY_BYTES {
            return Ok(None);
        }
        output.vstack_mut(&part).map_err(anyhow::Error::from)?;
    }
    output.rechunk_mut();
    Ok(Some(output))
}

impl AnalysisSource {
    pub(in crate::ops) fn analyze_column<T>(
        mut self,
        column: &str,
        as_datetime: bool,
        datetime_use: DatetimeUse,
        job: &JobContext,
        analyze: impl FnOnce(&AnalysisColumn<'_>, ColumnKind) -> Result<T, AppError>,
    ) -> Result<T, AppError> {
        self.rows = self.rows.in_source_order(self.meta.total_records, job)?;
        job.check_cancelled()?;
        let field = self.meta.require_column(column)?;
        let datetime_format = self.meta.datetime_format(column)?;
        let datetime = as_datetime || datetime_format.is_some();
        // Explicit datetime parsing uses the stored value regardless of its JSON type.
        let projection = if datetime {
            vec![field.id.clone()]
        } else {
            CellColumns::projection(&self.meta, [field])
        };
        // Reuse original text for inference and endpoint labels. Histograms cache parsed times.
        let reuse_values = !datetime || matches!(datetime_use, DatetimeUse::WithLabels);
        let cached = if reuse_values
            && (self.rows.explicit().is_some() || self.rows.len() <= PROJECT_BATCH_ROWS)
        {
            let ids = self.rows.page(0..self.rows.len());
            cache_selection(self.selected_reader(&projection)?, &ids, job)?
        } else {
            None
        };
        job.check_cancelled()?;
        let input = AnalysisColumn {
            data: ColumnData::Project {
                source: &self,
                field,
                projection,
                cached,
            },
            datetime_format,
        };
        let kind = if datetime {
            ColumnKind::Datetime
        } else {
            self.infer_column_kind(&input, job)?
        };
        let result = analyze(&input, kind);
        job.check_cancelled()?;
        self.verify_revision()?;
        result
    }

    fn infer_column_kind(
        &self,
        column: &AnalysisColumn<'_>,
        job: &JobContext,
    ) -> Result<ColumnKind, AppError> {
        if self.rows.len() == self.meta.total_records {
            if let ColumnData::Project {
                field,
                cached: None,
                ..
            } = &column.data
            {
                if let Ok(Some(kind)) = super::cached_column_kind(&self.revision.path, &field.id) {
                    job.check_cancelled()?;
                    return Ok(kind);
                }
            }
        }
        let mut inferred = KindFlags::default();
        let mut null_dtype = false;
        column.batches(job, None, |series, tags, rows| {
            null_dtype = series.dtype() == &DataType::Null;
            let rows = rows.map(|(row, _)| row);
            if let Some(tags) = tags {
                inferred.observe_rows_tagged(series, tags, rows, job)?;
            } else {
                inferred.observe_rows(series, rows, job)?;
                if crate::analysis::infer::dtype_kind(series.dtype()).is_some() {
                    return Ok(false);
                }
            }
            Ok(inferred.nonblank_kind() != ColumnKind::String)
        })?;
        if inferred.nonblank_kind() == ColumnKind::Null
            && self.rows.len() < self.meta.total_records
            && !null_dtype
        {
            if let ColumnData::Project { field, .. } = &column.data {
                return self.source_column_kind(&field.id, job);
            }
        }
        Ok(inferred.finish())
    }
}

#[test]
fn a_replayed_column_cannot_publish_results_after_its_source_is_replaced() {
    use super::QuerySpec;
    use crate::{ops::projects::create_project, store::ProjectsStore};
    use std::fs;

    let root = tempfile::tempdir().unwrap();
    let csv = root.path().join("events.csv");
    let values = "2025-01-01T00:00:00Z\n".repeat(PROJECT_BATCH_ROWS + 1);
    fs::write(&csv, format!("ts\n{values}")).unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let payload = serde_json::from_value(serde_json::json!({"path": csv})).unwrap();
    let meta = create_project(&store, payload).unwrap().meta;
    let job = JobContext::none();
    let source = AnalysisSource::open(&store, meta.id, QuerySpec::default(), None, &job).unwrap();
    let path = source.revision.path.clone();
    let result = source.analyze_column(
        &meta.columns[0].id,
        true,
        DatetimeUse::WithLabels,
        &job,
        |input, _| {
            input.visit(&job, |_| Ok(()))?;
            let replacement = root.path().join("replacement.parquet");
            fs::copy(&path, &replacement).unwrap();
            fs::rename(replacement, &path).unwrap();
            input.visit_positions(&job, &[0], |&position| position, |_, _, _| Ok(()))
        },
    );
    assert!(matches!(result, Err(AppError::Conflict(_))));
}
