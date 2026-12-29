use std::cell::OnceCell;

use polars::prelude::{DataFrame, DataType, Series};

use crate::{
    analysis::{datetime::DateTimeFormat, infer::KindFlags, ColumnKind},
    error::AppError,
    jobs::JobContext,
    models::ColumnMeta,
    project_io::{ProjectBatchReader, PROJECT_BATCH_ROWS},
    value_utils::{json_kind, CellColumns},
};

use super::{analysis_values, AnalysisSource};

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
        replay: OnceCell<Option<DataFrame>>,
    },
}

enum Scan<'a> {
    Stream,
    ForReplay,
    Positions(&'a mut dyn Iterator<Item = usize>),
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
        visit: impl FnMut(ColumnCell<'_>) -> Result<(), String>,
    ) -> Result<(), AppError> {
        self.visit_cells(job, Scan::Stream, visit)
    }

    pub(crate) fn visit_for_replay(
        &self,
        job: &JobContext,
        visit: impl FnMut(ColumnCell<'_>) -> Result<(), String>,
    ) -> Result<(), AppError> {
        self.visit_cells(job, Scan::ForReplay, visit)
    }

    fn visit_cells(
        &self,
        job: &JobContext,
        scan: Scan<'_>,
        mut visit: impl FnMut(ColumnCell<'_>) -> Result<(), String>,
    ) -> Result<(), AppError> {
        self.batches(job, scan, |series, tags, rows| {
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
        self.batches(job, Scan::Positions(&mut positions), |series, _, rows| {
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
        scan: Scan<'_>,
        mut visit: impl FnMut(
            &Series,
            Option<&[u8]>,
            &mut dyn Iterator<Item = (usize, usize)>,
        ) -> Result<bool, AppError>,
    ) -> Result<(), AppError> {
        job.check_cancelled()?;
        let (positions, for_replay) = match scan {
            Scan::Stream => (None, false),
            Scan::ForReplay => (None, true),
            Scan::Positions(indices) => (Some(indices), false),
        };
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
                replay,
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
                let capture = for_replay && replay.get().is_none();
                let mut all = source.rows.iter().enumerate();
                let mut selected =
                    positions.map(|indices| indices.map(|pos| (pos, source.rows.at(pos))));
                let rows: &mut dyn Iterator<Item = (usize, usize)> = match &mut selected {
                    Some(rows) => rows,
                    None => &mut all,
                };
                if let Some(Some(frame)) = replay.get() {
                    batch(frame, rows)?;
                } else if capture {
                    let ids = source.rows.page(0..source.rows.len());
                    let frame = visit_and_cache(
                        source.selected_reader(projection, job)?,
                        &ids,
                        job,
                        batch,
                    )?;
                    let _ = replay.set(frame);
                } else {
                    source.visit_batches(projection, rows.map(|(_, id)| id), job, batch)?;
                }
            }
        }
        job.check_cancelled()
    }
}

/// Feed the first pass directly. Overflow only disables subsequent in-memory replays.
fn visit_and_cache(
    mut reader: ProjectBatchReader,
    mut ids: &[usize],
    job: &JobContext,
    mut visit: impl FnMut(
        &DataFrame,
        &mut dyn Iterator<Item = (usize, usize)>,
    ) -> Result<bool, AppError>,
) -> Result<Option<DataFrame>, AppError> {
    const REPLAY_BYTES: usize = 8 * 1024 * 1024;
    let frame = reader.empty_frame()?;
    // Polars excludes the 16-byte Arrow string and binary views from its payload size.
    let mut bytes = ids.len().saturating_mul(frame.width()).saturating_mul(16);
    let large_column = ids.len() == reader.total_rows()
        && reader
            .projected_uncompressed_bytes()
            .is_some_and(|size| size > REPLAY_BYTES);
    let mut output = (!large_column && bytes <= REPLAY_BYTES).then_some(frame);
    while let Some((batch, selected)) = reader.next_selected(&mut ids, job)? {
        let mut rows = selected.iter().map(|&row| (row - batch.offset, row));
        if !visit(&batch.frame, &mut rows)? {
            return Ok(None);
        }
        if let Some(frame) = &mut output {
            let part = batch.selected_frame(selected)?;
            bytes = bytes.saturating_add(part.estimated_size());
            if bytes > REPLAY_BYTES {
                output = None;
            } else {
                frame.vstack_mut(&part).map_err(anyhow::Error::from)?;
            }
        }
    }
    if let Some(frame) = &mut output {
        frame.rechunk_mut();
    }
    Ok(output)
}

impl AnalysisSource {
    pub(in crate::ops) fn analyze_column<T>(
        mut self,
        column: &str,
        as_datetime: bool,
        job: &JobContext,
        analyze: impl FnOnce(&AnalysisColumn<'_>, ColumnKind) -> Result<T, AppError>,
    ) -> Result<T, AppError> {
        self.rows = self.rows.in_source_order(self.meta.total_records, job)?;
        job.check_cancelled()?;
        let field = self.meta.require_column(column)?;
        let datetime_format = self.meta.datetime_format(column)?;
        let known = if as_datetime || datetime_format.is_some() {
            Some(ColumnKind::Datetime)
        } else {
            // String and float profiles may contain a more specific type after filtering.
            super::cached_column_kind(&self.revision.path, column)
                .ok()
                .flatten()
                .filter(|kind| {
                    self.rows.len() == self.meta.total_records
                        || matches!(
                            kind,
                            ColumnKind::Datetime | ColumnKind::Int | ColumnKind::Null
                        )
                })
        };
        job.check_cancelled()?;
        let datetime = known == Some(ColumnKind::Datetime);
        let projection = if datetime {
            vec![field.id.clone()]
        } else {
            CellColumns::projection(&self.meta, [field])
        };
        let replay = if self.rows.explicit().is_some() || self.rows.len() <= PROJECT_BATCH_ROWS {
            OnceCell::new()
        } else {
            OnceCell::from(None)
        };
        let input = AnalysisColumn {
            data: ColumnData::Project {
                source: &self,
                field,
                projection,
                replay,
            },
            datetime_format,
        };
        let kind = match known {
            Some(kind) => kind,
            None => self.infer_column_kind(&input, job)?,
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
        let mut inferred = KindFlags::default();
        let mut null_dtype = false;
        column.batches(job, Scan::ForReplay, |series, tags, rows| {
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

#[cfg(test)]
mod tests {
    use super::super::{MatchScope, QuerySpec};
    use super::*;
    use crate::{
        analysis::histogram::HistogramSpec, models::ProjectMeta, ops::projects::create_project,
        store::ProjectsStore,
    };
    use std::fs;

    fn import(csv: &str) -> (tempfile::TempDir, ProjectsStore, ProjectMeta) {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("events.csv");
        fs::write(&path, csv).unwrap();
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let payload = serde_json::from_value(serde_json::json!({"path": path})).unwrap();
        let meta = create_project(&store, payload).unwrap().meta;
        (root, store, meta)
    }

    fn retained(input: &AnalysisColumn<'_>) -> bool {
        let ColumnData::Project { replay, .. } = &input.data else {
            unreachable!()
        };
        matches!(replay.get(), Some(Some(_)))
    }

    #[test]
    fn numeric_histograms_only_retain_known_values_for_automatic_bounds() {
        let (_root, store, meta) = import("int,float\n1,1.5\n2,2.5\n");
        let job = JobContext::none();
        for column in &meta.columns {
            for range in [None, Some(("0", "3"))] {
                let source = AnalysisSource::open(
                    &store,
                    meta.id,
                    QuerySpec::default(),
                    MatchScope::Aggregate(None),
                    &job,
                )
                .unwrap();
                source
                    .analyze_column(&column.id, false, &job, |input, kind| {
                        let histogram = HistogramSpec {
                            column: &column.id,
                            kind,
                            buckets: 1,
                            range,
                            focus: false,
                            tag_breakdown: false,
                        }
                        .build(input, &Default::default(), &job)?;
                        assert_eq!(histogram.buckets[0].count, 2);
                        assert_eq!(retained(input), range.is_none());
                        Ok(())
                    })
                    .unwrap();
            }
        }
    }

    #[test]
    fn a_replayed_column_cannot_publish_results_after_its_source_is_replaced() {
        for (rows, cached) in [(2, true), (PROJECT_BATCH_ROWS + 1, false)] {
            let values = "2025-01-01T00:00:00Z\n".repeat(rows);
            let (root, store, meta) = import(&format!("ts\n{values}"));
            let job = JobContext::none();
            let source = AnalysisSource::open(
                &store,
                meta.id,
                QuerySpec::default(),
                MatchScope::Aggregate(None),
                &job,
            )
            .unwrap();
            let path = source.revision.path.clone();
            let result = source.analyze_column(&meta.columns[0].id, true, &job, |input, _| {
                input.visit_for_replay(&job, |_| Ok(()))?;
                assert_eq!(retained(input), cached);
                let replacement = root.path().join("replacement.parquet");
                fs::copy(&path, &replacement).unwrap();
                fs::rename(replacement, &path).unwrap();
                input.visit_positions(&job, &[0], |&position| position, |_, _, _| Ok(()))
            });
            assert!(matches!(result, Err(AppError::Conflict(_))));
        }
    }
}
