use std::{
    borrow::Cow,
    fs::File,
    io::{Cursor, Read, Seek, SeekFrom},
    ops::Range,
    path::Path,
};

use anyhow::{anyhow, Context, Result};
use polars::prelude::{ArrowSchema, DataFrame, DataType, IntoSeries, Series, StringChunked};
use polars_buffer::Buffer;
use polars_parquet::parquet::read::PageMetaData;
use polars_parquet::read::{
    column_iter_to_arrays, infer_schema, read_metadata, BasicDecompressor, Filter, PageReader,
    RowGroupMetadata,
};

use crate::jobs::JobContext;

#[cfg(feature = "test-support")]
use super::read_stats::{record_batch, record_group, record_io};

pub const PROJECT_BATCH_ROWS: usize = 8192;

struct TrackedFile(File);

impl Read for TrackedFile {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let count = self.0.read(bytes)?;
        #[cfg(feature = "test-support")]
        record_io(count);
        Ok(count)
    }
}

impl Seek for TrackedFile {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.0.seek(position)
    }
}

/// A bounded frame and its original, zero-based file-row offset.
#[derive(Debug)]
pub struct ProjectBatch {
    pub offset: usize,
    pub frame: DataFrame,
}

struct SelectedGroup {
    start: usize,
    end: usize,
    batches: Batches,
    metadata: RowGroupMetadata,
}

// Keep full scans lazy, even when a footer claims a very large row count.
enum Batches {
    Contiguous(Range<usize>),
    Selected(Vec<Range<usize>>),
}

impl Batches {
    fn len(&self) -> usize {
        match self {
            Self::Contiguous(range) => range.len().div_ceil(PROJECT_BATCH_ROWS),
            Self::Selected(batches) => batches.len(),
        }
    }

    fn get(&self, index: usize) -> Option<Range<usize>> {
        match self {
            Self::Contiguous(range) => {
                let start = range.clone().step_by(PROJECT_BATCH_ROWS).nth(index)?;
                Some(start..start.saturating_add(PROJECT_BATCH_ROWS).min(range.end))
            }
            Self::Selected(batches) => batches.get(index).cloned(),
        }
    }

    fn covering(&self, row: usize) -> Option<(usize, Range<usize>)> {
        let index = match self {
            Self::Contiguous(range) => row.checked_sub(range.start)? / PROJECT_BATCH_ROWS,
            Self::Selected(batches) => batches.partition_point(|range| range.end <= row),
        };
        let range = self.get(index)?;
        range.contains(&row).then_some((index, range))
    }
}

struct CompressedColumn {
    metadata: PageMetaData,
    bytes: Buffer<u8>,
}

struct ActiveGroup {
    /// One entry per projected Arrow field, including all leaves of nested fields.
    columns: Vec<Vec<CompressedColumn>>,
    next_batch: usize,
}

/// Projected, row-group-selective Parquet iteration, retaining one compressed
/// row group and at most one decoded 8,192-row batch inside this reader.
///
/// Row-group selection uses file offsets without decoding row IDs or values.
/// Flat project columns are decoded with a range filter, never by slicing a
/// decoded full row group. Parquet dictionaries and individual decompressed
/// pages are decoder workspace in addition to that output batch.
pub struct ProjectBatchReader {
    file: TrackedFile,
    schema: ArrowSchema,
    groups: Vec<SelectedGroup>,
    group_index: usize,
    active: Option<ActiveGroup>,
    total_rows: usize,
    finished: bool,
}

impl ProjectBatchReader {
    pub fn open(path: &Path, columns: &[String]) -> Result<Self> {
        Self::for_range(path, columns, 0, usize::MAX)
    }

    /// Decode only the overlap with the half-open original row range.
    pub fn for_range(path: &Path, columns: &[String], start: usize, end: usize) -> Result<Self> {
        Self::select(path, columns, |group| {
            Batches::Contiguous(group.start.max(start)..group.end.min(end))
        })
    }

    /// Trim excluded runs at group boundaries, skipping fully excluded groups.
    pub(crate) fn excluding(path: &Path, columns: &[String], excluded: &[usize]) -> Result<Self> {
        Self::select(path, columns, |mut group| {
            let first = excluded.partition_point(|&id| id < group.start);
            let last = excluded.partition_point(|&id| id < group.end);
            let mut missing = &excluded[first..last];
            if missing.len() == group.len() {
                return Batches::Contiguous(0..0);
            }
            while missing.first() == Some(&group.start) {
                group.start += 1;
                missing = &missing[1..];
            }
            while missing.last() == Some(&(group.end - 1)) {
                group.end -= 1;
                missing = &missing[..missing.len() - 1];
            }
            Batches::Contiguous(group)
        })
    }

    /// Bound each batch by its first and last requested IDs. Nearby hits share
    /// a decode, while empty batches and unrelated prefixes are skipped.
    pub fn for_rows(path: &Path, columns: &[String], rows: &[usize]) -> Result<Self> {
        let (reader, _) = Self::plan_rows(path, columns, rows)?;
        Ok(reader)
    }

    pub(super) fn plan_rows<'a>(
        path: &Path,
        columns: &[String],
        rows: &'a [usize],
    ) -> Result<(Self, Cow<'a, [usize]>)> {
        let mut sorted = Cow::Borrowed(rows);
        if !rows.is_sorted_by(|a, b| a < b) {
            let ids = sorted.to_mut();
            ids.sort_unstable();
            ids.dedup();
        }
        let reader = Self::select(path, columns, |group| {
            let first = sorted.partition_point(|&row| row < group.start);
            let last = sorted.partition_point(|&row| row < group.end);
            let mut pending = &sorted[first..last];
            let mut batches = Vec::new();
            while let Some(&start) = pending.first() {
                let limit = start.saturating_add(PROJECT_BATCH_ROWS);
                let count = pending.partition_point(|&row| row < limit);
                batches.push(start..pending[count - 1] + 1);
                pending = &pending[count..];
            }
            Batches::Selected(batches)
        })?;
        Ok((reader, sorted))
    }

    fn select(
        path: &Path,
        columns: &[String],
        mut plan: impl FnMut(Range<usize>) -> Batches,
    ) -> Result<Self> {
        let mut file = TrackedFile(super::open_data_file(path)?);
        let metadata = read_metadata(&mut file).context("failed to read Parquet footer")?;
        let full_schema = infer_schema(&metadata).context("failed to infer Parquet schema")?;
        let schema = columns
            .iter()
            .map(|name| {
                full_schema
                    .get(name)
                    .cloned()
                    .map(|field| (field.name.clone(), field))
                    .ok_or_else(|| anyhow!("Column not found: {name}"))
            })
            .collect::<Result<ArrowSchema>>()?;
        let mut groups = Vec::new();
        let mut offset = 0usize;
        for group in metadata.row_groups {
            let end = offset
                .checked_add(group.num_rows())
                .filter(|&end| end <= metadata.num_rows)
                .context("Parquet row groups exceed the file row count")?;
            let batches = plan(offset..end);
            if !schema.is_empty() && batches.len() > 0 {
                groups.push(SelectedGroup {
                    start: offset,
                    end,
                    batches,
                    metadata: group,
                });
            }
            offset = end;
        }
        anyhow::ensure!(offset == metadata.num_rows, "Incomplete Parquet row groups");
        Ok(Self {
            file,
            schema,
            groups,
            group_index: 0,
            active: None,
            total_rows: metadata.num_rows,
            finished: false,
        })
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Footer estimate for whole projected groups. Dictionary encoding can
    /// make this smaller than the decoded values, so it is only a hint.
    pub(crate) fn projected_uncompressed_bytes(&self) -> Option<usize> {
        let mut bytes = 0usize;
        for group in &self.groups {
            for name in self.schema.iter_names() {
                for chunk in group.metadata.columns_under_root_iter(name.as_str())? {
                    bytes = bytes.checked_add(chunk.uncompressed_size().try_into().ok()?)?;
                }
            }
        }
        Some(bytes)
    }

    /// An empty frame retaining the requested column order and logical dtypes.
    pub fn empty_frame(&self) -> Result<DataFrame> {
        let columns = self
            .schema
            .iter_values()
            .map(|field| {
                Series::new_empty(field.name.clone(), &DataType::from_arrow_field(field)).into()
            })
            .collect();
        Ok(DataFrame::new(0, columns)?)
    }

    /// Consume sorted source IDs one batch at a time, skipping batches without hits.
    pub(crate) fn next_selected<'a>(
        &mut self,
        pending: &mut &'a [usize],
        job: &JobContext,
    ) -> Result<Option<(ProjectBatch, &'a [usize])>> {
        let Some(&first) = pending.first() else {
            return Ok(None);
        };
        let batch = self.batch_at_row(first, job)?;
        let end = batch.offset + batch.frame.height();
        let count = pending.partition_point(|&id| id < end);
        let (selected, rest) = pending.split_at(count);
        *pending = rest;
        Ok(Some((batch, selected)))
    }

    /// Decode the planned batch covering a selected row. Keep the projected
    /// compressed group when the caller moves between batches within it.
    pub(crate) fn batch_at_row(&mut self, row: usize, job: &JobContext) -> Result<ProjectBatch> {
        job.check_cancelled()?;
        let (index, batch, _) = self.batch_location(row)?;
        if self.active.is_none() || self.group_index != index + 1 {
            self.active = None;
            self.group_index = index;
            self.load_next_group(Some(job))?;
        }
        let active = self
            .active
            .as_mut()
            .context("Missing projected Parquet group")?;
        active.next_batch = batch;
        self.read_next(Some(job))?
            .context("Missing projected Parquet batch")
    }

    /// Allow boundary swaps and timestamp ties in otherwise ordered logs.
    pub(crate) fn can_stream_in_order(&self, rows: &[usize], job: &JobContext) -> Result<bool> {
        let batches: usize = self.groups.iter().map(|group| group.batches.len()).sum();
        let mut batch_budget = batches.saturating_mul(3);
        let mut group_budget = self.groups.len().saturating_mul(3);
        let mut active = None;
        let mut range = 0..0;
        for (position, &row) in rows.iter().enumerate() {
            if position.is_multiple_of(1024) {
                job.check_cancelled()?;
            }
            if !range.contains(&row) {
                if batch_budget == 0 {
                    return Ok(false);
                }
                batch_budget -= 1;
                let (index, _, next) = self.batch_location(row)?;
                if active.replace(index) != Some(index) {
                    if group_budget == 0 {
                        return Ok(false);
                    }
                    group_budget -= 1;
                }
                range = next;
            }
        }
        Ok(true)
    }

    fn batch_location(&self, row: usize) -> Result<(usize, usize, Range<usize>)> {
        let index = self.groups.partition_point(|group| group.end <= row);
        let (batch, range) = self
            .groups
            .get(index)
            .and_then(|group| group.batches.covering(row))
            .context("Requested row is outside the projected Parquet groups")?;
        Ok((index, batch, range))
    }

    /// Checks cancellation before every row-group I/O and decoded batch.
    pub fn next_with_job(&mut self, job: &JobContext) -> Option<Result<ProjectBatch>> {
        self.next_impl(Some(job))
    }

    fn next_impl(&mut self, job: Option<&JobContext>) -> Option<Result<ProjectBatch>> {
        if self.finished {
            return None;
        }
        match self.read_next(job) {
            Ok(Some(batch)) => Some(Ok(batch)),
            Ok(None) => {
                self.finished = true;
                None
            }
            Err(error) => {
                self.finished = true;
                Some(Err(error))
            }
        }
    }

    fn read_next(&mut self, job: Option<&JobContext>) -> Result<Option<ProjectBatch>> {
        loop {
            if let Some(job) = job {
                job.check_cancelled()?;
            }
            if let Some(active) = &mut self.active {
                let group = &self.groups[self.group_index - 1];
                if let Some(range) = group.batches.get(active.next_batch) {
                    let start = range.start - group.start;
                    let end = range.end - group.start;
                    let columns = self
                        .schema
                        .iter_values()
                        .zip(&active.columns)
                        .map(|(field, chunks)| {
                            if let Some(job) = job {
                                job.check_cancelled()?;
                            }
                            // Recreate page iterators over shared compressed buffers. Range
                            // pushdown skips preceding flat pages without decoding their
                            // values, and only materializes this batch's selected rows.
                            let (pages, types): (Vec<_>, Vec<_>) = chunks
                                .iter()
                                .map(|chunk| {
                                    let pages = PageReader::new_with_page_meta(
                                        Cursor::new(chunk.bytes.clone()),
                                        chunk.metadata.clone(),
                                        Vec::new(),
                                        usize::MAX,
                                    );
                                    (
                                        BasicDecompressor::new(pages, Vec::new()),
                                        &chunk.metadata.descriptor.primitive_type,
                                    )
                                })
                                .unzip();
                            let (arrays, _) = column_iter_to_arrays(
                                pages,
                                types,
                                field.clone(),
                                Some(Filter::new_ranged(start, end)),
                            )
                            .context("failed to decode Parquet batch")?;
                            let series = Series::try_from((field, arrays))?;
                            // Partial StringView batches can retain the whole dictionary.
                            // Compact their buffers directly; full physical groups already
                            // fit the batch bound and need no second copy of their text.
                            let series = if start != 0 || range.end != group.end {
                                if let Ok(strings) = series.str() {
                                    StringChunked::from_chunk_iter(
                                        field.name.clone(),
                                        strings.downcast_iter().map(|array| array.clone().gc()),
                                    )
                                    .into_series()
                                } else {
                                    series
                                }
                            } else {
                                series
                            };
                            Ok(series.into())
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let frame = DataFrame::new(end - start, columns)?;
                    #[cfg(feature = "test-support")]
                    record_batch(frame.height());
                    active.next_batch += 1;
                    return Ok(Some(ProjectBatch {
                        offset: range.start,
                        frame,
                    }));
                }
                self.active = None;
            }
            if !self.load_next_group(job)? {
                return Ok(None);
            }
        }
    }

    fn load_next_group(&mut self, job: Option<&JobContext>) -> Result<bool> {
        let Some(group) = self.groups.get(self.group_index) else {
            return Ok(false);
        };
        #[cfg(feature = "test-support")]
        let mut bytes_read = 0;
        let columns = self
            .schema
            .iter_values()
            .map(|field| {
                group
                    .metadata
                    .columns_under_root_iter(field.name.as_str())
                    .ok_or_else(|| anyhow!("Column not found in row group: {}", field.name))?
                    .map(|column| {
                        if let Some(job) = job {
                            job.check_cancelled()?;
                        }
                        let range = column.byte_range();
                        let length = usize::try_from(range.end - range.start)?;
                        let mut bytes = vec![0; length];
                        self.file.seek(SeekFrom::Start(range.start))?;
                        self.file
                            .read_exact(&mut bytes)
                            .context("failed to read projected Parquet column")?;
                        #[cfg(feature = "test-support")]
                        {
                            bytes_read += length as u64;
                        }
                        Ok(CompressedColumn {
                            metadata: column.into(),
                            bytes: bytes.into(),
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        self.group_index += 1;
        #[cfg(feature = "test-support")]
        record_group(bytes_read);
        self.active = Some(ActiveGroup {
            columns,
            next_batch: 0,
        });
        Ok(true)
    }
}

impl Iterator for ProjectBatchReader {
    type Item = Result<ProjectBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_impl(None)
    }
}
