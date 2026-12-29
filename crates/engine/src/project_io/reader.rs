use std::{
    borrow::Cow,
    fs::File,
    io::{Cursor, Read, Seek, SeekFrom},
    ops::Range,
    path::Path,
    sync::Arc,
};

use anyhow::{anyhow, Context, Result};
use polars::prelude::{ArrowSchema, DataFrame, DataType, IntoSeries, Series, StringChunked};
use polars_buffer::Buffer;
use polars_parquet::parquet::read::PageMetaData;
use polars_parquet::read::{
    column_iter_to_arrays, BasicDecompressor, Filter, PageReader, RowGroupMetadata,
};

use crate::jobs::JobContext;

mod batches;
use batches::Batches;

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
    metadata: Arc<RowGroupMetadata>,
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

fn open_with_footer(path: &Path) -> Result<(TrackedFile, super::footer::Entry)> {
    let mut file = TrackedFile(super::open_data_file(path)?);
    let entry = super::footer::load(&mut file).context("failed to read Parquet footer")?;
    Ok((file, entry))
}

fn uncompressed_bytes<'a>(
    group: &RowGroupMetadata,
    columns: impl Iterator<Item = &'a str>,
) -> Option<usize> {
    let mut bytes = 0usize;
    for name in columns {
        for chunk in group.columns_under_root_iter(name)? {
            bytes = bytes.checked_add(chunk.uncompressed_size().try_into().ok()?)?;
        }
    }
    Some(bytes)
}

pub(crate) fn prefer_json_projection(
    path: &Path,
    columns: &std::collections::HashSet<&str>,
) -> Result<bool> {
    let (_, entry) = open_with_footer(path)?;
    // A decoded Arrow string view takes 16 bytes even for a missing field.
    let mut cells = entry
        .header
        .num_rows
        .saturating_mul(columns.len())
        .saturating_mul(16);
    let mut records = 0usize;
    for group in entry.groups()?.iter() {
        let fields = columns.iter().copied().chain([super::INTERNAL_JSON_TYPES]);
        let Some(projected) = uncompressed_bytes(group, fields) else {
            return Ok(false);
        };
        let Some(original) = uncompressed_bytes(group, [super::INTERNAL_ORIGINAL].into_iter())
        else {
            return Ok(false);
        };
        cells = cells.saturating_add(projected);
        records = records.saturating_add(original);
    }
    Ok(cells < records)
}

impl ProjectBatchReader {
    pub fn open(path: &Path, columns: &[String]) -> Result<Self> {
        Self::for_range(path, columns, 0, usize::MAX)
    }

    /// Decode only the overlap with the half-open original row range.
    pub fn for_range(path: &Path, columns: &[String], start: usize, end: usize) -> Result<Self> {
        Self::select(path, columns, |group| {
            Ok(Batches::Contiguous(
                group.start.max(start)..group.end.min(end),
            ))
        })
    }

    /// Trim excluded runs at group boundaries, skipping fully excluded groups.
    pub(crate) fn excluding(path: &Path, columns: &[String], excluded: &[usize]) -> Result<Self> {
        Self::select(path, columns, |group| {
            Ok(Batches::excluding(group, excluded))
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
        let reader = Self::for_sorted_rows(path, columns, &sorted)?;
        Ok((reader, sorted))
    }

    pub(crate) fn for_sorted_rows(path: &Path, columns: &[String], rows: &[usize]) -> Result<Self> {
        Self::select(path, columns, |group| Ok(Batches::for_rows(group, rows)))
    }

    /// Plan reads in source order without copying or sorting the displayed IDs.
    pub(crate) fn for_bitmap<I: DoubleEndedIterator<Item = Range<usize>>>(
        path: &Path,
        columns: &[String],
        spans: impl Fn(Range<usize>) -> I,
        job: &JobContext,
    ) -> Result<Self> {
        Self::select(path, columns, |group| {
            Batches::for_bitmap(group, &spans, job)
        })
    }

    fn select(
        path: &Path,
        columns: &[String],
        mut plan: impl FnMut(Range<usize>) -> Result<Batches>,
    ) -> Result<Self> {
        let (file, entry) = open_with_footer(path)?;
        let schema = columns
            .iter()
            .map(|name| {
                entry
                    .header
                    .fields
                    .get(name)
                    .cloned()
                    .map(|field| (field.name.clone(), field))
                    .ok_or_else(|| anyhow!("Column not found: {name}"))
            })
            .collect::<Result<ArrowSchema>>()?;
        let total_rows = entry.header.num_rows;
        let mut groups = Vec::new();
        let mut offset = 0usize;
        for group in entry.groups()?.iter() {
            let end = offset
                .checked_add(group.num_rows())
                .filter(|&end| end <= total_rows)
                .context("Parquet row groups exceed the file row count")?;
            let batches = plan(offset..end)?;
            if !schema.is_empty() && batches.len() > 0 {
                groups.push(SelectedGroup {
                    start: offset,
                    end,
                    batches,
                    metadata: Arc::clone(group),
                });
            }
            offset = end;
        }
        anyhow::ensure!(offset == total_rows, "Incomplete Parquet row groups");
        Ok(Self {
            file,
            schema,
            groups,
            group_index: 0,
            active: None,
            total_rows,
            finished: false,
        })
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Footer estimate for whole projected groups. Dictionary encoding can
    /// make this smaller than the decoded values, so it is only a hint.
    pub(crate) fn projected_uncompressed_bytes(&self) -> Option<usize> {
        self.groups.iter().try_fold(0usize, |total, group| {
            let names = self.schema.iter_names().map(|name| name.as_str());
            total.checked_add(uncompressed_bytes(&group.metadata, names)?)
        })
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
