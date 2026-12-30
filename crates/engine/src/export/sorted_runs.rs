//! Byte- and row-bounded external ordering for already-encoded output records.
use crate::{error::AppError, jobs::JobContext};
use anyhow::Context;
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::File,
    io::{BufRead, BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};
const RUN_BYTES: usize = 8 * 1024 * 1024;
// Entries occupy at most 65,536 * 24 = 1.5 MiB. Source decode batches
// remain 8,192 rows; run payloads retain the independent 8 MiB bound.
const RUN_ROWS: usize = 65_536;
const FAN_IN: usize = 32;
const COPY_CHUNK_BYTES: usize = 1024 * 1024;

pub(crate) struct ExternalSorter {
    directory: PathBuf,
    runs: Vec<PathBuf>,
    bytes: Vec<u8>,
    entries: Vec<(u64, usize, usize)>,
}
impl ExternalSorter {
    pub fn new(directory: &Path) -> Result<Self, AppError> {
        std::fs::create_dir(directory).context("failed to create sort workspace")?;
        Ok(Self {
            directory: directory.into(),
            runs: Vec::new(),
            bytes: Vec::new(),
            entries: Vec::new(),
        })
    }
    pub fn push(&mut self, key: u64, bytes: &[u8], job: &JobContext) -> Result<(), AppError> {
        // A single oversized encoded record becomes a run directly. Do not
        // duplicate it into the ordinary run buffer or retain its allocation.
        if bytes.len() > RUN_BYTES {
            self.flush(job)?;
            let path = self.directory.join(format!("run-{}", self.runs.len()));
            let mut output =
                BufWriter::new(File::create(&path).context("failed to create oversized run")?);
            write_header(&mut output, key, bytes.len() as u64)?;
            for chunk in bytes.chunks(COPY_CHUNK_BYTES) {
                job.check_cancelled()?;
                output
                    .write_all(chunk)
                    .context("failed to write oversized record")?;
            }
            output.flush().context("failed to flush oversized run")?;
            self.runs.push(path);
            return Ok(());
        }
        if !self.entries.is_empty()
            && (self.bytes.len().saturating_add(bytes.len()) > RUN_BYTES
                || self.entries.len() >= RUN_ROWS)
        {
            self.flush(job)?;
        }
        let start = self.bytes.len();
        let needed = start + bytes.len();
        if needed > self.bytes.capacity() {
            let mut capacity = self.bytes.capacity().max(64 * 1024);
            while capacity < needed {
                capacity = (capacity * 2).min(RUN_BYTES);
            }
            self.bytes.reserve_exact(capacity - self.bytes.len());
        }
        self.bytes.extend_from_slice(bytes);
        self.entries.push((key, start, bytes.len()));
        Ok(())
    }
    fn sort_run(&mut self, job: &JobContext) -> Result<(), AppError> {
        job.check_cancelled()?;
        // Offsets preserve input order for equal keys. The merge breaks ties by run index.
        self.entries.sort_unstable();
        Ok(())
    }
    fn flush(&mut self, job: &JobContext) -> Result<(), AppError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        self.sort_run(job)?;
        let path = self.directory.join(format!("run-{}", self.runs.len()));
        let mut output = BufWriter::new(File::create(&path).context("failed to create sort run")?);
        for (position, &(key, start, len)) in self.entries.iter().enumerate() {
            if position % 1024 == 0 {
                job.check_cancelled()?;
            }
            write_header(&mut output, key, len as u64)?;
            output
                .write_all(&self.bytes[start..start + len])
                .context("failed to write sort run")?;
        }
        output.flush().context("failed to flush sort run")?;
        self.runs.push(path);
        self.bytes.clear();
        self.entries.clear();
        Ok(())
    }
    pub fn finish(mut self, job: &JobContext) -> Result<SortedRecords, AppError> {
        if self.runs.is_empty() {
            self.sort_run(job)?;
            return Ok(SortedRecords::Memory {
                bytes: self.bytes,
                entries: self.entries.into_iter(),
            });
        }
        self.flush(job)?;
        let mut pass = 0;
        while self.runs.len() > FAN_IN {
            let mut next = Vec::new();
            for (index, group) in self.runs.chunks(FAN_IN).enumerate() {
                job.check_cancelled()?;
                let path = self.directory.join(format!("merge-{pass}-{index}"));
                let mut output =
                    BufWriter::new(File::create(&path).context("failed to create merged run")?);
                let mut records = SortedRecords::open(group)?;
                while records.write_next(&mut output, true, job)?.is_some() {}
                output.flush().context("failed to flush merged run")?;
                drop(records);
                for path in group {
                    std::fs::remove_file(path).context("failed to remove consumed sort run")?;
                }
                next.push(path);
            }
            self.runs = next;
            pass += 1;
        }
        SortedRecords::open(&self.runs)
    }
}

fn write_header(output: &mut impl Write, key: u64, len: u64) -> Result<(), AppError> {
    output
        .write_all(&key.to_le_bytes())
        .context("failed to write sort key")?;
    output
        .write_all(&len.to_le_bytes())
        .context("failed to write sort length")?;
    Ok(())
}
fn read_header(input: &mut impl Read) -> Result<Option<(u64, u64)>, AppError> {
    let mut first = [0u8; 1];
    if input.read(&mut first).context("failed to read sort run")? == 0 {
        return Ok(None);
    }
    let mut key = [0u8; 8];
    key[0] = first[0];
    input
        .read_exact(&mut key[1..])
        .context("truncated sort key")?;
    let mut len = [0u8; 8];
    input
        .read_exact(&mut len)
        .context("truncated sort length")?;
    Ok(Some((u64::from_le_bytes(key), u64::from_le_bytes(len))))
}

fn copy_record(
    input: &mut dyn BufRead,
    output: &mut dyn Write,
    len: u64,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut remaining = len;
    while remaining > 0 {
        let buffer = input.fill_buf().context("failed to read sorted record")?;
        if buffer.is_empty() {
            return Err(AppError::Message("Truncated sorted record.".into()));
        }
        let take = remaining.min(buffer.len().min(COPY_CHUNK_BYTES) as u64) as usize;
        output
            .write_all(&buffer[..take])
            .context("failed to merge sorted record")?;
        input.consume(take);
        remaining -= take as u64;
        if len > COPY_CHUNK_BYTES as u64 {
            job.check_cancelled()?;
        }
    }
    Ok(())
}

pub(crate) enum SortedRecords {
    Memory {
        bytes: Vec<u8>,
        entries: std::vec::IntoIter<(u64, usize, usize)>,
    },
    // Only run headers are retained in the heap, regardless of record size.
    Merge {
        readers: Vec<BufReader<File>>,
        heap: BinaryHeap<Reverse<(u64, usize, u64)>>,
    },
}
impl SortedRecords {
    fn open(paths: &[PathBuf]) -> Result<Self, AppError> {
        let mut readers = Vec::with_capacity(paths.len());
        let mut heap = BinaryHeap::with_capacity(paths.len());
        for (index, path) in paths.iter().enumerate() {
            let mut reader = BufReader::new(File::open(path).context("failed to open sort run")?);
            if let Some((key, len)) = read_header(&mut reader)? {
                heap.push(Reverse((key, index, len)));
            }
            readers.push(reader);
        }
        Ok(Self::Merge { readers, heap })
    }
    fn read_next<T>(
        &mut self,
        job: &JobContext,
        read: impl FnOnce(u64, u64, &mut dyn BufRead) -> Result<T, AppError>,
    ) -> Result<Option<T>, AppError> {
        job.check_cancelled()?;
        match self {
            Self::Memory { bytes, entries } => {
                let Some((key, start, len)) = entries.next() else {
                    return Ok(None);
                };
                read(key, len as u64, &mut &bytes[start..start + len]).map(Some)
            }
            Self::Merge { readers, heap } => {
                let Some(Reverse((key, index, len))) = heap.pop() else {
                    return Ok(None);
                };
                let input = &mut readers[index];
                let result = read(key, len, input)?;
                if let Some((key, len)) = read_header(input)? {
                    heap.push(Reverse((key, index, len)));
                }
                Ok(Some(result))
            }
        }
    }
    pub fn write_next(
        &mut self,
        output: &mut impl Write,
        header: bool,
        job: &JobContext,
    ) -> Result<Option<u64>, AppError> {
        self.read_next(job, |key, len, input| {
            if header {
                write_header(output, key, len)?;
            }
            copy_record(input, output, len, job)?;
            Ok(key)
        })
    }
    pub fn write_in_order(
        self,
        output: &mut dyn Write,
        rows: usize,
        job: &JobContext,
    ) -> Result<(), AppError> {
        self.write_filled(output, rows, rows, &[], job)
    }
    pub(super) fn write_filled(
        mut self,
        output: &mut dyn Write,
        rows: usize,
        stored: usize,
        blank: &[u8],
        job: &JobContext,
    ) -> Result<(), AppError> {
        let fill = |start: u64, end: u64, output: &mut dyn Write| -> Result<(), AppError> {
            if start > end || end > rows as u64 || (start != end && blank.is_empty()) {
                return Err(AppError::Message("Invalid export row order.".into()));
            }
            for position in start..end {
                if position.is_multiple_of(1024) {
                    job.check_cancelled()?;
                }
                output
                    .write_all(blank)
                    .context("failed to write empty annotation")?;
            }
            Ok(())
        };
        let mut next = 0;
        let mut written = 0;
        while let Some(rank) = self.read_next(job, |rank, len, input| {
            fill(next, rank, output)?;
            copy_record(input, output, len, job)?;
            Ok(rank)
        })? {
            next = rank + 1;
            written += 1;
        }
        if written != stored {
            return Err(AppError::Message("Missing sorted export rows.".into()));
        }
        fill(next, rows as u64, output)
    }
    pub fn next_rank(&mut self, job: &JobContext) -> Result<Option<(usize, usize)>, AppError> {
        self.read_next(job, |key, len, input| {
            let mut bytes = [0; 8];
            if len != bytes.len() as u64 {
                return Err(AppError::Message("Invalid rank record.".into()));
            }
            input
                .read_exact(&mut bytes)
                .context("Truncated sorted record.")?;
            Ok((key as usize, u64::from_le_bytes(bytes) as usize))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_run_stays_in_memory_and_preserves_ties() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("runs");
        let job = JobContext::none();
        let mut sorter = ExternalSorter::new(&path).unwrap();
        let mut record = [0u8; RUN_BYTES / RUN_ROWS];
        for i in 0..RUN_ROWS {
            record[..8].copy_from_slice(&(i as u64).to_le_bytes());
            sorter.push((i % 2) as u64, &record, &job).unwrap();
        }
        let mut records = sorter.finish(&job).unwrap();
        assert!(path.read_dir().unwrap().next().is_none());
        for key in 0..2 {
            for i in (key..RUN_ROWS).step_by(2) {
                let mut output = &mut record[..];
                assert_eq!(
                    records.write_next(&mut output, false, &job).unwrap(),
                    Some(key as u64)
                );
                assert!(output.is_empty());
                assert_eq!(record[..8], (i as u64).to_le_bytes());
            }
        }
        assert_eq!(
            records
                .write_next(&mut std::io::sink(), false, &job)
                .unwrap(),
            None
        );
    }

    #[test]
    fn sparse_records_fill_gaps_but_reject_missing_or_invalid_ranks() {
        let job = JobContext::none();
        for disk in [false, true] {
            for (ranks, stored) in [([3, 1], 2), ([3, 1], 3), ([1, 1], 2), ([1, 5], 2)] {
                let directory = tempfile::tempdir().unwrap();
                let mut sorter = ExternalSorter::new(&directory.path().join("runs")).unwrap();
                for rank in ranks {
                    sorter.push(rank, &[b'A' + rank as u8], &job).unwrap();
                    if disk {
                        sorter.flush(&job).unwrap();
                    }
                }
                let mut output = Vec::new();
                let result =
                    sorter
                        .finish(&job)
                        .unwrap()
                        .write_filled(&mut output, 5, stored, b"_", &job);
                if ranks == [3, 1] && stored == 2 {
                    result.unwrap();
                    assert_eq!(output, b"_B_D_");
                } else {
                    assert!(result.is_err());
                }
            }
        }
    }

    #[test]
    fn rank_records_must_contain_exactly_eight_bytes() {
        let job = JobContext::none();
        for len in [7, 9] {
            let directory = tempfile::tempdir().unwrap();
            let mut sorter = ExternalSorter::new(&directory.path().join("runs")).unwrap();
            sorter.push(0, &[0; 9][..len], &job).unwrap();
            let mut records = sorter.finish(&job).unwrap();
            assert_eq!(
                records.next_rank(&job).unwrap_err().to_string(),
                "Invalid rank record."
            );
        }
    }

    #[test]
    fn oversized_record_is_not_copied_into_the_run_buffer() {
        let path = std::env::temp_dir().join(format!("trivium-oversized-{}", uuid::Uuid::new_v4()));
        let job = JobContext::none();
        let mut sorter = ExternalSorter::new(&path).unwrap();
        let record = vec![b'x'; RUN_BYTES + 1];
        sorter.push(0, &record, &job).unwrap();
        assert_eq!(sorter.bytes.capacity(), 0);
        assert!(sorter.entries.is_empty());
        let mut records = sorter.finish(&job).unwrap();
        let mut output = Vec::new();
        assert_eq!(
            records.write_next(&mut output, false, &job).unwrap(),
            Some(0)
        );
        assert_eq!(output, record);
        drop(records);
        std::fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn multiple_merge_passes_preserve_every_rank_and_raw_record() {
        let path = std::env::temp_dir().join(format!("trivium-runs-{}", uuid::Uuid::new_v4()));
        let job = JobContext::none();
        let mut sorter = ExternalSorter::new(&path).unwrap();
        let count = RUN_ROWS * (FAN_IN + 1) + 3;
        for index in 0..count {
            sorter
                .push((index % 97) as u64, &(index as u64).to_le_bytes(), &job)
                .unwrap();
        }
        let mut records = sorter.finish(&job).unwrap();
        for key in 0..97 {
            for index in (key..count).step_by(97) {
                assert_eq!(records.next_rank(&job).unwrap(), Some((key, index)));
            }
        }
        assert_eq!(records.next_rank(&job).unwrap(), None);
        drop(records);
        std::fs::remove_dir_all(path).unwrap();
    }
}
