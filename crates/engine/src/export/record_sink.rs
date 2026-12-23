//! Split encoded CSV or JSON Lines for external ordering.
use super::sorted_runs::ExternalSorter;
use crate::{error::AppError, jobs::JobContext};
use std::io::{self, Write};
pub(crate) struct RecordSink<'a> {
    sorter: &'a mut ExternalSorter,
    ranks: &'a [usize],
    job: &'a JobContext,
    record: Vec<u8>,
    quoted: bool,
    csv: bool,
    bytes: u64,
    written: usize,
}
impl<'a> RecordSink<'a> {
    pub fn new(sorter: &'a mut ExternalSorter, ranks: &'a [usize], job: &'a JobContext) -> Self {
        Self {
            sorter,
            ranks,
            job,
            record: Vec::new(),
            quoted: false,
            csv: true,
            bytes: 0,
            written: 0,
        }
    }
    pub fn json_lines(mut self) -> Self {
        self.csv = false;
        self
    }
    pub fn encode(
        mut self,
        write: impl FnOnce(&mut Self) -> Result<(), AppError>,
    ) -> Result<u64, AppError> {
        let result = write(&mut self);
        // The encoder may wrap cancellation as a generic write error.
        self.job.check_cancelled()?;
        result?;
        if !self.record.is_empty() || self.quoted || self.written != self.ranks.len() {
            return Err(AppError::Message("Incomplete encoded result batch.".into()));
        }
        Ok(self.bytes)
    }
}
impl Write for RecordSink<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes += bytes.len() as u64;
        let mut start = 0;
        for index in memchr::memchr2_iter(b'"', b'\n', bytes) {
            if bytes[index] == b'"' {
                if self.csv {
                    self.quoted = !self.quoted;
                }
            } else if !self.quoted {
                let rank = self
                    .ranks
                    .get(self.written)
                    .ok_or_else(|| io::Error::other("Writer emitted unexpected row"))?;
                let segment = &bytes[start..=index];
                if self.record.is_empty() {
                    // Polars normally supplies whole records together. Pass
                    // their exact bytes through without a second row buffer.
                    self.sorter
                        .push(*rank as u64, segment, self.job)
                        .map_err(io::Error::other)?;
                } else {
                    self.record.extend_from_slice(segment);
                    self.sorter
                        .push(*rank as u64, &self.record, self.job)
                        .map_err(io::Error::other)?;
                    self.record.clear();
                }
                self.written += 1;
                start = index + 1;
            }
        }
        self.record.extend_from_slice(&bytes[start..]);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quoted_newlines_and_escaped_quotes_survive_every_chunk_boundary() {
        check_chunks(
            [
                b"\"a\"\"b\nc\",1\n",
                b"\"\",2\n",
                b"plain,\"quote\"\"end\"\n",
            ],
            false,
        );
        check_chunks(
            [b"{\"a\":\"b\\\"c\"}\n", b"{\"b\":\"a\\nb\"}\n", b"{}\n"],
            true,
        );
    }
    fn check_chunks(rows: [&[u8]; 3], json_lines: bool) {
        let encoded = rows.concat();
        let expected = [rows[1], rows[2], rows[0]].concat();
        let job = JobContext::none();
        for chunk_size in 1..=encoded.len() {
            let directory =
                std::env::temp_dir().join(format!("trivium-records-{}", uuid::Uuid::new_v4()));
            let mut sorter = ExternalSorter::new(&directory).unwrap();
            let mut sink = RecordSink::new(&mut sorter, &[2, 0, 1], &job);
            if json_lines {
                sink = sink.json_lines();
            }
            let bytes = sink
                .encode(|sink| {
                    for chunk in encoded.chunks(chunk_size) {
                        sink.write_all(chunk).unwrap();
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(bytes, encoded.len() as u64);
            let mut output = Vec::new();
            sorter
                .finish(&job)
                .unwrap()
                .write_in_order(&mut output, 3, &job)
                .unwrap();
            assert_eq!(output, expected, "chunk size {chunk_size}");
            std::fs::remove_dir_all(directory).unwrap();
        }
    }
}
