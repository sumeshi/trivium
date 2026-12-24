//! Enforce the import limit on the actual bytes produced by the CSV writers.
use std::io::{self, Write};

use memchr::memchr2_iter;

use crate::{error::AppError, import::record_limit::MAX_RECORD_BYTES};

pub(crate) fn write_checked_csv<W: Write>(
    writer: W,
    write: impl FnOnce(&mut CheckedCsv<W>) -> Result<(), AppError>,
) -> Result<(), AppError> {
    let mut checked = CheckedCsv::new(writer, MAX_RECORD_BYTES);
    let result = write(&mut checked);
    checked.records.check_limit()?;
    result
}

pub(crate) struct CheckedCsv<W> {
    writer: W,
    records: CsvRecords,
}

impl<W> CheckedCsv<W> {
    fn new(writer: W, limit: usize) -> Self {
        Self {
            writer,
            records: CsvRecords::new(limit),
        }
    }
}

pub(super) struct CsvRecords {
    limit: usize,
    record_bytes: usize,
    quoted: bool,
    exceeded: bool,
}

impl CsvRecords {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            limit,
            record_bytes: 0,
            quoted: false,
            exceeded: false,
        }
    }

    pub(super) fn check_limit(&self) -> Result<(), AppError> {
        if self.exceeded {
            return Err(AppError::InvalidInput(format!(
                "A CSV record exceeds the {}-byte import limit. No output was published.",
                self.limit
            )));
        }
        Ok(())
    }

    fn add_record_bytes(&mut self, count: usize) -> io::Result<()> {
        if count > self.limit - self.record_bytes {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "CSV export record size limit exceeded",
            ));
        }
        self.record_bytes += count;
        Ok(())
    }

    pub(super) fn scan(
        &mut self,
        bytes: &[u8],
        mut end_record: impl FnMut(usize) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut start = 0;
        for index in memchr2_iter(b'"', b'\n', bytes) {
            if bytes[index] == b'"' {
                self.quoted = !self.quoted;
            } else if !self.quoted {
                // The CSV writers emit LF separators. Quoted CR/LF and both
                // bytes of each escaped quote belong to the same record.
                self.add_record_bytes(index - start)?;
                self.record_bytes = 0;
                start = index + 1;
                end_record(start)?;
            }
        }
        self.add_record_bytes(bytes.len() - start)
    }
}

impl<W: Write> Write for CheckedCsv<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.records.scan(bytes, |_| Ok(()))?;
        self.writer.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_exact_limit_accepts_escaped_quotes_and_quoted_newlines_in_any_write_chunk() {
        let first = b"\"a\"\"b\nx\r\ny\",9";
        let input = [first.as_slice(), b"\nshort\n"].concat();
        for chunk_size in 1..=input.len() {
            let mut output = Vec::new();
            let mut writer = CheckedCsv::new(&mut output, first.len());
            for chunk in input.chunks(chunk_size) {
                writer.write_all(chunk).unwrap();
            }
            assert_eq!(output, input);

            let mut writer = CheckedCsv::new(io::sink(), first.len() - 1);
            let error = input
                .chunks(chunk_size)
                .try_for_each(|chunk| writer.write_all(chunk))
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::FileTooLarge);
            assert!(writer.records.check_limit().is_err());
        }
    }
}
