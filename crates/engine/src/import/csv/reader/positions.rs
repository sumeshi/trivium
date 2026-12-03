//! csv-core counts LF only. Keep physical starts for its buffered record ordinals.
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crate::{
    error::AppError,
    import::diagnostics::{SkippedRecordPreview, MAX_SKIPPED_PREVIEW_BYTES},
};

#[derive(Clone, Default)]
pub(crate) struct PhysicalPositions(Rc<RefCell<Starts>>);

#[derive(Default)]
struct Starts {
    next_record: u64,
    queued: VecDeque<RecordStart>,
    last: Option<RecordStart>,
    previews: VecDeque<u8>,
}

#[derive(Clone, Copy)]
pub(crate) struct RecordStart {
    ordinal: u64,
    pub(crate) line: usize,
    pub(crate) bad_quote: bool,
    preview_len: usize,
    preview_truncated: bool,
}

impl RecordStart {
    pub(crate) fn quote_error(self) -> Option<AppError> {
        self.bad_quote.then(|| {
            AppError::InvalidImportSource(format!(
                "Unexpected text after a closing quote in the CSV record starting on line {}.",
                self.line
            ))
        })
    }
}

impl PhysicalPositions {
    pub(super) fn mark_bad_quote(&self) {
        if let Some(start) = self.0.borrow_mut().queued.back_mut() {
            start.bad_quote = true;
        }
    }

    /// Called only at the first byte of a nonempty CSV record. Quoted line
    /// breaks and skipped empty lines do not allocate position entries.
    pub(crate) fn start(&self, line: usize) {
        let mut starts = self.0.borrow_mut();
        let record = starts.next_record;
        starts.next_record += 1;
        starts.queued.push_back(RecordStart {
            ordinal: record,
            line,
            bad_quote: false,
            preview_len: 0,
            preview_truncated: false,
        });
    }

    /// Share the parser's read-ahead bound without allocating one byte buffer
    /// per row. Prefixes are ordered the same way as the position entries.
    pub(super) fn finish_preview(&self, bytes: &[u8], truncated: bool) {
        let mut starts = self.0.borrow_mut();
        if let Some(start) = starts.queued.back_mut() {
            start.preview_len = bytes.len();
            start.preview_truncated = truncated;
            starts.previews.extend(bytes);
        }
    }

    pub(crate) fn preview(&self, start: RecordStart) -> Option<SkippedRecordPreview> {
        let starts = self.0.borrow();
        if start.preview_len == 0 || starts.last.is_none_or(|last| last.ordinal != start.ordinal) {
            return None;
        }
        let mut prefix = [0; MAX_SKIPPED_PREVIEW_BYTES];
        for (slot, byte) in prefix[..start.preview_len].iter_mut().zip(&starts.previews) {
            *slot = *byte;
        }
        Some(SkippedRecordPreview::from_bytes(
            &prefix[..start.preview_len],
            start.preview_truncated,
        ))
    }

    /// Entries are drained as the CSV parser returns records. Its 64KiB
    /// prefetch bounds this queue; a batch's pending record reuses `last`.
    pub(crate) fn record(&self, position: Option<&csv::Position>) -> Result<RecordStart, AppError> {
        let record = position.ok_or_else(missing)?.record();
        let mut starts = self.0.borrow_mut();
        if let Some(start) = starts.last {
            if start.ordinal == record {
                return Ok(start);
            }
        }
        let mut discarded_bytes = starts.last.take().map_or(0, |last| last.preview_len);
        while starts
            .queued
            .front()
            .is_some_and(|next| next.ordinal < record)
        {
            discarded_bytes += starts.queued.pop_front().unwrap().preview_len;
        }
        if discarded_bytes > 0 {
            starts.previews.drain(..discarded_bytes);
        }
        if starts
            .queued
            .front()
            .is_some_and(|next| next.ordinal == record)
        {
            let start = starts.queued.pop_front().unwrap();
            starts.last = Some(start);
            Ok(start)
        } else {
            Err(missing())
        }
    }

    pub(crate) fn line(&self, position: Option<&csv::Position>) -> Result<usize, AppError> {
        self.record(position).map(|start| start.line)
    }

    pub(crate) fn parse_error(&self, location: &str, error: &csv::Error) -> AppError {
        let message = format!("Failed to parse the {location}: {}", self.error(error));
        match error.kind() {
            // The quote scanner marks a true EOF inside a quoted field. An
            // UnexpectedEof from the source reader itself is still a read failure.
            csv::ErrorKind::Io(io_error)
                if io_error.kind() != std::io::ErrorKind::InvalidData
                    && super::quotes::unreadable_tail(error).is_none() =>
            {
                AppError::Message(message)
            }
            _ => AppError::InvalidImportSource(message),
        }
    }

    /// Do not retain csv-core's LF-only line number in user-facing reasons.
    pub(crate) fn error(&self, error: &csv::Error) -> String {
        match error.kind() {
            csv::ErrorKind::Utf8 { pos, err } => self
                .line(pos.as_ref())
                .map(|line| Self::utf8_error(line, err)),
            csv::ErrorKind::UnequalLengths {
                pos,
                expected_len,
                len,
            } => self.line(pos.as_ref()).map(|line| {
                format!("CSV record at line {line} has {len} fields; expected {expected_len}.")
            }),
            _ => return error.to_string(),
        }
        .unwrap_or_else(|_| error.to_string())
    }

    pub(crate) fn utf8_error(line: usize, error: &csv::Utf8Error) -> String {
        format!(
            "Invalid UTF-8 in CSV record at line {line}, field {}, byte {}.",
            error.field() + 1,
            error.valid_up_to()
        )
    }
}

fn missing() -> AppError {
    AppError::Message("Could not determine the CSV source record's physical line.".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{self, Read};

    #[test]
    fn a_read_failure_inside_a_quoted_field_is_not_a_malformed_source() {
        struct FailedRead;
        impl Read for FailedRead {
            fn read(&mut self, _buffer: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "read interrupted",
                ))
            }
        }

        let starts = PhysicalPositions::default();
        let input = super::super::quotes::QuoteCheckedReader::new(
            b"\"unfinished".as_slice().chain(FailedRead),
            b',',
            None,
            starts.clone(),
        );
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(input);
        let error = reader.records().next().unwrap().unwrap_err();
        assert!(matches!(
            starts.parse_error("CSV data", &error),
            AppError::Message(message) if message.ends_with("read interrupted")
        ));
    }

    #[test]
    fn consumed_starts_are_discarded_and_only_the_pending_record_is_cached() {
        let starts = PhysicalPositions::default();
        for record in 0..100_000 {
            starts.start(record as usize + 1);
            let mut position = csv::Position::new();
            position.set_record(record);
            assert_eq!(starts.line(Some(&position)).unwrap(), record as usize + 1);
            assert_eq!(starts.line(Some(&position)).unwrap(), record as usize + 1);
            assert!(starts.0.borrow().queued.is_empty());
        }
    }

    #[test]
    fn quoted_physical_line_breaks_retain_one_position_instead_of_an_entry_per_line() {
        let starts = PhysicalPositions::default();
        let mut bytes = vec![b'"'];
        bytes.extend(std::iter::repeat_n(b'\r', 100_000));
        bytes.push(b'"');
        let input = super::super::quotes::QuoteCheckedReader::new(
            std::io::Cursor::new(bytes),
            b',',
            None,
            starts.clone(),
        );
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(input);
        let record = reader.records().next().unwrap().unwrap();
        assert_eq!(starts.0.borrow().queued.len(), 1);
        assert_eq!(starts.line(record.position()).unwrap(), 1);
        assert!(starts.0.borrow().queued.is_empty());
    }

    #[test]
    fn bounded_prefixes_follow_record_starts_across_embedded_newlines_and_eof() {
        let starts = PhysicalPositions::default();
        let mut data = b"first\r\n\r\n\"malformed\r\nfield\"suffix,value\r\n".to_vec();
        data.extend(std::iter::repeat_n(b'x', MAX_SKIPPED_PREVIEW_BYTES + 100));
        let input = super::super::quotes::QuoteCheckedReader::new(
            std::io::Cursor::new(data),
            b',',
            None,
            starts.clone(),
        )
        .with_previews(true);
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .flexible(true)
            .buffer_capacity(3)
            .from_reader(input);
        let mut rows = reader.byte_records();

        for (line, text, truncated) in [
            (1, "first".to_owned(), false),
            (3, "\"malformed\r\nfield\"suffix,value".to_owned(), false),
            (5, "x".repeat(MAX_SKIPPED_PREVIEW_BYTES), true),
        ] {
            let row = rows.next().unwrap().unwrap();
            let start = starts.record(row.position()).unwrap();
            assert_eq!(start.line, line);
            let preview = starts.preview(start).unwrap();
            assert_eq!(preview.text, text);
            assert_eq!(preview.truncated, truncated);
        }
        assert!(rows.next().is_none());
    }
}
