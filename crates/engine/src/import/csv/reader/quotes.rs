//! The CSV crate accepts an open quoted field at EOF. Recovery must identify
//! that unknown tail instead of fabricating a final merged record.
use super::{positions::PhysicalPositions, MAX_CSV_COLUMNS};
use crate::{
    annotation_columns::MAX_LEADING_ANNOTATION_COLUMNS,
    import::{
        diagnostics::MAX_SKIPPED_PREVIEW_BYTES,
        record_limit::{
            check_job, limit_error, RecordTooLarge, CHECKPOINT_BYTES, MAX_RECORD_BYTES,
        },
    },
    jobs::JobId,
};
use std::{
    fmt,
    io::{self, Read},
};

#[derive(Debug)]
struct UnclosedQuote {
    line: usize,
    record_line: usize,
}

impl fmt::Display for UnclosedQuote {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Unterminated quoted CSV field starting on line {} (record starting on line {}); the remaining record boundary is unknown.", self.line, self.record_line)
    }
}
impl std::error::Error for UnclosedQuote {}

pub(crate) fn unreadable_tail(error: &csv::Error) -> Option<usize> {
    let csv::ErrorKind::Io(error) = error.kind() else {
        return None;
    };
    let error = error.get_ref()?;
    error
        .downcast_ref::<UnclosedQuote>()
        .map(|error| error.record_line)
        .or_else(|| {
            error
                .downcast_ref::<RecordTooLarge>()
                .and_then(|error| error.source_line)
        })
}

#[derive(Clone, Copy)]
enum State {
    Start,
    Plain,
    Quoted,
    AfterQuote,
}

impl State {
    fn next(self, byte: u8, separator: u8) -> Self {
        match self {
            State::Start if byte == b'"' => State::Quoted,
            State::Start if byte == separator || matches!(byte, b'\r' | b'\n') => State::Start,
            State::Start => State::Plain,
            State::Plain if byte == separator || matches!(byte, b'\r' | b'\n') => State::Start,
            State::Plain => State::Plain,
            State::Quoted if byte == b'"' => State::AfterQuote,
            State::Quoted => State::Quoted,
            State::AfterQuote if byte == b'"' => State::Quoted,
            State::AfterQuote if byte == separator || matches!(byte, b'\r' | b'\n') => State::Start,
            State::AfterQuote => State::Plain,
        }
    }
}

/// Keep only records whose boundary is known when the sample ends mid-file.
pub(crate) fn complete_prefix(bytes: &[u8], complete: bool, separator: u8) -> &[u8] {
    let mut state = State::Start;
    let mut end = 0;
    for (offset, &byte) in bytes.iter().enumerate() {
        let newline = matches!(byte, b'\r' | b'\n');
        state = state.next(byte, separator);
        if newline && !matches!(state, State::Quoted) {
            end = offset + 1;
        }
    }
    if complete && !matches!(state, State::Quoted) {
        bytes
    } else {
        &bytes[..end]
    }
}

pub(crate) struct QuoteCheckedReader<R> {
    inner: R,
    separator: u8,
    state: State,
    line: usize,
    quote_line: usize,
    previous_cr: bool,
    bom_prefix: usize,
    record_bytes: usize,
    record_line: usize,
    record_fields: usize,
    limit: usize,
    job: Option<JobId>,
    pending: Option<io::Error>,
    stopped: bool,
    positions: PhysicalPositions,
    active_record: bool,
    preview: Option<Box<[u8; MAX_SKIPPED_PREVIEW_BYTES]>>,
}

impl<R: Read> QuoteCheckedReader<R> {
    pub(crate) fn new(
        inner: R,
        separator: u8,
        job: Option<JobId>,
        positions: PhysicalPositions,
    ) -> Self {
        Self::with_positions_limit(inner, separator, job, MAX_RECORD_BYTES, positions)
    }

    pub(super) fn with_previews(mut self, capture: bool) -> Self {
        self.preview = capture.then(|| Box::new([0; MAX_SKIPPED_PREVIEW_BYTES]));
        self
    }

    #[cfg(test)]
    fn with_limit(inner: R, separator: u8, job: Option<JobId>, limit: usize) -> Self {
        Self::with_positions_limit(inner, separator, job, limit, PhysicalPositions::default())
    }

    fn with_positions_limit(
        inner: R,
        separator: u8,
        job: Option<JobId>,
        limit: usize,
        positions: PhysicalPositions,
    ) -> Self {
        Self {
            inner,
            separator,
            state: State::Start,
            line: 1,
            quote_line: 1,
            previous_cr: false,
            bom_prefix: 0,
            record_bytes: 0,
            record_line: 1,
            record_fields: 1,
            limit,
            job,
            pending: None,
            stopped: false,
            positions,
            active_record: false,
            preview: None,
        }
    }

    fn observe(&mut self, byte: u8) -> io::Result<()> {
        if self.bom_prefix < 3 {
            if byte == [0xEF, 0xBB, 0xBF][self.bom_prefix] {
                self.bom_prefix += 1;
                return Ok(());
            }
            self.finish_prefix();
        }
        let newline = matches!(byte, b'\r' | b'\n');
        if !newline && !self.active_record {
            self.start_record();
        }
        let record_end = newline && !matches!(self.state, State::Quoted);
        if byte == self.separator && !matches!(self.state, State::Quoted) {
            if self.record_fields >= MAX_CSV_COLUMNS + MAX_LEADING_ANNOTATION_COLUMNS {
                return Err(io::Error::new(io::ErrorKind::InvalidData, format!(
                    "CSV record starting on line {} exceeds the limit of {} data columns: at least {} data columns remain even after allowing the maximum leading Trivium annotation columns. No columns were discarded.",
                    self.record_line, MAX_CSV_COLUMNS, MAX_CSV_COLUMNS + 1
                )));
            }
            self.record_fields += 1;
        }
        if !record_end {
            if self.record_bytes >= self.limit {
                return Err(limit_error(self.limit, Some(self.record_line)));
            }
            if let Some(slot) = self
                .preview
                .as_mut()
                .and_then(|bytes| bytes.get_mut(self.record_bytes))
            {
                *slot = byte;
            }
            self.record_bytes += 1;
        }
        let next = self.state.next(byte, self.separator);
        match (self.state, next) {
            (State::Start, State::Quoted) => self.quote_line = self.line,
            (State::AfterQuote, State::Plain) => self.positions.mark_bad_quote(),
            _ => {}
        }
        self.state = next;
        if byte == b'\r' || (byte == b'\n' && !self.previous_cr) {
            self.line += 1;
        }
        self.previous_cr = byte == b'\r';
        if record_end {
            self.finish_preview();
            self.record_bytes = 0;
            self.record_line = self.line;
            self.record_fields = 1;
            self.active_record = false;
        }
        Ok(())
    }

    // Inside a field, only its terminator and physical line breaks change state.
    // Leave the first excess byte to observe so it reports the exact boundary.
    fn skip_field_bytes(&mut self, bytes: &[u8]) -> usize {
        if bytes[0] == self.separator
            || matches!(bytes[0], b'"' | b'\r' | b'\n')
            || self.preview.is_some()
        {
            return 0;
        }
        let end = match self.state {
            State::Plain => self.separator,
            State::Quoted => b'"',
            _ => return 0,
        };
        let limit = bytes
            .len()
            .min(self.limit.saturating_sub(self.record_bytes));
        let count = memchr::memchr3(end, b'\r', b'\n', &bytes[..limit]).unwrap_or(limit);
        self.record_bytes += count;
        self.previous_cr = false;
        count
    }

    fn finish_preview(&self) {
        if let (true, Some(preview)) = (self.active_record, &self.preview) {
            self.positions.finish_preview(
                &preview[..self.record_bytes.min(preview.len())],
                self.record_bytes > preview.len(),
            );
        }
    }

    fn start_record(&mut self) {
        self.active_record = true;
        self.record_line = self.line;
        self.positions.start(self.line);
    }

    fn finish_prefix(&mut self) {
        if (1..3).contains(&self.bom_prefix) {
            self.state = State::Plain;
            self.record_bytes += self.bom_prefix;
            self.start_record();
            if let Some(preview) = &mut self.preview {
                preview[..self.bom_prefix].copy_from_slice(&[0xEF, 0xBB][..self.bom_prefix]);
            }
        }
        self.bom_prefix = 3;
    }
}

impl<R: Read> Read for QuoteCheckedReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        if let Some(error) = self.pending.take() {
            self.stopped = true;
            return Err(error);
        }
        if self.stopped {
            return Ok(0);
        }
        check_job(self.job)?;
        let amount = buffer.len().min(CHECKPOINT_BYTES);
        let read = self.inner.read(&mut buffer[..amount])?;
        if read == 0 {
            self.finish_prefix();
        }
        if read == 0 && matches!(self.state, State::Quoted) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                UnclosedQuote {
                    line: self.quote_line,
                    record_line: self.record_line,
                },
            ));
        }
        if read == 0 {
            self.finish_preview();
            self.active_record = false;
        }
        let mut position = 0;
        while position < read {
            position += self.skip_field_bytes(&buffer[position..read]);
            if position == read {
                break;
            }
            if let Err(error) = self.observe(buffer[position]) {
                if position == 0 {
                    self.stopped = true;
                    return Err(error);
                }
                self.pending = Some(error);
                return Ok(position);
            }
            position += 1;
        }
        Ok(read)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn limit_error_is_deferred_so_complete_prefix_records_are_not_lost() {
        let source = b"a,b\n1,ok\n2,ok\n3,\"a much larger unfinished\ntail\n";
        let input = QuoteCheckedReader::with_limit(Cursor::new(source), b',', None, 12);
        let mut reader = csv::Reader::from_reader(input);
        let mut rows = reader.records();
        assert_eq!(
            rows.next().unwrap().unwrap().iter().collect::<Vec<_>>(),
            ["1", "ok"]
        );
        assert_eq!(
            rows.next().unwrap().unwrap().iter().collect::<Vec<_>>(),
            ["2", "ok"]
        );
        let error = rows.next().unwrap().unwrap_err();
        assert_eq!(unreadable_tail(&error), Some(4));
        assert!(error.to_string().contains("12 byte"));
        assert!(rows.next().is_none());
    }

    #[test]
    fn newline_inside_a_quoted_cell_does_not_reset_its_record_budget() {
        let input = QuoteCheckedReader::with_limit(
            Cursor::new(b"a\r\n\"123\n456\"\r\nb\r\n"),
            b',',
            None,
            8,
        );
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(input);
        let mut rows = reader.records();
        assert_eq!(&rows.next().unwrap().unwrap()[0], "a");
        let error = rows.next().unwrap().unwrap_err();
        assert_eq!(unreadable_tail(&error), Some(2));
    }

    #[test]
    fn exact_sized_records_and_crlf_boundaries_remain_valid() {
        let source = b"x,abcdefg\r\nx,\"a\rb\nc\"\r\nx,lastrow";
        for size in 1..=source.len() {
            let positions = PhysicalPositions::default();
            let input = QuoteCheckedReader::with_positions_limit(
                Cursor::new(source),
                b',',
                None,
                9,
                positions.clone(),
            );
            let mut reader = csv::ReaderBuilder::new()
                .has_headers(false)
                .buffer_capacity(size)
                .from_reader(input);
            let rows = reader.records().collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(rows.len(), 3);
            assert_eq!(&rows[1][1], "a\rb\nc");
            assert_eq!(&rows[2][1], "lastrow");
            assert_eq!(positions.line(rows[2].position()).unwrap(), 5);
        }
    }

    #[test]
    fn excessive_empty_fields_fail_before_the_parser_allocates_their_slots() {
        let maximum = super::super::super::MAX_CSV_COLUMNS + MAX_LEADING_ANNOTATION_COLUMNS;
        let source = vec![b','; maximum];
        let input = QuoteCheckedReader::new(
            Cursor::new(source),
            b',',
            None,
            PhysicalPositions::default(),
        );
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(input);
        let error = reader.records().next().unwrap().unwrap_err();
        assert!(error.to_string().contains("4096 data columns"));
        assert_eq!(
            unreadable_tail(&error),
            None,
            "a hard schema limit must not be salvaged as a valid prefix"
        );
    }
}
