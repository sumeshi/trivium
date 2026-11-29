//! csv-core counts LF only. Keep physical starts for its buffered record ordinals.
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use crate::error::AppError;

#[derive(Clone, Default)]
pub(crate) struct PhysicalPositions(Rc<RefCell<Starts>>);

#[derive(Default)]
struct Starts {
    next_record: u64,
    queued: VecDeque<RecordStart>,
    last: Option<RecordStart>,
}

#[derive(Clone, Copy)]
pub(crate) struct RecordStart {
    ordinal: u64,
    pub(crate) line: usize,
    pub(crate) bad_quote: bool,
}

impl RecordStart {
    pub(crate) fn quote_error(self) -> Option<AppError> {
        self.bad_quote.then(|| {
            AppError::Message(format!(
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
        });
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
        while starts
            .queued
            .front()
            .is_some_and(|next| next.ordinal < record)
        {
            starts.queued.pop_front();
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

    /// Do not retain csv-core's LF-only line number in user-facing reasons.
    pub(crate) fn error(&self, error: &csv::Error) -> String {
        match error.kind() {
            csv::ErrorKind::Utf8 { pos, err } => self.line(pos.as_ref()).map(|line| {
                format!(
                    "Invalid UTF-8 in CSV record at line {line}, field {}, byte {}.",
                    err.field() + 1,
                    err.valid_up_to()
                )
            }),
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
}

fn missing() -> AppError {
    AppError::Message("Could not determine the CSV source record's physical line.".into())
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
