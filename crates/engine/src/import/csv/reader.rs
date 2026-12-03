//! Schema discovery for explicitly requested CSV recovery. The normal strict
//! path reads only the header before handing control back to the batch reader.
use std::{
    fs::File,
    io::{BufReader, Cursor, Read, Seek, SeekFrom},
    path::Path,
};

use super::{invalid_delimiter, valid_delimiter, BatchLimits};
use crate::{
    annotation_columns::{leading_block, ANNOTATION_COLUMNS},
    error::AppError,
    import::{
        column_id,
        options::{ImportIssueAction, ImportOptions, ImportReport},
        utf16::{detect_bom, Encoding, Utf16Reader},
    },
    jobs::JobContext,
    models::ColumnMeta,
};

mod positions;
mod quotes;
pub(crate) use positions::PhysicalPositions;
pub(super) use quotes::unreadable_tail;
pub(crate) use quotes::{complete_prefix, QuoteCheckedReader};

pub(super) struct Prepared {
    pub reader: csv::Reader<Box<dyn Read>>,
    pub columns: Vec<ColumnMeta>,
    pub report: ImportReport,
    pub positions: PhysicalPositions,
}

fn validate_width(
    width: usize,
    annotations: usize,
    max_columns: usize,
    location: std::fmt::Arguments<'_>,
) -> Result<(), AppError> {
    let source_columns = width.saturating_sub(annotations);
    if source_columns > max_columns {
        return Err(AppError::Message(format!(
            "{location} has {source_columns} data columns; the limit is {max_columns} (plus a complete leading Trivium annotation block). No columns were discarded."
        )));
    }
    Ok(())
}

fn open_reader(
    path: &Path,
    separator: u8,
    limits: BatchLimits,
    options: &ImportOptions,
    job: &JobContext,
    capture_previews: bool,
    max_columns: usize,
) -> Result<(csv::Reader<Box<dyn Read>>, PhysicalPositions), AppError> {
    let mut file =
        File::open(path).map_err(|e| AppError::Message(format!("Failed to open file: {e}")))?;
    let (encoding, skip) = detect_bom(&mut file)
        .map_err(|e| AppError::Message(format!("Failed to read file: {e}")))?;
    // csv-core removes one leading UTF-8 BOM itself. Do not strip it twice:
    // a second U+FEFF is evidence, not another encoding marker.
    file.seek(SeekFrom::Start(if encoding == Encoding::Utf8 {
        0
    } else {
        skip
    }))
    .map_err(|e| AppError::Message(format!("Failed to read file: {e}")))?;
    let mut input: Box<dyn Read> = match encoding {
        Encoding::Utf8 => Box::new(file),
        Encoding::Utf16Le | Encoding::Utf16Be => {
            Box::new(Cursor::new([0xEF, 0xBB, 0xBF]).chain(Utf16Reader::new(
                BufReader::with_capacity(limits.read_buffer, file),
                encoding == Encoding::Utf16Be,
            )))
        }
    };
    // csv-core treats an input chunk containing only a BOM as EOF. Coalesce
    // the first four bytes, including across the synthetic UTF-16 marker,
    // and ensure the parser can buffer the marker plus one payload byte.
    let mut prefix = [0u8; 4];
    let mut prefix_len = 0;
    while prefix_len < prefix.len() {
        match input.read(&mut prefix[prefix_len..]) {
            Ok(0) => break,
            Ok(read) => prefix_len += read,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(AppError::Message(format!("Failed to read file: {error}"))),
        }
    }
    let input: Box<dyn Read> = Box::new(Cursor::new(prefix[..prefix_len].to_vec()).chain(input));
    let positions = PhysicalPositions::default();
    let input: Box<dyn Read> = Box::new(
        quotes::QuoteCheckedReader::new(input, separator, job.id(), positions.clone())
            .with_previews(capture_previews)
            .with_column_limit(max_columns),
    );
    let reader = csv::ReaderBuilder::new()
        .delimiter(separator)
        .has_headers(options.has_headers)
        .flexible(options.recover)
        .buffer_capacity(limits.read_buffer.max(4))
        .from_reader(input);
    Ok((reader, positions))
}

pub(super) fn prepare(
    path: &Path,
    delimiter: Option<u8>,
    limits: BatchLimits,
    options: &ImportOptions,
    job: &JobContext,
    sink: Option<&crate::import::diagnostics::IssueSink>,
    max_columns: usize,
) -> Result<Prepared, AppError> {
    job.check_cancelled()?;
    let separator = delimiter.unwrap_or(b',');
    if !valid_delimiter(separator) {
        return Err(invalid_delimiter());
    }
    let (mut reader, mut positions) =
        open_reader(path, separator, limits, options, job, false, max_columns)?;
    let first_kind = if options.has_headers {
        "CSV header"
    } else {
        "CSV record"
    };
    let mut headers = if options.has_headers || !options.recover {
        reader
            .headers()
            .map_err(|e| {
                AppError::Message(format!(
                    "Failed to parse the {first_kind}: {}",
                    positions.error(&e)
                ))
            })?
            .clone()
    } else {
        csv::StringRecord::new()
    };
    let annotations = if options.has_headers {
        let leading: Vec<_> = headers.iter().take(ANNOTATION_COLUMNS.len()).collect();
        leading_block(&leading).map_or(0, |_| ANNOTATION_COLUMNS.len())
    } else {
        0
    };
    let original_width = headers.len();
    let header_line = if headers.is_empty() {
        None
    } else {
        let start = positions.record(headers.position())?;
        if let Some(error) = start.quote_error() {
            return Err(error);
        }
        Some(start.line)
    };
    if let Some(line) = header_line {
        validate_width(
            original_width,
            annotations,
            max_columns,
            format_args!("{first_kind} at line {line}"),
        )?;
    }
    if options.recover {
        let mut width = original_width;
        // A complete leading annotation block keeps the same allowance as the
        // strict importer. Generated ordinary names never grant an allowance.
        for record in reader.byte_records() {
            job.check_cancelled()?;
            let record = match record {
                Ok(record) => record,
                Err(error) if unreadable_tail(&error).is_some() => break,
                Err(error) => {
                    return Err(AppError::Message(format!(
                        "Failed to parse the CSV data: {}",
                        positions.error(&error)
                    )))
                }
            };
            let start = positions.record(record.position())?;
            let line = start.line;
            validate_width(
                record.len(),
                annotations,
                max_columns,
                format_args!("CSV record at line {line}"),
            )?;
            if start.bad_quote
                || record
                    .iter()
                    .any(|field| std::str::from_utf8(field).is_err())
            {
                continue;
            }
            if record.len() > width {
                width = record.len();
            }
        }
        while headers.len() < width {
            headers.push_field("");
        }
        (reader, positions) = open_reader(
            path,
            separator,
            limits,
            options,
            job,
            sink.is_some(),
            max_columns,
        )?;
        if options.has_headers {
            reader.headers().map_err(|e| {
                AppError::Message(format!(
                    "Failed to parse the CSV header: {}",
                    positions.error(&e)
                ))
            })?;
            if !headers.is_empty() {
                positions.line(headers.position())?;
            }
        }
    }
    if headers.is_empty() {
        return Err(AppError::Message(
            "The CSV data has no readable columns.".into(),
        ));
    }
    let mut report = ImportReport {
        has_headers: Some(options.has_headers),
        ..ImportReport::default()
    };
    let columns = headers
        .iter()
        .enumerate()
        .map(|(order, header)| {
            let generated = !options.has_headers || header.is_empty();
            if generated {
                report.generated_columns += 1;
            }
            let label = if generated {
                format!("column {}", order + 1)
            } else {
                header.to_owned()
            };
            ColumnMeta {
                id: column_id(order),
                source: if !options.has_headers || order >= original_width {
                    label.clone()
                } else {
                    header.to_owned()
                },
                label,
                order,
            }
        })
        .collect();
    if report.generated_columns > 0 {
        let generated_columns = report.generated_columns;
        crate::import::diagnostics::issue(
            &mut report,
            sink,
            if options.has_headers {
                header_line
            } else {
                None
            },
            ImportIssueAction::Repaired,
            format!(
                "Generated names for {} columns; source values were retained.",
                generated_columns
            ),
        );
    }
    Ok(Prepared {
        reader,
        columns,
        report,
        positions,
    })
}
