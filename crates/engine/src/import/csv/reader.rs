//! Schema discovery for explicitly requested CSV recovery. The normal strict
//! path reads only the header before handing control back to the batch reader.
use std::{
    fs::File,
    io::{BufReader, Cursor, Read, Seek, SeekFrom},
    path::Path,
};

use super::{
    flag_entry, invalid_delimiter, valid_delimiter, BatchLimits, ColumnOptions, FlagColumns,
};
use crate::{
    annotation_columns::{leading_annotation_width, ANNOTATION_COLUMNS},
    error::AppError,
    import::{
        column_id,
        options::{ImportOptions, ImportReport},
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
    pub flag_columns: FlagColumns,
    pub report: ImportReport,
    pub positions: PhysicalPositions,
    pub header_line: Option<usize>,
    pub strict_min_fields: usize,
    pub has_leading_annotations: bool,
}

pub(crate) fn validate_width(
    width: usize,
    annotations: usize,
    max_columns: usize,
    location: std::fmt::Arguments<'_>,
) -> Result<(), AppError> {
    let source_columns = width.saturating_sub(annotations);
    if source_columns > max_columns {
        return Err(AppError::InvalidImportSource(format!(
            "{location} has {source_columns} data columns; the limit is {max_columns} (plus recognized leading Trivium annotation columns). No columns were discarded."
        )));
    }
    Ok(())
}

pub(crate) fn strict_min_fields(width: usize, annotation_width: usize, restore: bool) -> usize {
    if restore && annotation_width > 0 {
        ANNOTATION_COLUMNS.len()
    } else {
        width
    }
}

/// Malformed annotations are skipped before schema discovery. Invalid quoting
/// or UTF-8 still must satisfy the raw width limit before they can be skipped.
pub(crate) fn validate_recovery_record(
    record: Option<&csv::StringRecord>,
    width: usize,
    line: usize,
    flags: FlagColumns,
    annotation_width: usize,
    max_columns: usize,
) -> Result<Option<AppError>, AppError> {
    if let Some(error) = record
        .filter(|_| flags.any())
        .and_then(|r| flag_entry(flags, r).err())
    {
        return Ok(Some(error));
    }
    validate_width(
        width,
        annotation_width,
        max_columns,
        format_args!("CSV record at line {line}"),
    )?;
    Ok(None)
}

fn open_reader(
    path: &Path,
    separator: u8,
    limits: BatchLimits,
    options: &ImportOptions,
    job: &JobContext,
    capture_previews: bool,
    columns: ColumnOptions,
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
            .with_column_limit(columns.max_columns),
    );
    let reader = csv::ReaderBuilder::new()
        .delimiter(separator)
        .has_headers(options.has_headers)
        .flexible(options.recover || columns.allow_short_rows || columns.restore_annotations)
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
    columns: ColumnOptions,
) -> Result<Prepared, AppError> {
    job.check_cancelled()?;
    let separator = delimiter.unwrap_or(b',');
    if !valid_delimiter(separator) {
        return Err(invalid_delimiter());
    }
    let max_columns = columns.max_columns;
    let (mut reader, mut positions) =
        open_reader(path, separator, limits, options, job, false, columns)?;
    let first_kind = if options.has_headers {
        "CSV header"
    } else {
        "CSV record"
    };
    let mut headers = if options.has_headers || !options.recover {
        reader
            .headers()
            .map_err(|error| positions.parse_error(first_kind, &error))?
            .clone()
    } else {
        csv::StringRecord::new()
    };
    let annotations = if options.has_headers {
        leading_annotation_width(headers.iter())
    } else {
        0
    };
    let original_width = headers.len();
    let strict_min_fields = if columns.allow_short_rows {
        0
    } else {
        strict_min_fields(original_width, annotations, columns.restore_annotations)
    };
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
    let flag_columns = if columns.restore_annotations {
        FlagColumns::from_headers(headers.iter()).map_err(AppError::InvalidImportSource)?
    } else {
        FlagColumns::default()
    };
    if options.recover {
        let mut width = original_width;
        // The leading annotation columns keep the same allowance as the
        // strict importer. Generated ordinary names never grant an allowance.
        for record in reader.byte_records() {
            job.check_cancelled()?;
            let record = match record {
                Ok(record) => record,
                Err(error) if unreadable_tail(&error).is_some() => break,
                Err(error) => return Err(positions.parse_error("CSV data", &error)),
            };
            let start = positions.record(record.position())?;
            let record_width = record.len();
            if record_width <= width {
                continue;
            }
            let readable = (!start.bad_quote)
                .then(|| csv::StringRecord::from_byte_record(record).ok())
                .flatten();
            if validate_recovery_record(
                readable.as_ref(),
                record_width,
                start.line,
                flag_columns,
                annotations,
                max_columns,
            )?
            .is_some()
            {
                continue;
            }
            if readable.is_some() {
                width = record_width;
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
            columns,
        )?;
        if options.has_headers {
            reader
                .headers()
                .map_err(|error| positions.parse_error("CSV header", &error))?;
            if !headers.is_empty() {
                positions.line(headers.position())?;
            }
        }
    }
    if headers.is_empty() {
        return Err(AppError::InvalidImportSource(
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
    Ok(Prepared {
        reader,
        columns,
        flag_columns,
        report,
        positions,
        header_line: header_line.filter(|_| options.has_headers),
        strict_min_fields,
        has_leading_annotations: annotations > 0,
    })
}
