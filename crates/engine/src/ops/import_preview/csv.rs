use super::{ImportPreview, MAX_COLUMNS, MAX_ROWS};
use crate::{
    annotation_columns::leading_annotation_width,
    error::AppError,
    import::{
        csv::{
            complete_prefix, flag_entry, validate_width, FlagColumns, PhysicalPositions,
            QuoteCheckedReader, MAX_CSV_COLUMNS,
        },
        options::ImportOptions,
    },
    jobs::JobContext,
};

fn reader(
    source: &[u8],
    separator: u8,
    flexible: bool,
) -> (csv::Reader<impl std::io::Read>, PhysicalPositions) {
    // csv-core consumes one UTF-8 BOM. Supply a marker so a literal leading
    // U+FEFF in already-decoded source text remains evidence.
    let mut bytes = Vec::with_capacity(source.len() + 3);
    bytes.extend_from_slice(b"\xef\xbb\xbf");
    bytes.extend_from_slice(source);
    let positions = PhysicalPositions::default();
    let checked = QuoteCheckedReader::new(
        std::io::Cursor::new(bytes),
        separator,
        None,
        positions.clone(),
    );
    let reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(flexible)
        .delimiter(separator)
        .from_reader(checked);
    (reader, positions)
}

fn candidate(source: &[u8], complete: bool, separator: u8) -> Option<usize> {
    let (prefix, _) = complete_prefix(source, complete, separator);
    let (mut reader, positions) = reader(prefix, separator, true);
    let mut row = csv::StringRecord::new();
    let mut count = 0;
    let mut width = 0;
    while count <= MAX_ROWS && reader.read_record(&mut row).ok()? {
        if row.len() < 2
            || (count > 0 && row.len() != width)
            || positions.record(row.position()).ok()?.bad_quote
        {
            return None;
        }
        width = row.len();
        count += 1;
    }
    (count >= 2).then_some(width)
}

pub(super) fn preview(
    source: &[u8],
    complete: bool,
    delimiter: Option<&str>,
    options: &ImportOptions,
    restore_annotations: bool,
    result: &mut ImportPreview,
    job: &JobContext,
) -> Result<(), AppError> {
    let has_headers = options.has_headers;
    if restore_annotations && !has_headers {
        return Err(AppError::Message(
            "Restoring Trivium annotations requires a header row.".into(),
        ));
    }
    let separator = crate::import::csv::build_delimiter(delimiter)?.unwrap_or(b',');
    let current = candidate(source, complete, separator);
    if current.is_none() {
        let candidates = b",\t;|"
            .iter()
            .copied()
            .filter(|candidate| *candidate != separator)
            .filter_map(|separator| {
                candidate(source, complete, separator).map(|width| (separator, width))
            })
            .collect::<Vec<_>>();
        if candidates.len() == 1 {
            result.suggested_delimiter = Some(char::from(candidates[0].0).to_string());
        }
    }
    // At real EOF the quote checker can report the malformed record and its
    // source line. Only discard an unfinished record from a bounded sample.
    let (prefix, omitted) = if complete {
        (source, false)
    } else {
        complete_prefix(source, false, separator)
    };
    if omitted {
        result.truncated = true;
        result.warning("An incomplete CSV record at the end of the sample is not shown.");
    }
    let (mut records, positions) = reader(prefix, separator, options.recover);
    let mut records = records.records();
    let mut headers = Vec::new();
    let mut expected = 0;
    let mut annotation_width = 0;
    let mut flag_columns = FlagColumns::default();
    if has_headers {
        if let Some(record) = records.next() {
            let record = record.map_err(|error| {
                AppError::Message(format!("Failed to preview CSV header: {error}"))
            })?;
            let start = positions.record(record.position())?;
            if let Some(error) = start.quote_error() {
                return Err(error);
            }
            expected = record.len();
            annotation_width = leading_annotation_width(record.iter());
            validate_width(
                expected,
                annotation_width,
                MAX_CSV_COLUMNS,
                format_args!("CSV header at line {}", start.line),
            )?;
            if restore_annotations {
                flag_columns =
                    FlagColumns::from_headers(record.iter()).map_err(AppError::Message)?;
            }
            headers = record.iter().take(MAX_COLUMNS).map(str::to_owned).collect();
        }
    }
    let mut width = expected;
    let mut rows = Vec::new();
    let mut unequal = false;
    for (index, record) in records.enumerate() {
        if index >= super::MAX_SAMPLE_RECORDS {
            result.truncated = true;
            break;
        }
        job.check_cancelled()?;
        match record {
            Ok(record) => {
                let start = positions.record(record.position())?;
                if let Some(error) = start.quote_error() {
                    result.warning(error.to_string());
                    if options.recover {
                        continue;
                    }
                    result.truncated = true;
                    break;
                }
                if rows.len() == MAX_ROWS {
                    result.truncated = true;
                    break;
                }
                if flag_columns.any() {
                    if let Err(error) = flag_entry(flag_columns, &record) {
                        if options.recover {
                            result.warning(format!(
                                "CSV line {}: Invalid restored annotation: {error}",
                                start.line
                            ));
                            continue;
                        }
                        result.warning(format!(
                            "Invalid annotation at CSV record {} (line {}): {error}",
                            rows.len() + 1,
                            start.line,
                        ));
                        result.truncated = true;
                        break;
                    }
                }
                if !has_headers && rows.is_empty() {
                    expected = record.len();
                }
                unequal |= record.len() != expected;
                validate_width(
                    record.len(),
                    annotation_width,
                    MAX_CSV_COLUMNS,
                    format_args!("CSV record at line {}", start.line),
                )?;
                width = width.max(record.len());
                rows.push(
                    record
                        .iter()
                        .take(MAX_COLUMNS)
                        .map(|text| Some(text.to_owned()))
                        .collect::<Vec<_>>(),
                );
            }
            Err(error) => {
                result.warning(positions.error(&error));
                if options.recover && matches!(error.kind(), csv::ErrorKind::Utf8 { .. }) {
                    continue;
                }
                result.truncated = true;
                break;
            }
        }
    }
    if unequal {
        result.warning("Sampled CSV records have different field counts. Strict import will reject unequal records.");
    }
    if width > MAX_COLUMNS {
        result.truncated = true;
        result.warning("Only the first 20 columns are shown.");
    }
    result.columns = (0..width.min(MAX_COLUMNS))
        .map(|index| {
            let label = headers
                .get(index)
                .filter(|label| !label.is_empty())
                .cloned()
                .unwrap_or_else(|| format!("column {}", index + 1));
            result.clip(&label, 80)
        })
        .collect();
    for mut row in rows {
        row.resize(result.columns.len(), None);
        if !result.add_row(row) {
            break;
        }
    }
    Ok(())
}
