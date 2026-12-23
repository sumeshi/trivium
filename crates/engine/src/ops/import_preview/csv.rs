use super::{ImportPreview, MAX_COLUMNS, MAX_ROWS};
use crate::{
    annotation_columns::{leading_annotation_width, ANNOTATION_COLUMNS},
    error::AppError,
    import::{
        csv::{
            check_annotation_headers, complete_prefix, flag_entry, strict_min_fields,
            unreadable_tail, validate_recovery_record, validate_width, PhysicalPositions,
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
    record_limit: Option<usize>,
) -> (csv::Reader<impl std::io::Read>, PhysicalPositions) {
    // csv-core consumes one UTF-8 BOM. Supply a marker so a literal leading
    // U+FEFF in already-decoded source text remains evidence.
    let mut bytes = Vec::with_capacity(source.len() + 3);
    bytes.extend_from_slice(b"\xef\xbb\xbf");
    bytes.extend_from_slice(source);
    let positions = PhysicalPositions::default();
    let mut checked = QuoteCheckedReader::new(
        std::io::Cursor::new(bytes),
        separator,
        None,
        positions.clone(),
    );
    if let Some(limit) = record_limit {
        checked = checked.with_record_limit(limit);
    }
    let reader = csv::ReaderBuilder::new()
        .has_headers(false)
        .flexible(flexible)
        .delimiter(separator)
        .from_reader(checked);
    (reader, positions)
}

fn candidate(
    source: &[u8],
    complete: bool,
    separator: u8,
    record_limit: Option<usize>,
) -> Option<usize> {
    let prefix = complete_prefix(source, complete, separator);
    let (mut reader, positions) = reader(prefix, separator, true, record_limit);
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
    preview_with_record_limit(
        source,
        complete,
        delimiter,
        options,
        restore_annotations,
        result,
        job,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn preview_with_record_limit(
    source: &[u8],
    complete: bool,
    delimiter: Option<&str>,
    options: &ImportOptions,
    restore_annotations: bool,
    result: &mut ImportPreview,
    job: &JobContext,
    record_limit: Option<usize>,
) -> Result<(), AppError> {
    let has_headers = options.has_headers;
    if restore_annotations && !has_headers {
        return Err(AppError::Message(
            "Restoring Trivium annotations requires a header row.".into(),
        ));
    }
    let separator = crate::import::csv::build_delimiter(delimiter)?.unwrap_or(b',');
    if !result.columns_only && candidate(source, complete, separator, record_limit).is_none() {
        let candidates = b",\t;|"
            .iter()
            .copied()
            .filter(|candidate| *candidate != separator)
            .filter_map(|separator| {
                candidate(source, complete, separator, record_limit).map(|width| (separator, width))
            })
            .collect::<Vec<_>>();
        if candidates.len() == 1 {
            result.suggested_delimiter = Some(char::from(candidates[0].0).to_string());
        }
    }
    // At real EOF the quote checker can report the malformed record and its
    // source line. Only discard an unfinished record from a bounded sample.
    let prefix = if complete {
        source
    } else {
        complete_prefix(source, false, separator)
    };
    let (mut reader, positions) = reader(
        prefix,
        separator,
        options.recover || restore_annotations,
        record_limit,
    );
    let mut headers = Vec::new();
    let mut expected = 0;
    let mut annotation_width = 0;
    let mut restore = false;
    result.csv_header_width = Some(0);
    if has_headers {
        let mut record = csv::StringRecord::new();
        if reader
            .read_record(&mut record)
            .map_err(|error| AppError::Message(format!("Failed to preview CSV header: {error}")))?
        {
            let start = positions.record(record.position())?;
            if let Some(error) = start.quote_error() {
                return Err(error);
            }
            expected = record.len();
            result.csv_header_width = Some(expected);
            annotation_width = leading_annotation_width(record.iter());
            validate_width(
                expected,
                annotation_width,
                MAX_CSV_COLUMNS,
                format_args!("CSV header at line {}", start.line),
            )?;
            restore = restore_annotations
                && check_annotation_headers(&record, annotation_width, |warning| {
                    result.warning(warning)
                })?;
            headers = record.iter().map(str::to_owned).collect();
            if result.columns_only && !options.recover {
                result.column_sources = headers;
                return Ok(());
            }
        }
    }
    if !result.columns_only
        && restore
        && options
            .excluded_columns
            .iter()
            .any(|(index, _)| *index < ANNOTATION_COLUMNS.len())
    {
        result.warning("Annotations are restored even when their source columns are excluded.");
    }
    let mut width = expected;
    let mut rows = Vec::new();
    let mut unequal = false;
    let mut minimum = strict_min_fields(expected, annotation_width, restore_annotations);
    for (index, record) in reader.byte_records().enumerate() {
        if index >= super::MAX_SAMPLE_RECORDS {
            result.truncated = true;
            break;
        }
        job.check_cancelled()?;
        let raw = match record {
            Ok(raw) => raw,
            Err(error) => {
                // Recovery import keeps the readable prefix when an oversized
                // record or unfinished quote makes only the tail unreadable.
                if options.recover && unreadable_tail(&error).is_some() {
                    result.warning(positions.error(&error));
                    result.truncated = true;
                    break;
                }
                if matches!(error.kind(), csv::ErrorKind::Io(error) if error.kind() == std::io::ErrorKind::InvalidData)
                {
                    return Err(positions.parse_error("CSV data", &error));
                }
                result.warning(positions.error(&error));
                result.truncated = true;
                break;
            }
        };
        let start = positions.record(raw.position())?;
        let record_width = raw.len();
        let record = csv::StringRecord::from_byte_record(raw)
            .map_err(|error| PhysicalPositions::utf8_error(start.line, error.utf8_error()))
            .and_then(|record| match start.quote_error() {
                Some(error) => Err(error.to_string()),
                None => Ok(record),
            });
        if options.recover {
            if let Some(error) = validate_recovery_record(
                record.as_ref().ok(),
                record_width,
                start.line,
                restore,
                annotation_width,
                MAX_CSV_COLUMNS,
            )? {
                result.warning(format!(
                    "CSV line {}: Invalid restored annotation: {error}",
                    start.line
                ));
                continue;
            }
        }
        let record = match record {
            Ok(record) => record,
            Err(warning) => {
                result.warning(warning);
                if options.recover {
                    continue;
                }
                result.truncated = true;
                break;
            }
        };
        if rows.len() == MAX_ROWS {
            result.truncated = true;
            break;
        }
        if !has_headers && rows.is_empty() {
            expected = record_width;
            minimum = expected;
        }
        let unequal_for_strict = !(minimum..=expected).contains(&record_width);
        if !options.recover {
            if unequal_for_strict {
                result.warning(format!(
                    "CSV record at line {} has {record_width} fields; expected {expected}.",
                    start.line
                ));
                result.truncated = true;
                break;
            }
            if restore {
                if let Err(error) = flag_entry(&record) {
                    result.warning(format!(
                        "Invalid annotation at CSV record {} (line {}): {error}",
                        rows.len() + 1,
                        start.line
                    ));
                    result.truncated = true;
                    break;
                }
            }
            validate_width(
                record_width,
                annotation_width,
                MAX_CSV_COLUMNS,
                format_args!("CSV record at line {}", start.line),
            )?;
        }
        unequal |= unequal_for_strict;
        width = width.max(record_width);
        rows.push(record);
    }
    if complete && width == 0 && !result.truncated && result.warnings.is_empty() {
        result.warning(crate::import::csv::NO_READABLE_COLUMNS);
    }
    if unequal {
        result.warning("Sampled CSV records have different field counts. Strict import will reject unequal records.");
    }
    headers.extend((headers.len()..width).map(|index| format!("column {}", index + 1)));
    if result.columns_only {
        result.column_sources = headers;
        return Ok(());
    }
    let mut selected = options.selected_indices(&headers, String::as_str)?;
    result.truncated |= selected.len() > MAX_COLUMNS;
    selected.truncate(MAX_COLUMNS);
    result.columns = selected
        .iter()
        .map(|&index| {
            let label = &headers[index];
            if label.is_empty() {
                format!("column {}", index + 1)
            } else {
                result.clip(label, 80)
            }
        })
        .collect();
    result.column_sources = headers;
    for row in rows {
        if !result.add_row(
            selected
                .iter()
                .map(|&index| row.get(index).map(str::to_owned)),
        ) {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::annotation_columns::MAX_LEADING_ANNOTATION_COLUMNS;
    use std::collections::BTreeMap;

    fn empty_preview() -> ImportPreview {
        ImportPreview {
            columns_only: false,
            column_schema: String::new(),
            column_sources: Vec::new(),
            csv_header_width: None,
            column_labels: BTreeMap::new(),
            columns: Vec::new(),
            rows: Vec::new(),
            missing_columns: BTreeMap::new(),
            encoding: "utf-8".into(),
            bom: false,
            truncated: false,
            suggested_delimiter: None,
            warnings: Vec::new(),
        }
    }

    #[test]
    fn recovery_preview_keeps_the_prefix_for_a_record_too_large_tail() {
        let source =
            b"name,value\nfirst,ok\nsecond,0123456789abcdefghijklmnopqrstuvwxyz\nlast,ok\n";
        let mut recovered = empty_preview();
        preview_with_record_limit(
            source,
            true,
            None,
            &ImportOptions {
                recover: true,
                ..Default::default()
            },
            false,
            &mut recovered,
            &JobContext::none(),
            Some(32),
        )
        .unwrap();
        assert_eq!(
            recovered.rows,
            [vec![Some("first".into()), Some("ok".into())]]
        );
        assert!(recovered.truncated);
        assert!(
            recovered
                .warnings
                .iter()
                .any(|warning| warning.contains("32 byte") && warning.contains("line 3")),
            "{:?}",
            recovered.warnings
        );

        let mut strict = empty_preview();
        let error = preview_with_record_limit(
            source,
            true,
            None,
            &ImportOptions::default(),
            false,
            &mut strict,
            &JobContext::none(),
            Some(32),
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("32 byte") && error.to_string().contains("line 3"),
            "{error}"
        );
    }

    #[test]
    fn recovery_preview_keeps_an_oversized_column_count_fatal() {
        let source = format!(
            "id\n{}x\n",
            "x,".repeat(MAX_CSV_COLUMNS + MAX_LEADING_ANNOTATION_COLUMNS + 1)
        );
        let mut result = empty_preview();
        let error = preview_with_record_limit(
            source.as_bytes(),
            true,
            None,
            &ImportOptions {
                recover: true,
                ..Default::default()
            },
            false,
            &mut result,
            &JobContext::none(),
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains("exceeds the limit"), "{error}");
    }
}
