//! Explicit CSV annotation restoration; ordinary imports keep these as data.
use crate::annotation_columns::{is_annotation_header, ANNOTATION_COLUMNS};
use crate::{error::AppError, models::FlagEntry};

pub(crate) fn check_annotation_headers(
    headers: &csv::StringRecord,
    annotation_width: usize,
    excluded: &[(usize, String)],
    warn: impl FnOnce(&str),
) -> Result<bool, AppError> {
    if annotation_width == 0 {
        if headers.iter().any(is_annotation_header) {
            return Err(AppError::InvalidImportSource(
                "Cannot restore annotations: keep all six Trivium annotation columns first in export order, or import without restoring annotations.".into(),
            ));
        }
        warn("No Trivium annotation columns found. Check the CSV headers and delimiter.");
        return Ok(false);
    }
    for (first, name) in headers.iter().take(ANNOTATION_COLUMNS.len()).enumerate() {
        if let Some((second, _)) = headers
            .iter()
            .enumerate()
            .skip(ANNOTATION_COLUMNS.len())
            .find(|(_, other)| *other == name)
        {
            return Err(AppError::InvalidImportSource(format!(
                "Cannot restore annotations: {name:?} appears in CSV columns {} and {}. Choose which header to keep or import without restoring annotations.",
                first + 1, second + 1
            )));
        }
    }
    if excluded
        .iter()
        .any(|(index, _)| *index < ANNOTATION_COLUMNS.len())
    {
        warn("Annotations are restored even when their source columns are excluded.");
    }
    Ok(true)
}

fn boolean_cell(record: &csv::StringRecord, index: usize) -> Result<bool, AppError> {
    let value = record.get(index).unwrap_or_default().trim();
    if value.is_empty() || value == "0" || value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else if value == "1" || value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else {
        Err(AppError::Message(format!(
            "Invalid {} annotation at column {}. Expected 0/1 or true/false.",
            ANNOTATION_COLUMNS[index],
            index + 1
        )))
    }
}

pub(crate) fn flag_entry(record: &csv::StringRecord) -> Result<Option<FlagEntry>, AppError> {
    let flags = ["safe", "suspicious", "critical"];
    let mut active: Option<usize> = None;
    for (index, header) in ANNOTATION_COLUMNS.iter().take(flags.len()).enumerate() {
        if !boolean_cell(record, index)? {
            continue;
        }
        if let Some(first) = active {
            return Err(AppError::Message(format!(
                "Conflicting flag annotations: {} and {}. Only one flag may be true.",
                ANNOTATION_COLUMNS[first], header
            )));
        }
        active = Some(index);
    }
    let flag = active.map(|index| flags[index]).unwrap_or_default();
    let memo = record
        .get(3)
        .filter(|text| !text.is_empty())
        .map(str::to_string);
    let tags = if let Some(value) = record.get(4) {
        serde_json::from_str::<Vec<String>>(value).map_err(|_| {
            AppError::Message(
                "Invalid trivium-tags-json annotation at column 5. Expected a JSON array of strings.".into(),
            )
        })?
    } else {
        Vec::new()
    };
    let bookmarked = boolean_cell(record, 5)?;
    if flag.is_empty() && memo.is_none() && tags.is_empty() && !bookmarked {
        return Ok(None);
    }
    Ok(Some(FlagEntry {
        flag: flag.into(),
        memo,
        tags,
        bookmarked,
    }))
}
