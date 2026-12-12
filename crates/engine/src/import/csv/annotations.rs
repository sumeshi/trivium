//! Explicit CSV annotation restoration; ordinary imports keep these as data.
use crate::annotation_columns::{leading_block, matches_header, ANNOTATION_COLUMNS};
use crate::{error::AppError, models::FlagEntry};

fn boolean_cell(
    record: &csv::StringRecord,
    index: Option<usize>,
    name: &str,
) -> Result<bool, AppError> {
    let Some(index) = index else { return Ok(false) };
    let original = record.get(index).unwrap_or_default();
    let value = original.trim();
    if value.is_empty() || value == "0" || value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else if value == "1" || value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else {
        Err(AppError::Message(format!(
            "Invalid {name} annotation at column {}: {original:?}. Expected 0/1 or true/false.",
            index + 1
        )))
    }
}

pub(crate) fn flag_entry(
    columns: FlagColumns,
    record: &csv::StringRecord,
) -> Result<Option<FlagEntry>, AppError> {
    let mut active = Vec::new();
    for (index, name, flag) in [
        (columns.safe, "trivium-safe", "safe"),
        (columns.suspicious, "trivium-suspicious", "suspicious"),
        (columns.critical, "trivium-critical", "critical"),
    ] {
        if boolean_cell(record, index, name)? {
            active.push((index.expect("a present boolean cell"), name, flag));
        }
    }
    if active.len() > 1 {
        let values = active
            .iter()
            .map(|(index, name, _)| format!("{name}={:?}", record.get(*index).unwrap_or_default()))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(AppError::Message(format!(
            "Conflicting flag annotations: {values}. Only one flag may be true."
        )));
    }
    let flag = active
        .first()
        .map(|(_, _, flag)| *flag)
        .unwrap_or_default()
        .to_string();
    let bookmarked = boolean_cell(record, columns.bookmarked, "trivium-bookmarked")?;
    let memo_value = columns
        .memo
        .and_then(|column| record.get(column))
        .filter(|text| !text.is_empty())
        .map(str::to_string);
    let tags = if let Some(value) = columns.tags_json.and_then(|column| record.get(column)) {
        serde_json::from_str::<Vec<String>>(value).map_err(|e| {
            AppError::Message(format!("Invalid trivium-tags-json annotation: {}", e))
        })?
    } else {
        Vec::new()
    };
    if flag.is_empty() && memo_value.is_none() && tags.is_empty() && !bookmarked {
        return Ok(None);
    }
    Ok(Some(FlagEntry {
        flag,
        memo: memo_value,
        tags,
        bookmarked,
    }))
}

/// Source column positions of the optional annotation side channel.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct FlagColumns {
    safe: Option<usize>,
    suspicious: Option<usize>,
    critical: Option<usize>,
    memo: Option<usize>,
    tags_json: Option<usize>,
    bookmarked: Option<usize>,
}

impl FlagColumns {
    fn find(headers: &[&str], name: &str) -> Result<Option<usize>, String> {
        let mut matches = headers
            .iter()
            .enumerate()
            .filter(|(_, header)| **header == name);
        let Some((first, _)) = matches.next() else {
            return Ok(None);
        };
        if let Some((second, _)) = matches.next() {
            return Err(format!(
                "Cannot restore annotations: {name:?} appears in CSV columns {} and {}. Choose which header to keep or import without restoring annotations.",
                first + 1, second + 1
            ));
        }
        Ok(Some(first))
    }

    pub(crate) fn from_headers<'a>(
        headers: impl Iterator<Item = &'a str>,
        warn: impl FnOnce(String),
    ) -> Result<Self, String> {
        let headers: Vec<_> = headers.collect();
        if let Some(block) = headers.get(..ANNOTATION_COLUMNS.len()) {
            if leading_block(block).is_some() {
                for header in block {
                    Self::find(&headers, header)?;
                }
                return Ok(Self {
                    safe: Some(0),
                    suspicious: Some(1),
                    critical: Some(2),
                    memo: Some(3),
                    tags_json: Some(4),
                    bookmarked: Some(5),
                });
            }
        }
        // A partial export can omit any column, including an earlier suffix.
        let mut skipped = Vec::new();
        for canonical in ANNOTATION_COLUMNS {
            let present = headers.contains(&canonical);
            for &name in &headers {
                if name == canonical || !matches_header(name, canonical) {
                    continue;
                }
                if present {
                    return Err(format!(
                        "Cannot restore annotations: multiple possible {canonical:?} columns. Keep the complete Trivium annotation block at the front, rename ambiguous headers or import without restoring annotations."
                    ));
                }
                skipped.push(name);
            }
        }
        let columns = Self {
            safe: Self::find(&headers, "trivium-safe")?,
            suspicious: Self::find(&headers, "trivium-suspicious")?,
            critical: Self::find(&headers, "trivium-critical")?,
            memo: Self::find(&headers, "trivium-memo")?,
            tags_json: Self::find(&headers, "trivium-tags-json")?,
            bookmarked: Self::find(&headers, "trivium-bookmarked")?,
        };
        if !skipped.is_empty() {
            skipped.sort_unstable();
            skipped.dedup();
            warn(format!(
                "Trivium keeps {} as data only. To restore suffixed annotations, keep all six annotation columns first in the CSV.",
                skipped.join(", ")
            ));
        } else if !columns.any() {
            warn(
                "No Trivium annotation columns found. Check the CSV headers and delimiter.".into(),
            );
        }
        Ok(columns)
    }

    pub(crate) fn any(self) -> bool {
        self.safe.is_some()
            || self.suspicious.is_some()
            || self.critical.is_some()
            || self.memo.is_some()
            || self.tags_json.is_some()
            || self.bookmarked.is_some()
    }
}
