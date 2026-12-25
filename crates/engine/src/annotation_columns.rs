//! CSV exports prepend this complete block before the unchanged source columns.
//! Restore uses the block's actual positions even when source-name collisions
//! cause export to suffix its headers.

use std::collections::HashSet;

use crate::{import::csv::duplicate_headers, models::ProjectMeta};

pub(crate) const ANNOTATION_COLUMNS: [&str; 6] = [
    "trivium-safe",
    "trivium-suspicious",
    "trivium-critical",
    "trivium-memo",
    "trivium-tags-json",
    "trivium-bookmarked",
];

/// Allow bounded annotation history without changing the data column limit.
/// Each annotated re-export can prepend one more complete block.
pub(crate) const MAX_LEADING_ANNOTATION_COLUMNS: usize = 16 * ANNOTATION_COLUMNS.len();

fn matches_header(actual: &str, canonical: &str) -> bool {
    actual == canonical
        || actual
            .strip_prefix(canonical)
            .and_then(|suffix| suffix.strip_prefix('_'))
            .filter(|suffix| {
                !suffix.starts_with('0') && suffix.bytes().all(|byte| byte.is_ascii_digit())
            })
            .and_then(|suffix| suffix.parse::<usize>().ok())
            .is_some_and(|index| index >= 2)
}

pub(crate) fn is_annotation_header(header: &str) -> bool {
    ANNOTATION_COLUMNS
        .iter()
        .any(|name| matches_header(header, name))
}

pub(crate) fn possible_annotation(header: &str) -> Option<&'static str> {
    ANNOTATION_COLUMNS
        .into_iter()
        .chain(["trivium-tags"])
        .find(|name| matches_header(header, name))
}

fn leading_block(headers: &[&str]) -> bool {
    headers.len() == ANNOTATION_COLUMNS.len()
        && headers
            .iter()
            .zip(ANNOTATION_COLUMNS)
            .all(|(actual, canonical)| matches_header(actual, canonical))
}

pub(crate) fn leading_annotation_width<'a>(
    headers: impl Iterator<Item = &'a str> + Clone,
) -> usize {
    let width = ANNOTATION_COLUMNS.len();
    let prefix: Vec<_> = headers
        .clone()
        .take(MAX_LEADING_ANNOTATION_COLUMNS)
        .collect();
    let complete = prefix
        .chunks_exact(width)
        .take_while(|block| leading_block(block))
        .count()
        * width;
    if complete <= width {
        return complete;
    }

    // The exporter never uses an annotation header that appears again in
    // the output. An ambiguous name stops the history exemption, while the
    // original single-block recognition still applies.
    let duplicates = duplicate_headers(headers);
    prefix[..complete]
        .chunks_exact(width)
        .take_while(|block| block.iter().all(|name| !duplicates.contains(name)))
        .count()
        .max(1)
        * width
}

// A generated value can combine data from multiple columns or logs.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum AnnotationHistory {
    Possible,
    Known,
}

impl AnnotationHistory {
    pub fn selected(meta: &ProjectMeta, included: impl Fn(&String) -> bool) -> Option<Self> {
        let annotations = annotation_sources(meta);
        if annotations.known.iter().any(&included) {
            Some(Self::Known)
        } else if annotations.possible.iter().any(included) {
            Some(Self::Possible)
        } else {
            None
        }
    }

    pub fn record(self, report: &mut crate::import::options::ImportReport, id: String) {
        match self {
            Self::Known => report
                .derived_annotation_columns
                .get_or_insert_default()
                .push(id),
            Self::Possible => report.derived_possible_annotation_columns.push(id),
        }
    }
}

#[derive(Default)]
pub(crate) struct AnnotationSources {
    pub known: Vec<String>,
    pub possible: Vec<String>,
}

pub(crate) fn annotation_sources(meta: &ProjectMeta) -> AnnotationSources {
    let mut sources = AnnotationSources::default();
    if meta.source_format.as_deref() != Some("csv") {
        return sources;
    }
    let report = meta.import_report.as_ref();
    let known: HashSet<_> = match report.and_then(|r| r.derived_annotation_columns.as_ref()) {
        Some(mapped) => mapped.iter().map(String::as_str).collect(),
        None => original_annotation_ids(meta),
    };
    let possible: HashSet<_> = report
        .into_iter()
        .flat_map(|r| &r.derived_possible_annotation_columns)
        .collect();
    for column in &meta.columns {
        if known.contains(column.id.as_str()) {
            sources.known.push(column.id.clone());
        } else if possible.contains(&column.id) || possible_annotation(&column.source).is_some() {
            sources.possible.push(column.id.clone());
        }
    }
    sources
}

// Export privacy checks cover the entire CSV, independently of the bounded
// leading-block allowance used for the import width limit.
fn original_annotation_ids(meta: &ProjectMeta) -> HashSet<&str> {
    let headers: Vec<_> = meta
        .columns
        .iter()
        .map(|column| column.source.as_str())
        .collect();
    let duplicates = duplicate_headers(headers.iter().copied());
    let mut ids = HashSet::new();
    let width = ANNOTATION_COLUMNS.len();
    for (start, block) in headers.windows(width).enumerate() {
        if leading_block(block) && !block.iter().any(|name| duplicates.contains(name)) {
            ids.extend(
                meta.columns[start..start + width]
                    .iter()
                    .map(|column| column.id.as_str()),
            );
        }
    }
    ids
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_exemption_is_bounded_and_excludes_ambiguous_block_names() {
        let mut headers = Vec::from(ANNOTATION_COLUMNS.map(str::to_owned));
        headers.extend(
            (2..=17)
                .flat_map(|round| ANNOTATION_COLUMNS.map(move |name| format!("{name}_{round}"))),
        );
        assert_eq!(
            leading_annotation_width(headers.iter().map(String::as_str)),
            MAX_LEADING_ANNOTATION_COLUMNS,
        );

        headers.push("trivium-memo_2".into());
        assert_eq!(
            leading_annotation_width(headers.iter().map(String::as_str)),
            ANNOTATION_COLUMNS.len(),
        );
    }
}
