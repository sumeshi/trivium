use std::collections::{HashMap, HashSet};

use polars::prelude::{NamedFrom, Series};

use crate::{
    annotation_columns::ANNOTATION_COLUMNS,
    flags::normalize_flag_value,
    models::{FlagEntry, ProjectMeta},
};

pub(crate) struct PlannedColumn {
    internal: String,
    pub(crate) header: String,
}

/// Plan the exported headers and independent internal series names.
pub(crate) fn plan_annotation_columns(
    source: &ProjectMeta,
    columns: &[String],
    warnings: &mut Vec<String>,
) -> Vec<PlannedColumn> {
    let headers = super::headers::GeneratedHeaders::new(source);
    let mut used_internals: HashSet<String> = columns.iter().cloned().collect();
    let mut planned = Vec::with_capacity(ANNOTATION_COLUMNS.len());

    for canonical in ANNOTATION_COLUMNS {
        let header = headers.annotation(canonical);
        if header != canonical {
            warnings.push(format!(
                "Column '{}' conflicts with a data column; exported as '{}'.",
                canonical, header
            ));
        }

        let base = format!("__export_{}", canonical.replace('-', "_"));
        let mut internal = base.clone();
        let mut internal_counter = 2;
        while used_internals.contains(&internal) {
            internal = format!("{}_{}", base, internal_counter);
            internal_counter += 1;
        }
        used_internals.insert(internal.clone());
        planned.push(PlannedColumn { internal, header });
    }
    planned
}

pub(crate) struct AnnotationSeries {
    safe: Vec<i32>,
    suspicious: Vec<i32>,
    critical: Vec<i32>,
    memo: Vec<String>,
    tags: Vec<String>,
    bookmarked: Vec<i32>,
}

/// Builds the independent annotation columns from user annotations only.
/// Tags use an explicit JSON-array column and are never stored as memo text.
pub(crate) fn build_annotations(
    rows: &[usize],
    flags: &HashMap<usize, FlagEntry>,
) -> serde_json::Result<AnnotationSeries> {
    let mut safe = vec![0; rows.len()];
    let mut suspicious = vec![0; rows.len()];
    let mut critical = vec![0; rows.len()];
    let mut memo = vec![String::new(); rows.len()];
    let mut tags = vec!["[]".to_string(); rows.len()];
    let mut bookmarked = vec![0; rows.len()];

    for (i, row) in rows.iter().enumerate() {
        let user_flag = flags
            .get(row)
            .map(|entry| normalize_flag_value(&entry.flag))
            .unwrap_or_default();
        let final_memo = flags
            .get(row)
            .and_then(|entry| entry.memo.clone())
            .unwrap_or_default();

        match user_flag.as_str() {
            "safe" => safe[i] = 1,
            "suspicious" => suspicious[i] = 1,
            "critical" => critical[i] = 1,
            _ => {}
        }
        memo[i] = final_memo;

        if let Some(entry) = flags.get(row) {
            tags[i] = serde_json::to_string(&entry.tags)?;
            bookmarked[i] = if entry.bookmarked { 1 } else { 0 };
        }
    }

    Ok(AnnotationSeries {
        safe,
        suspicious,
        critical,
        memo,
        tags,
        bookmarked,
    })
}

/// Renames the derived series to the planned internal names so they cannot
/// collide with a data column that uses the same internal name.
pub(crate) fn annotation_series(
    annotations: AnnotationSeries,
    planned: &[PlannedColumn],
) -> Vec<polars::prelude::Column> {
    let series = [
        Series::new("safe".into(), annotations.safe),
        Series::new("suspicious".into(), annotations.suspicious),
        Series::new("critical".into(), annotations.critical),
        Series::new("memo".into(), annotations.memo),
        Series::new("tags".into(), annotations.tags),
        Series::new("bookmarked".into(), annotations.bookmarked),
    ];
    planned
        .iter()
        .zip(series)
        .map(|(planned, series)| series.with_name(planned.internal.clone().into()).into())
        .collect()
}
