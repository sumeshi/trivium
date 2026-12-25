use std::collections::HashSet;

use polars::prelude::{Column, NamedFrom, Series};

use crate::{
    annotation_columns::ANNOTATION_COLUMNS,
    error::AppError,
    flags::recognized_flag_value,
    jobs::JobContext,
    models::ProjectMeta,
    storage::{visit_page_flags_on, AnnotationFields},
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

/// Read a prefix of this source batch. Finish the current row even if its
/// annotation alone exceeds the target size.
pub(super) fn read_columns(
    tx: Option<&rusqlite::Transaction<'_>>,
    rows: &[usize],
    planned: &[PlannedColumn],
    job: &JobContext,
) -> Result<(usize, Vec<Column>), AppError> {
    const BATCH_BYTES: usize = 8 * 1024 * 1024;
    let Some(tx) = tx else {
        return Ok((rows.len(), Vec::new()));
    };
    let mut safe = Vec::with_capacity(rows.len());
    let mut suspicious = Vec::with_capacity(rows.len());
    let mut critical = Vec::with_capacity(rows.len());
    let mut memo = Vec::with_capacity(rows.len());
    let mut tags = Vec::with_capacity(rows.len());
    let mut bookmarked = Vec::with_capacity(rows.len());
    let mut bytes = 0;
    visit_page_flags_on(tx, rows, AnnotationFields::Full, |_, entry| {
        if memo.len().is_multiple_of(1024) {
            job.check_cancelled()?;
        }
        let (flag, note, labels, marked) = match entry {
            Some(entry) => (
                recognized_flag_value(&entry.flag).unwrap_or_default(),
                entry.memo.unwrap_or_default(),
                serde_json::to_string(&entry.tags)?,
                entry.bookmarked,
            ),
            None => ("", String::new(), "[]".into(), false),
        };
        bytes += note.len() + labels.len();
        safe.push(i32::from(flag == "safe"));
        suspicious.push(i32::from(flag == "suspicious"));
        critical.push(i32::from(flag == "critical"));
        memo.push(note);
        tags.push(labels);
        bookmarked.push(i32::from(marked));
        Ok(bytes < BATCH_BYTES)
    })?;
    let len = memo.len();
    let columns = [
        Series::new("safe".into(), safe),
        Series::new("suspicious".into(), suspicious),
        Series::new("critical".into(), critical),
        Series::new("memo".into(), memo),
        Series::new("tags".into(), tags),
        Series::new("bookmarked".into(), bookmarked),
    ];
    let output = planned
        .iter()
        .zip(columns)
        .map(|(planned, series)| series.with_name(planned.internal.clone().into()).into())
        .collect();
    Ok((len, output))
}
