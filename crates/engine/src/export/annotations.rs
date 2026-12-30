use super::{csv::write_columns, ranks::RowRanks, sorted_runs::ExternalSorter};
use std::{collections::HashSet, io::Write, path::Path};

use polars::prelude::{Column, NamedFrom, Series};

use crate::{
    annotation_columns::ANNOTATION_COLUMNS,
    error::AppError,
    flags::recognized_flag_value,
    jobs::JobContext,
    models::{FlagEntry, ProjectMeta},
    ops::analysis_data::AnalysisSource,
    project_io::PROJECT_BATCH_ROWS,
    storage::{self, AnnotationAccess, AnnotationFields, AnnotationPages},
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

#[derive(Default)]
struct Batch {
    safe: Vec<i32>,
    suspicious: Vec<i32>,
    critical: Vec<i32>,
    memo: Vec<String>,
    tags: Vec<String>,
    bookmarked: Vec<i32>,
    bytes: usize,
}

impl Batch {
    fn with_capacity(rows: usize) -> Self {
        Self {
            safe: Vec::with_capacity(rows),
            suspicious: Vec::with_capacity(rows),
            critical: Vec::with_capacity(rows),
            memo: Vec::with_capacity(rows),
            tags: Vec::with_capacity(rows),
            bookmarked: Vec::with_capacity(rows),
            bytes: 0,
        }
    }

    fn push(&mut self, entry: Option<FlagEntry>) -> anyhow::Result<bool> {
        const BATCH_BYTES: usize = 8 * 1024 * 1024;
        let (flag, note, labels, marked) = match entry {
            Some(entry) => (
                recognized_flag_value(&entry.flag).unwrap_or_default(),
                entry.memo.unwrap_or_default(),
                serde_json::to_string(&entry.tags)?,
                entry.bookmarked,
            ),
            None => ("", String::new(), "[]".into(), false),
        };
        self.bytes += note.len() + labels.len();
        self.safe.push(i32::from(flag == "safe"));
        self.suspicious.push(i32::from(flag == "suspicious"));
        self.critical.push(i32::from(flag == "critical"));
        self.memo.push(note);
        self.tags.push(labels);
        self.bookmarked.push(i32::from(marked));
        Ok(self.bytes < BATCH_BYTES && self.memo.len() < PROJECT_BATCH_ROWS)
    }

    fn columns(self, planned: &[PlannedColumn]) -> Vec<Column> {
        let columns = [
            Series::new("safe".into(), self.safe),
            Series::new("suspicious".into(), self.suspicious),
            Series::new("critical".into(), self.critical),
            Series::new("memo".into(), self.memo),
            Series::new("tags".into(), self.tags),
            Series::new("bookmarked".into(), self.bookmarked),
        ];
        planned
            .iter()
            .zip(columns)
            .map(|(planned, series)| series.with_name(planned.internal.clone().into()).into())
            .collect()
    }
}

pub(super) fn read_columns(
    pages: Option<&AnnotationPages<'_>>,
    rows: &[usize],
    planned: &[PlannedColumn],
    job: &JobContext,
) -> Result<(usize, Vec<Column>), AppError> {
    let Some(pages) = pages else {
        return Ok((rows.len(), Vec::new()));
    };
    let mut batch = Batch::with_capacity(rows.len());
    pages.visit(rows, |_, entry| {
        if batch.memo.len().is_multiple_of(1024) {
            job.check_cancelled()?;
        }
        batch.push(entry)
    })?;
    Ok((batch.memo.len(), batch.columns(planned)))
}

// A sorted annotations-only export needs no source columns. Only stored
// annotations need sorting; blank records can be filled in display order.
pub(super) fn write_only(
    source: &AnalysisSource,
    tx: rusqlite::Transaction<'_>,
    plan: &[PlannedColumn],
    workspace: &Path,
    writer: &mut impl Write,
    job: &JobContext,
) -> Result<usize, AppError> {
    let total = source.meta.total_records;
    let len = source.rows.len();
    let interleaved = source
        .rows
        .interleaved()
        .filter(|ids| ids.len() > PROJECT_BATCH_ROWS);
    // Avoid writing millions of ranks to disk to locate just a few annotations.
    let index_limit = interleaved
        .filter(|_| RowRanks::would_spill(total, len))
        .map(|_| len / 8);
    let pages = AnnotationPages::new(&tx, index_limit, job)?;
    let mut sorted = interleaved.filter(|_| !pages.is_sparse());
    if sorted.is_some()
        && matches!(
            storage::annotation_access(&tx, 0..=total.saturating_sub(1), len)?,
            AnnotationAccess::Lookup
        )
    {
        sorted = None;
    }
    let Some(ids) = sorted else {
        let mut written = 0;
        while written < len {
            let ids = source
                .rows
                .page(written..(written + PROJECT_BATCH_ROWS).min(len));
            let (count, output) = read_columns(Some(&pages), &ids, plan, job)?;
            write_columns(writer, output, None, None, job)?;
            written += count;
        }
        return Ok(written);
    };
    let mut ranks = None;
    let mut sorter = ExternalSorter::new(&workspace.join("records"))?;
    let mut positions = Vec::new();
    let mut stored = 0;
    let mut batch = Batch::default();
    let mut flush = |batch: &mut Batch, positions: &mut Vec<usize>| -> Result<(), AppError> {
        let output = std::mem::take(batch).columns(plan);
        write_columns(writer, output, Some((&mut sorter, positions)), None, job)?;
        positions.clear();
        Ok(())
    };
    storage::visit_matching_flags_on(
        &tx,
        AnnotationFields::Full,
        |id| {
            job.check_cancelled()?;
            let ranks = match &mut ranks {
                Some(index) => index,
                None => ranks.insert(RowRanks::new(total, ids, &workspace.join("ranks"), job)?),
            };
            Ok(ranks.get(id, job)?)
        },
        |rank, entry| {
            stored += 1;
            positions.push(rank);
            if !batch.push(Some(entry))? {
                flush(&mut batch, &mut positions)?;
            }
            Ok(())
        },
    )?;
    drop(tx);
    drop(ranks);
    if !positions.is_empty() {
        flush(&mut batch, &mut positions)?;
    }
    let mut empty = Batch::default();
    empty.push(None)?;
    let mut blank = Vec::new();
    write_columns(&mut blank, empty.columns(plan), None, None, job)?;
    job.report_progress(2, Some(3), Some("Ordering CSV".into()));
    sorter
        .finish(job)?
        .write_filled(writer, len, stored, &blank, job)?;
    Ok(len)
}
