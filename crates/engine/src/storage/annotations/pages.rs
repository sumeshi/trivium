use anyhow::Result;
use rusqlite::Transaction;

use crate::{
    jobs::JobContext, models::FlagEntry, ops::row_set::RowIndex, project_io::PROJECT_BATCH_ROWS,
};

use super::{read_entry, visit_page_flags_on, AnnotationFields, SCAN_RATIO};

// Finish reading the IDs before a caller changes rows in the same transaction.
pub(in crate::storage) fn annotation_ids_from(
    tx: &Transaction<'_>,
    start: usize,
    limit: usize,
    job: &JobContext,
) -> Result<Vec<usize>> {
    let mut statement = tx.prepare_cached(
        "SELECT row_id FROM annotations WHERE row_id >= ?1 ORDER BY row_id LIMIT ?2",
    )?;
    let mut rows = statement.query([i64::try_from(start)?, i64::try_from(limit)?])?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next()? {
        if ids.len().is_multiple_of(PROJECT_BATCH_ROWS) {
            job.check_cancelled()?;
        }
        ids.push(usize::try_from(row.get::<_, i64>(0)?)?);
    }
    Ok(ids)
}

pub(in crate::storage) fn sparse_annotation_ids(
    tx: &Transaction<'_>,
    count: usize,
    job: &JobContext,
) -> Result<Option<Vec<usize>>> {
    // Only explicit selections need an index. Bound it by the IDs already held,
    // independent of the source file size or the largest row number.
    let limit = count / SCAN_RATIO;
    let ids = annotation_ids_from(tx, 0, limit + 1, job)?;
    Ok((ids.len() <= limit).then_some(ids))
}

pub(crate) struct AnnotationPages<'a> {
    tx: &'a Transaction<'a>,
    sparse: Option<RowIndex>,
}

impl<'a> AnnotationPages<'a> {
    pub fn new(
        tx: &'a Transaction<'a>,
        interleaved: Option<&[usize]>,
        job: &JobContext,
    ) -> Result<Self> {
        let sparse = match interleaved {
            Some(ids) => sparse_annotation_ids(tx, ids.len(), job)?
                .map(|ids| RowIndex::from_sorted(ids, job))
                .transpose()?,
            None => None,
        };
        Ok(Self { tx, sparse })
    }

    pub fn is_sparse(&self) -> bool {
        self.sparse.is_some()
    }

    pub fn visit(
        &self,
        rows: &[usize],
        mut visit: impl FnMut(usize, Option<FlagEntry>) -> Result<bool>,
    ) -> Result<()> {
        let Some(ids) = &self.sparse else {
            return visit_page_flags_on(self.tx, rows, AnnotationFields::Full, visit);
        };
        for &id in rows {
            let entry = if ids.contains(id) {
                read_entry(self.tx, id)?
            } else {
                None
            };
            if !visit(id, entry)? {
                break;
            }
        }
        Ok(())
    }
}
