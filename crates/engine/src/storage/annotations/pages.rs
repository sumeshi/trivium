use anyhow::Result;
use rusqlite::Transaction;

use crate::{models::FlagEntry, project_io::PROJECT_BATCH_ROWS};

use super::{read_entry, visit_page_flags_on, AnnotationFields, SCAN_RATIO};

// Finish reading the IDs before a caller changes rows in the same transaction.
pub(in crate::storage) fn annotation_ids_from(
    tx: &Transaction<'_>,
    start: usize,
    limit: usize,
) -> Result<Vec<usize>> {
    tx.prepare_cached("SELECT row_id FROM annotations WHERE row_id >= ?1 ORDER BY row_id LIMIT ?2")?
        .query_map([i64::try_from(start)?, i64::try_from(limit)?], |row| {
            row.get::<_, i64>(0)
        })?
        .map(|id| Ok(usize::try_from(id?)?))
        .collect()
}

pub(in crate::storage) fn sparse_annotation_ids(
    tx: &Transaction<'_>,
    count: usize,
) -> Result<Option<Vec<usize>>> {
    let limit = (count / SCAN_RATIO).min(PROJECT_BATCH_ROWS);
    let ids = annotation_ids_from(tx, 0, limit + 1)?;
    Ok((ids.len() <= limit).then_some(ids))
}

pub(crate) struct AnnotationPages<'a> {
    tx: &'a Transaction<'a>,
    sparse: Option<Vec<usize>>,
}

impl<'a> AnnotationPages<'a> {
    pub fn new(tx: &'a Transaction<'a>, interleaved: Option<&[usize]>) -> Result<Self> {
        let sparse = match interleaved {
            Some(ids) => sparse_annotation_ids(tx, ids.len())?,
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
            let entry = if ids.binary_search(&id).is_ok() {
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
