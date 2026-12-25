use std::{collections::HashMap, path::Path};

use anyhow::{bail, Context, Result};
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    error::AppError,
    jobs::JobContext,
    storage::{existing_annotation_connection, AnnotationVersion},
    store::ProjectsStore,
};

const PAGE_SIZE: usize = 100;
const MAX_TAGS: usize = 10_000;
const MAX_LABEL_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListProjectTagsPayload {
    pub project_id: Uuid,
    #[serde(default)]
    pub offset: usize,
}

#[derive(Debug, PartialEq, Eq, Serialize, ts_rs::TS)]
pub struct TagCount {
    pub tag: String,
    pub count: usize,
}

#[derive(Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct TagInventory {
    pub tags: Vec<TagCount>,
    pub total: usize,
    pub offset: usize,
    pub page_size: usize,
    #[serde(rename = "annotation_snapshot")]
    pub annotation_snapshot: AnnotationVersion,
}

pub fn list_project_tags(
    store: &ProjectsStore,
    payload: ListProjectTagsPayload,
    job: &JobContext,
) -> Result<TagInventory, AppError> {
    job.check_cancelled()?;
    if store.try_find(&payload.project_id)?.is_none() {
        return Err(AppError::NotFound("Project not found.".into()));
    }
    read_tag_inventory(
        &store.database_path(&payload.project_id),
        payload.offset,
        job,
    )
}

fn read_tag_inventory(
    path: &Path,
    offset: usize,
    job: &JobContext,
) -> Result<TagInventory, AppError> {
    let mut db = existing_annotation_connection(path)?;
    let tx = db.transaction().map_err(anyhow::Error::from)?;
    let snapshot = crate::storage::annotation_state(&tx)?.version;
    let inventory = tag_inventory(&tx, offset, snapshot, job)?;
    drop(tx);
    db.finish_read()?;
    Ok(inventory)
}

fn tag_inventory(
    db: &Connection,
    offset: usize,
    annotation_snapshot: AnnotationVersion,
    job: &JobContext,
) -> Result<TagInventory> {
    let mut statement = db.prepare(
        "SELECT annotations.row_id, tag.value
         FROM annotations CROSS JOIN json_each(annotations.entry, '$.tags') AS tag
         WHERE tag.type='text' ORDER BY annotations.row_id",
    )?;
    let mut rows = statement.query([])?;
    // Keep the last source row per label so duplicate tags within one row are counted once.
    let mut counts: HashMap<String, (usize, i64)> = HashMap::new();
    let mut label_bytes = 0usize;
    while let Some(row) = rows.next()? {
        job.check_cancelled()?;
        let source_row: i64 = row.get(0)?;
        let tag = row.get_ref(1)?.as_str().context("Invalid saved tag.")?;
        if let Some((count, last_row)) = counts.get_mut(tag) {
            if *last_row != source_row {
                *count += 1;
                *last_row = source_row;
            }
        } else {
            label_bytes = label_bytes.saturating_add(tag.len());
            if counts.len() == MAX_TAGS || label_bytes > MAX_LABEL_BYTES {
                bail!("This project has too many distinct tags to list.");
            }
            counts.insert(tag.to_owned(), (1, source_row));
        }
    }
    job.check_cancelled()?;
    let mut tags: Vec<_> = counts
        .into_iter()
        .map(|(tag, (count, _))| TagCount { tag, count })
        .collect();
    tags.sort_unstable_by(|a, b| b.count.cmp(&a.count).then_with(|| a.tag.cmp(&b.tag)));
    let total = tags.len();
    let offset = offset.min(total.saturating_sub(1) / PAGE_SIZE * PAGE_SIZE);
    Ok(TagInventory {
        tags: tags.into_iter().skip(offset).take(PAGE_SIZE).collect(),
        total,
        offset,
        page_size: PAGE_SIZE,
        annotation_snapshot,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tag_read_after_metadata_lookup_cannot_recreate_a_deleted_case() {
        let root = tempfile::tempdir().unwrap();
        let store = ProjectsStore::new(root.path().join("cases")).unwrap();
        let id = Uuid::new_v4();
        store
            .insert(
                serde_json::from_value(serde_json::json!({
                    "id": id, "name": "deleted", "created_at": "2026-12-01T00:00:00Z",
                    "total_records": 1,
                    "created_with_version": crate::version::CURRENT, "has_json_types": false, "columns": []
                }))
                .unwrap(),
            )
            .unwrap();
        // Deterministically interleave deletion between the lookup and the
        // exact database-read step used by list_project_tags.
        assert!(store.try_find(&id).unwrap().is_some());
        crate::ops::projects::delete_project(
            &store,
            crate::ops::projects::ProjectRequest { project_id: id },
        )
        .unwrap();
        let result = read_tag_inventory(&store.database_path(&id), 0, &JobContext::none());
        assert!(
            !store.project_dir(&id).exists(),
            "A tag read recreated the deleted case directory"
        );
        assert!(result.is_err());
    }

    fn database() -> Connection {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE annotations(row_id INTEGER PRIMARY KEY, entry TEXT NOT NULL);",
        )
        .unwrap();
        db
    }

    fn tags_for(db: &Connection, row: i64, tags: &[&str]) {
        db.execute(
            "INSERT INTO annotations VALUES (?1, ?2)",
            rusqlite::params![row, serde_json::json!({"tags": tags}).to_string()],
        )
        .unwrap();
    }

    #[test]
    fn exact_tag_counts_are_distinct_per_row_and_ranked() {
        let db = database();
        tags_for(&db, 7, &["beta", "Alpha", "beta"]);
        tags_for(&db, 3, &["beta", "alpha", "beta"]);
        tags_for(&db, 9, &[" alpha ", "日本語"]);
        tags_for(&db, 10, &[]);
        let result =
            tag_inventory(&db, 0, AnnotationVersion::default(), &JobContext::none()).unwrap();
        let counts: Vec<_> = result
            .tags
            .iter()
            .map(|entry| (entry.tag.as_str(), entry.count))
            .collect();
        assert_eq!(
            counts,
            [
                ("beta", 2),
                (" alpha ", 1),
                ("Alpha", 1),
                ("alpha", 1),
                ("日本語", 1)
            ]
        );
        assert_eq!(result.total, 5);
    }

    #[test]
    fn pagination_retains_the_global_ranking_and_bounds_offsets() {
        let db = database();
        let tags: Vec<_> = (0..PAGE_SIZE + 1)
            .rev()
            .map(|index| format!("tag-{index:03}"))
            .collect();
        tags_for(&db, 0, &tags.iter().map(String::as_str).collect::<Vec<_>>());
        let job = JobContext::none();
        let first = tag_inventory(&db, 0, AnnotationVersion::default(), &job).unwrap();
        assert_eq!(first.total, PAGE_SIZE + 1);
        assert_eq!(first.tags.len(), PAGE_SIZE);
        assert_eq!(first.tags[0].tag, "tag-000");
        let last = tag_inventory(&db, usize::MAX, AnnotationVersion::default(), &job).unwrap();
        assert_eq!(last.offset, PAGE_SIZE);
        assert_eq!(last.tags.len(), 1);
        assert_eq!(last.tags[0].tag, format!("tag-{PAGE_SIZE:03}"));
    }
}
