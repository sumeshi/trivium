//! Query-local metadata reuse must preserve saved annotations and row ordering.

use crate::common;
use std::{fs, fs::File, sync::Arc};
use trivium_engine::annotation::AnnotationPatch;
use trivium_engine::ops::rows::QueryFilters;

use polars::prelude::*;
use uuid::Uuid;

use trivium_engine::{
    jobs::{queue_job, request_cancel, JobContext, JobKind, ProgressFn},
    models::UpdateFlagResponse,
    ops::rows::{
        locate_project_row, locate_project_row_with_job, reset_resolve_count, resolve_count,
        LocateRowPayload, QueryRowsResponse, QuerySpec,
    },
    project_io::{read_page_rows_dataframe, read_page_rows_dataframe_with_job},
    store::ProjectsStore,
};

struct Fixture {
    root: tempfile::TempDir,
    store: ProjectsStore,
    id: Uuid,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("rows.csv");
        fs::write(
            &source,
            "name,key\nkeep,30\ndrop,1\nkeep,10\ndrop,3\nkeep,40\nkeep,20\n",
        )
        .unwrap();
        let store = ProjectsStore::new(root.path().to_owned()).unwrap();
        let id = common::import(&store, &source);
        Self { root, store, id }
    }

    fn query(&self, spec: QuerySpec) -> QueryRowsResponse {
        common::page(&self.store, self.id, spec, 0, 10)
    }

    fn annotate(
        &self,
        row: usize,
        flag: &str,
        bookmarked: bool,
        tags: &[&str],
    ) -> UpdateFlagResponse {
        common::annotate(
            &self.store,
            self.id,
            row,
            AnnotationPatch {
                flag: Some(flag.into()),
                memo: Some(Some(format!("Checked row {row} as {flag}"))),
                tags: Some(tags.iter().map(|tag| (*tag).into()).collect()),
                bookmarked: Some(bookmarked),
                ..Default::default()
            },
        )
        .unwrap()
    }
}

fn row_ids(response: &QueryRowsResponse) -> Vec<usize> {
    response.rows.iter().map(|row| row.row_index).collect()
}

#[test]
fn portable_case_copies_keep_independent_cached_bookmarks() {
    let _guard = common::serial();
    let first = Fixture::new();
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().to_owned()).unwrap();
    let id = first.id;
    let second = Fixture { root, store, id };
    let original = first.store.project_dir(&id).join("data.parquet");
    let copy = second.store.project_dir(&id).join("data.parquet");
    fs::create_dir_all(second.store.project_dir(&id)).unwrap();
    fs::copy(
        first.store.database_path(&id),
        second.store.database_path(&id),
    )
    .unwrap();
    fs::copy(&original, &copy).unwrap();
    File::options()
        .write(true)
        .open(&copy)
        .unwrap()
        .set_modified(fs::metadata(original).unwrap().modified().unwrap())
        .unwrap();

    let left = first.annotate(0, "safe", true, &[]);
    let right = second.annotate(2, "safe", true, &[]);
    assert_eq!(left.revision, right.revision);
    let bookmarks = common::filtered(QueryFilters {
        bookmarked_only: Some(true),
        ..Default::default()
    });
    assert_eq!(row_ids(&first.query(bookmarks.clone())), [0]);
    let narrowed = QuerySpec {
        filters: QueryFilters {
            search: Some("keep".into()),
            ..bookmarks.clone().filters
        },
        ..bookmarks.clone()
    };
    assert_eq!(row_ids(&second.query(narrowed)), [2]);
    assert_eq!(row_ids(&second.query(bookmarks.clone())), [2]);
    assert_eq!(row_ids(&first.query(bookmarks)), [0]);
}

#[test]
fn data_only_cached_pages_keep_current_annotations_and_distinct_counts() {
    let _guard = common::serial();
    let fixture = Fixture::new();
    let spec = common::filtered(QueryFilters {
        search: Some("NAME:keep".into()),
        ..Default::default()
    });
    let initial = fixture.query(QuerySpec::default());
    assert_eq!(
        initial.annotation_revision,
        trivium_engine::storage::project_revision(&fixture.store.project_dir(&fixture.id)).unwrap()
    );
    let first = fixture.annotate(0, "critical", false, &[]);
    let unfiltered = fixture.query(QuerySpec::default());
    assert_eq!(unfiltered.annotation_revision, first.revision);
    assert_eq!(unfiltered.rows[0].flag, "critical");
    assert_eq!(
        (unfiltered.annotated_total, unfiltered.annotated_filtered),
        (1, 1)
    );

    reset_resolve_count();
    let check = |revision, total, flag: &str, memo: &str| {
        for _ in 0..2 {
            let response = fixture.query(spec.clone());
            assert_eq!(row_ids(&response), [0, 2, 4, 5]);
            assert_eq!(response.annotation_revision, revision);
            assert_eq!(
                (response.annotated_total, response.annotated_filtered),
                (total, 1)
            );
            let row = &response.rows[0];
            assert_eq!(row.flag, flag);
            assert_eq!(row.memo.as_deref(), Some(memo));
            if flag == "safe" {
                assert_eq!(row.tags, ["review"]);
                assert!(row.bookmarked);
            }
        }
    };
    check(first.revision, 1, "critical", "Checked row 0 as critical");
    let inside = fixture.annotate(0, "safe", true, &["review"]);
    check(inside.revision, 1, "safe", "Checked row 0 as safe");
    let outside = fixture.annotate(1, "critical", false, &[]);
    check(outside.revision, 2, "safe", "Checked row 0 as safe");
    assert_eq!(
        resolve_count(),
        1,
        "annotation recount reuses data-only membership"
    );
    let reopened = ProjectsStore::new(fixture.root.path().to_owned()).unwrap();
    let response = common::page(&reopened, fixture.id, spec, 0, 1);
    assert_eq!(response.annotation_revision, outside.revision);
    assert_eq!(
        response.rows[0].memo.as_deref(),
        Some("Checked row 0 as safe")
    );
}

#[test]
fn zero_flags_still_allow_bookmark_and_tag_filters() {
    use serde_json::json;

    let _guard = common::serial();
    let fixture = Fixture::new();
    let ids = |spec| row_ids(&fixture.query(serde_json::from_value(spec).unwrap()));
    fixture.annotate(2, "", true, &["review"]);
    assert!(ids(json!({"flagFilter": "safe"})).is_empty());
    assert_eq!(ids(json!({"flagFilter": "none"})), [0, 1, 2, 3, 4, 5]);
    assert_eq!(ids(json!({"bookmarkedOnly": true})), [2]);
    assert_eq!(ids(json!({"search": "@tag:review"})), [2]);
    fixture.annotate(2, "safe", true, &["review"]);
    assert_eq!(ids(json!({"flagFilter": "safe"})), [2]);
}

#[test]
fn annotation_dependent_membership_changes_after_each_cached_snapshot() {
    let _guard = common::serial();
    let fixture = Fixture::new();
    fixture.annotate(0, "critical", true, &["review"]);
    for (row, spec) in [
        (
            2,
            common::filtered(QueryFilters {
                flag_filter: Some("critical".into()),
                ..Default::default()
            }),
        ),
        (
            3,
            common::filtered(QueryFilters {
                bookmarked_only: Some(true),
                ..Default::default()
            }),
        ),
        (
            4,
            common::filtered(QueryFilters {
                search: Some("@tag:review".into()),
                ..Default::default()
            }),
        ),
    ] {
        let before = fixture.query(spec.clone());
        assert!(!row_ids(&before).contains(&row));
        let update = fixture.annotate(row, "critical", true, &["review"]);
        let after = fixture.query(spec.clone());
        assert_eq!(after.annotation_revision, update.revision);
        assert_eq!(after.total_filtered_rows, before.total_filtered_rows + 1);
        let ordered = row_ids(&after);
        assert!(ordered.contains(&row));
        let located = locate_project_row(
            &fixture.store,
            LocateRowPayload {
                project_id: fixture.id,
                row_index: row,
                spec,
            },
        )
        .unwrap();
        assert_eq!(located.position, ordered.iter().position(|id| *id == row));
    }
}

#[test]
fn filtered_location_matches_source_and_user_sort_orders_and_observes_cancellation() {
    let _guard = common::serial();
    let fixture = Fixture::new();
    let key = common::id(&common::column_ids(&fixture.store, fixture.id), "key");
    for (sort_key, direction, expected) in [
        (None, None, vec![0, 2, 4, 5]),
        (Some(String::new()), None, vec![0, 2, 4, 5]),
        (Some(key.clone()), Some("asc".into()), vec![2, 5, 0, 4]),
        (Some(key), Some("desc".into()), vec![4, 0, 5, 2]),
    ] {
        let spec = QuerySpec {
            filters: QueryFilters {
                search: Some("keep".into()),
                ..Default::default()
            },
            sort_key,
            sort_direction: direction,
        };
        assert_eq!(row_ids(&fixture.query(spec.clone())), expected);
        for row in [0, 1, 2, 4, 5, 6, usize::MAX] {
            let found = locate_project_row(
                &fixture.store,
                LocateRowPayload {
                    project_id: fixture.id,
                    row_index: row,
                    spec: spec.clone(),
                },
            )
            .unwrap();
            assert_eq!(found.position, expected.iter().position(|id| *id == row));
            assert_eq!((found.total_rows, found.total_filtered_rows), (6, 4));
        }
        let guard = queue_job(JobKind::Query, Some(fixture.id)).unwrap();
        let callback: ProgressFn = Arc::new(|progress| {
            request_cancel(progress.id);
        });
        let job = JobContext::with_job(guard, Some(callback));
        let error = locate_project_row_with_job(
            &fixture.store,
            LocateRowPayload {
                project_id: fixture.id,
                row_index: 4,
                spec,
            },
            &job,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Cancelled.");
    }
}

#[test]
fn ascending_sparse_pages_and_arbitrary_duplicate_pages_keep_exact_values() {
    let _guard = common::serial();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("data.parquet");
    let values = [
        Some("0007"),
        None,
        Some(""),
        Some("ΟΣ"),
        Some("18446744073709551615"),
        Some("<alice@example.org>"),
        Some("last"),
    ];
    let frame = DataFrame::new_infer_height(vec![
        Series::new("value".into(), values).into(),
        Series::new("seq".into(), (0..values.len() as u64).collect::<Vec<_>>()).into(),
    ])
    .unwrap();
    let mut writer = ParquetWriter::new(File::create(&path).unwrap())
        .batched(frame.schema())
        .unwrap();
    for offset in (0..frame.height()).step_by(2) {
        writer
            .write_batch(&frame.slice(offset as i64, 2.min(frame.height() - offset)))
            .unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    let columns = vec!["value".into(), "seq".into()];
    for rows in [vec![0, 1, 2, 4, 6], vec![6, 0, 6, 3, 1], vec![2], vec![]] {
        let page = read_page_rows_dataframe(&path, &columns, &rows).unwrap();
        assert_eq!(page.height(), rows.len());
        if !rows.is_empty() {
            assert_eq!(page.get_column_names(), ["value", "seq"]);
            for (index, row) in rows.into_iter().enumerate() {
                assert_eq!(
                    page.column("value").unwrap().str().unwrap().get(index),
                    values[row]
                );
                assert_eq!(
                    page.column("seq").unwrap().u64().unwrap().get(index),
                    Some(row as u64)
                );
            }
        }
    }
    assert!(read_page_rows_dataframe(&path, &columns, &[0, values.len()]).is_err());
    let guard = queue_job(JobKind::Query, None).unwrap();
    request_cancel(guard.id());
    let job = JobContext::with_job(guard, None);
    assert!(read_page_rows_dataframe_with_job(&path, &columns, &[0, 2, 4], &job).is_err());
}
