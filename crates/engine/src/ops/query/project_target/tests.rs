use std::fs;

use super::super::{locate_project_row, query_project_rows, LocateRowPayload, QueryRowsPayload};
use super::*;
use crate::{
    condition::{Condition, Group, GroupKind, Node, Op},
    ops::projects::{
        create_project,
        datetime_format::{save_datetime_format, DateTimeFormatRequest},
        CreateProjectPayload,
    },
};

fn condition(column: &str, op: Op, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.into(),
        op,
        values: vec![value.into()],
        negated: false,
    })
}

#[test]
fn input_format_changes_sort_locate_and_filter_without_reusing_old_membership() {
    use crate::ops::bulk::{bulk_preview, bulk_update, BulkAnnotatePayload};

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("events.csv");
    fs::write(
        &source,
        format!(
            "date,type\n01/02/2024,keep alpha\n02/01/2024,keep beta\n03/01/2024,drop\n2024-02-15,keep\n\"{}02/02/2024\",keep\n",
            " ".repeat(160)
        ),
    )
    .unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let meta = create_project(
        &store,
        CreateProjectPayload {
            path: source.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            restore_annotations: None,
            import_options: None,
            preview_token: None,
        },
    )
    .unwrap()
    .meta;
    let date = &meta.columns[0].id;
    let save = |expected, pattern: &str| {
        save_datetime_format(
            &store,
            DateTimeFormatRequest {
                project_id: meta.id,
                column_id: date.clone(),
                pattern: Some(pattern.into()),
            },
            expected,
        )
        .unwrap();
    };
    let query = |spec: &QuerySpec| {
        query_project_rows(
            &store,
            QueryRowsPayload {
                project_id: meta.id,
                spec: spec.clone(),
                offset: None,
                limit: None,
            },
        )
        .unwrap()
        .rows
        .into_iter()
        .map(|row| row.row_index)
        .collect::<Vec<_>>()
    };
    let sorted = QuerySpec {
        sort_key: Some(date.clone()),
        ..Default::default()
    };
    let bound = condition(&date.to_ascii_uppercase(), Op::Ge, "2024-02-01");
    let mut filtered = sorted.clone();
    filtered.filters.condition = Some(bound.clone());

    save(None, "dd/MM/yyyy");
    assert_eq!(query(&sorted), [1, 2, 0, 4, 3]);
    assert_eq!(query(&filtered), [0]);

    let edit = BulkAnnotatePayload {
        project_id: meta.id,
        target: "filteredExcept".into(),
        row_indices: Some(vec![3]),
        spec: sorted.clone(),
        patch: crate::annotation::AnnotationPatch {
            flag: Some("safe".into()),
            ..Default::default()
        },
    };
    let preview = bulk_preview(&store, edit.clone()).unwrap();
    assert_eq!(preview.count, 4);
    save(Some("dd/MM/yyyy"), "MM/dd/yyyy");
    assert!(matches!(
        bulk_update(&store, edit.with_preview(preview.preview_token)),
        Err(AppError::StalePreview(_))
    ));
    let mut refined = sorted.clone();
    refined.filters.condition = Some(Node::Group(Group {
        kind: GroupKind::And,
        children: vec![bound, condition(&meta.columns[1].id, Op::Contains, "keep")],
    }));
    assert_eq!(query(&refined), [1]);
    assert_eq!(query(&filtered), [1, 2]);
    assert_eq!(
        locate_project_row(
            &store,
            LocateRowPayload {
                project_id: meta.id,
                spec: sorted.clone(),
                row_index: 1,
            },
        )
        .unwrap()
        .position,
        Some(1)
    );
    assert_eq!(query(&sorted), [0, 1, 2, 4, 3]);

    let mut exact = sorted;
    exact.filters.condition = Some(condition(date, Op::Eq, "01/02/2024"));
    assert_eq!(query(&exact), [0]);
}

#[test]
fn changed_evidence_cannot_publish_a_page_or_reuse_its_token() {
    use crate::{
        jobs::{queue_job, JobKind},
        ops::rows::query_project_rows_with_job,
    };
    let root = tempfile::tempdir().unwrap();
    let csv = root.path().join("events.csv");
    fs::write(&csv, "result\nfailed\npassed\n").unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let payload = serde_json::from_value(serde_json::json!({"path": csv})).unwrap();
    let project_id = create_project(&store, payload).unwrap().meta.id;
    let query = || QueryRowsPayload {
        project_id,
        spec: QuerySpec {
            sort_key: Some("c000001".into()),
            ..Default::default()
        },
        offset: None,
        limit: None,
    };
    let token = || {
        query_project_rows(&store, query())
            .unwrap()
            .result_token
            .unwrap()
    };
    let before = token();
    let data = store.project_dir(&project_id).join("data.parquet");
    let replacement = root.path().join("copy.parquet");
    fs::copy(&data, &replacement).unwrap();
    let job = JobContext::with_job(
        queue_job(JobKind::Query, Some(project_id)).unwrap(),
        Some(std::sync::Arc::new(move |progress| {
            if progress.message.as_deref() == Some("Rows ready") {
                fs::rename(&replacement, &data).unwrap();
            }
        })),
    );
    let result = query_project_rows_with_job(&store, query(), &job);
    assert!(matches!(result, Err(AppError::Conflict(_))), "{result:?}");
    assert_ne!(token(), before);
}
