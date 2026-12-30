//! Requested display cells do not change filtering or persist view preferences.
use serde_json::json;
use trivium_engine::{jobs::JobContext, ops, store::ProjectsStore};

#[test]
fn query_projection_is_independent_of_saved_column_visibility() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.csv");
    let bytes = b"Event,Status\nfirst,keep\nsecond,skip\nthird,keep\n";
    std::fs::write(&source, bytes).unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let meta = ops::projects::create_project(
        &store,
        serde_json::from_value(json!({"path":source})).unwrap(),
    )
    .unwrap()
    .meta;
    let event = meta.columns[0].id.clone();
    let status = meta.columns[1].id.clone();
    ops::view::save_view_state(
        &store,
        serde_json::from_value(json!({
            "projectId": meta.id, "state": {"hiddenColumns": [status]},
        }))
        .unwrap(),
    )
    .unwrap();
    let payload =
        || serde_json::from_value(json!({"projectId":meta.id,"search":"Status:keep"})).unwrap();
    let default_page = ops::rows::query_project_rows(&store, payload()).unwrap();
    assert_eq!(default_page.total_filtered_rows, 2);
    assert!(default_page
        .rows
        .iter()
        .all(|row| row.cells.len() == 2 && row.cells.contains_key(&status)));
    for projection in [
        vec![event.clone(), status.clone()],
        vec![event.clone()],
        vec![status.clone()],
        vec![],
    ] {
        let page = ops::rows::query_project_rows_with_projection(
            &store,
            payload(),
            Some(&projection),
            &JobContext::none(),
        )
        .unwrap();
        assert_eq!((page.total_rows, page.total_filtered_rows), (3, 2));
        assert_eq!(
            page.rows
                .iter()
                .map(|row| row.row_index)
                .collect::<Vec<_>>(),
            [0, 2]
        );
        for row in &page.rows {
            assert_eq!(row.cells.len(), projection.len());
            for column in &projection {
                assert!(row.cells.contains_key(column));
            }
            if projection.contains(&status) {
                assert_eq!(row.cells[&status].text.as_deref(), Some("keep"));
            }
        }
    }
    let saved = ops::view::load_view_state(
        &store,
        ops::view::ViewStateRequest {
            project_id: meta.id,
        },
    )
    .unwrap()
    .state
    .unwrap();
    assert_eq!(saved.hidden_columns, std::slice::from_ref(&status));
    // Output selection also remains independent of the display projection.
    let destination = root.path().join("filtered.csv");
    ops::export::export_project(&store, serde_json::from_value(json!({"projectId":meta.id,"search":"Status:keep","destination":destination,"columns":[status],"includeAnnotations":false})).unwrap()).unwrap();
    let output = csv::Reader::from_path(destination)
        .unwrap()
        .records()
        .map(|row| row.unwrap()[0].to_owned())
        .collect::<Vec<_>>();
    assert_eq!(output, ["keep", "keep"]);
    for projection in [
        vec!["unknown".to_string()],
        vec![event.clone(), event],
        vec!["__original".to_string()],
    ] {
        assert!(ops::rows::query_project_rows_with_projection(
            &store,
            payload(),
            Some(&projection),
            &JobContext::none()
        )
        .is_err());
    }
    assert_eq!(std::fs::read(source).unwrap(), bytes);
}

#[test]
fn selection_membership_uses_the_full_current_annotation_snapshot() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source.csv");
    std::fs::write(&source, b"host\nalpha\nbeta\ngamma\n").unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let meta = ops::projects::create_project(
        &store,
        serde_json::from_value(json!({"path": source})).unwrap(),
    )
    .unwrap()
    .meta;
    let set_flag = |row, flag: &str| {
        ops::flags::update_annotation(
            &store,
            serde_json::from_value(json!({"projectId": meta.id,"row_index": row,"flag": flag}))
                .unwrap(),
        )
        .unwrap();
    };
    set_flag(0, "critical");
    set_flag(2, "critical");

    let payload = || -> ops::rows::QueryRowsPayload {
        serde_json::from_value(json!({
            "projectId": meta.id, "flagFilter": "critical",
            "offset": 1, "limit": 1, "sortKey": meta.columns[0].id, "sortDirection": "desc"
        }))
        .unwrap()
    };
    let query = || {
        ops::rows::query_project_rows_with_selection(
            &store,
            payload().into(),
            Some(&[]),
            Some(&[0, 1, 2]),
            &JobContext::none(),
        )
        .unwrap()
    };
    // Repeat against the result cache. Row 2 matches even though only row 0 is on the page.
    for _ in 0..2 {
        let page = query();
        assert_eq!(page.rows[0].row_index, 0);
        assert_eq!(page.matching_selected_row_ids.as_deref(), Some(&[2, 0][..]));
    }
    set_flag(0, "");
    let page = query();
    assert!(page.rows.is_empty());
    assert_eq!(page.matching_selected_row_ids.as_deref(), Some(&[2][..]));
    let cli = ops::rows::query_project_rows(&store, payload()).unwrap();
    assert!(!serde_json::to_value(cli)
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key("matching_selected_row_ids"));
}
