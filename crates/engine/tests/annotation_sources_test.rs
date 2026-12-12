use std::{fs, path::Path};

use serde_json::json;
use trivium_engine::{
    jobs::JobContext,
    models::LoadProjectResponse,
    ops::{
        export::{export_project, ExportProjectPayload},
        group::open_group_csv,
        nearby::{open_nearby_csv, OpenNearbyCsvPayload},
        projects::{create_project, load_project, CreateProjectPayload, ProjectRequest},
    },
    store::ProjectsStore,
};
use uuid::Uuid;

fn import(store: &ProjectsStore, path: &Path, restore: bool) -> Uuid {
    create_project(
        store,
        CreateProjectPayload {
            path: path.to_string_lossy().into_owned(),
            description: None,
            delimiter: None,
            import_options: None,
            restore_annotations: Some(restore),
        },
    )
    .unwrap()
    .meta
    .id
}

fn load(store: &ProjectsStore, project_id: Uuid) -> LoadProjectResponse {
    load_project(store, ProjectRequest { project_id }).unwrap()
}

fn export_without_history(
    store: &ProjectsStore,
    detail: &LoadProjectResponse,
    path: &Path,
) -> String {
    let columns = detail
        .columns
        .iter()
        .filter(|id| !detail.annotation_source_columns.contains(id))
        .cloned()
        .collect();
    let result = export_project(
        store,
        ExportProjectPayload {
            project_id: detail.project.meta.id,
            destination: path.to_string_lossy().into_owned(),
            allow_overwrite: false,
            scope: None,
            spec: Default::default(),
            columns: Some(columns),
            row_indices: None,
            include_annotations: Some(false),
        },
    )
    .unwrap();
    assert!(result.warnings.is_empty());
    fs::read_to_string(path).unwrap()
}

#[test]
fn complete_blocks_after_a_data_column_and_beyond_the_width_allowance_are_excludable() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("roundtrip.csv");
    let mut headers = Vec::new();
    let mut values = Vec::new();
    for round in (1..=18).rev() {
        let suffix = if round == 1 {
            String::new()
        } else {
            format!("_{round}")
        };
        for name in [
            "safe",
            "suspicious",
            "critical",
            "memo",
            "tags-json",
            "bookmarked",
        ] {
            headers.push(format!("trivium-{name}{suffix}"));
        }
        values.extend(["0", "0", "0", "private", "[]", "0"]);
        if round == 18 {
            headers.push("name".into());
            values.push("Alice");
        }
    }
    fs::write(
        &source,
        format!("{}\n{}\n", headers.join(","), values.join(",")),
    )
    .unwrap();
    for restore in [true, false] {
        let detail = load(&store, import(&store, &source, restore));
        assert_eq!(detail.annotation_source_columns.len(), 18 * 6);
        assert!(detail.possible_annotation_columns.is_empty());
        let output = root.path().join(format!("clean-{restore}.csv"));
        assert_eq!(
            export_without_history(&store, &detail, &output)
                .lines()
                .collect::<Vec<_>>(),
            ["name", "Alice"]
        );
    }
}

#[test]
fn restored_partial_columns_follow_source_ids_into_nearby_and_group_results() {
    let root = tempfile::tempdir().unwrap();
    let store = ProjectsStore::new(root.path().join("cases")).unwrap();
    let source = root.path().join("restored.csv");
    fs::write(
        &source,
        "date,trivium-memo,name\n2026-01-01T00:00:00Z,private,Alice\n",
    )
    .unwrap();
    let ordinary = load(&store, import(&store, &source, false));
    assert!(ordinary.annotation_source_columns.is_empty());
    assert_eq!(ordinary.possible_annotation_columns, ordinary.columns[1..2]);
    let restored = load(&store, import(&store, &source, true));
    let nearby = open_nearby_csv(
        &store,
        OpenNearbyCsvPayload {
            project_id: restored.project.meta.id,
            column_id: restored.columns[0].clone(),
            row_index: 0,
            minutes: 5,
        },
        &JobContext::none(),
    )
    .unwrap();
    let detail = load(&store, nearby.meta.id);
    assert_eq!(detail.annotation_source_columns, detail.columns[2..3]);
    let text = export_without_history(&store, &detail, &root.path().join("nearby.csv"));
    assert!(!text.contains("private"));
    assert!(text.contains("Alice"));
    let group = open_group_csv(
        &store,
        serde_json::from_value(json!({
            "projectId": nearby.meta.id,
            "groupColumns": [detail.columns[2], detail.columns[3]]
        }))
        .unwrap(),
        &JobContext::none(),
    )
    .unwrap();
    let detail = load(&store, group.meta.id);
    assert_eq!(detail.annotation_source_columns, detail.columns[..1]);
    let text = export_without_history(&store, &detail, &root.path().join("group.csv"));
    assert!(!text.contains("private"));
    assert!(text.contains("Alice"));
}
