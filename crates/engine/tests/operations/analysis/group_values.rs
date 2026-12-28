//! Exact grouping identities, drill-down and bounded result construction.
use std::fs;
use trivium_engine::ops::rows::QuerySpec;

use serde_json::json;
use trivium_engine::{
    condition::{Condition, Group, GroupKind, Node, Op},
    models::CellKind,
    ops::{
        self,
        group::{GroupTreePayload, GroupTreeResponse},
    },
    store::ProjectsStore,
};
use uuid::Uuid;

use crate::common;

fn setup(body: &str, extension: &str) -> (tempfile::TempDir, ProjectsStore, Uuid, Vec<String>) {
    let (root, store) = common::workspace();
    let path = root.path().join(format!("groups.{extension}"));
    fs::write(&path, body).unwrap();
    let id = common::import(&store, &path);
    let ids = common::column_ids(&store, id);
    let columns = ["parent", "value"]
        .iter()
        .filter_map(|name| {
            ids.get(*name)
                .or_else(|| ids.get(&format!("/{name}")))
                .cloned()
        })
        .collect();
    (root, store, id, columns)
}

fn payload(id: Uuid, columns: &[String]) -> GroupTreePayload {
    GroupTreePayload {
        project_id: id,
        spec: QuerySpec::default(),
        group_columns: columns.to_vec(),
        group_granularities: Vec::new(),
        time_column: None,
    }
}

fn grouped(store: &ProjectsStore, payload: GroupTreePayload) -> GroupTreeResponse {
    ops::group::group_tree(store, payload).unwrap()
}

fn condition(column: &str, op: Op, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.into(),
        op,
        values: vec![value.into()],
        negated: false,
    })
}

#[test]
fn nested_null_empty_whitespace_and_large_integer_text_drill_down_exactly() {
    let body = [
        json!({"parent":"p", "value":null}),
        json!({"parent":"p"}),
        json!({"parent":"p", "value":""}),
        json!({"parent":"p", "value":" "}),
        json!({"parent":"p", "value":"a"}),
        json!({"parent":"p", "value":" a "}),
        json!({"parent":"p", "value":"9007199254740993"}),
    ]
    .map(|row| row.to_string())
    .join("\n");
    let (root, store, id, columns) = setup(&body, "jsonl");
    assert_eq!(columns.len(), 2);
    let response = grouped(&store, payload(id, &columns));
    assert_eq!(response.total, 7);
    assert_eq!(response.nodes.len(), 1);
    let parent = &response.nodes[0];
    assert_eq!(parent.label, "p");
    assert_eq!(parent.count, 7);
    assert_eq!(parent.children.len(), 6);
    let stats = ops::stats::column_stats(
        &store,
        serde_json::from_value(json!({"projectId":id,"column":columns[1]})).unwrap(),
    )
    .unwrap();
    assert_eq!((stats.unique, stats.missing), (5, 2));
    assert_eq!(stats.top, stats.rare);
    assert_eq!(
        parent
            .children
            .iter()
            .map(|child| child.count)
            .sum::<usize>(),
        parent.count
    );
    for child in &parent.children {
        let wire = serde_json::to_value(child).unwrap();
        assert!(wire.get("value").is_none());
        let mut predicates = vec![condition(&columns[0], Op::Eq, "p")];
        if child.value_kind == Some(CellKind::Null) {
            assert!(child.label.is_empty());
            assert_eq!(child.count, 2, "missing and explicit null share a group");
            predicates.push(Node::Condition(Condition {
                column: columns[1].clone(),
                op: Op::Kind,
                values: vec!["missing".into(), "null".into()],
                negated: false,
            }));
        } else {
            assert_eq!(child.value_kind, Some(CellKind::String));
            assert!(stats.top.iter().any(|item| item.value == child.label
                && item.value_kind == child.value_kind
                && item.count == child.count as u64));
            predicates.push(condition(&columns[1], Op::Eq, &child.label));
        }
        let mut query = payload(id, &columns);
        query.spec.filters.condition = Some(Node::Group(Group {
            kind: GroupKind::And,
            children: predicates,
        }));
        let narrowed = grouped(&store, query);
        assert_eq!(narrowed.total, child.count, "exact path {:?}", child.label);
        assert_eq!(narrowed.nodes[0].children.len(), 1);
    }

    let empty_text = condition(&columns[1], Op::Regex, "\\A\\z");
    let nonempty_or_missing = condition(&columns[1], Op::Ne, "");
    let mut query = payload(id, &columns);
    query.spec.filters.condition = Some(empty_text.clone());
    assert_eq!(
        grouped(&store, query).total,
        1,
        "plain regex matches empty text"
    );

    // Adding a sibling comparison cannot turn the empty match into a missing
    // match, either in the same group or through an associative nested AND.
    let other = condition(&columns[0], Op::Eq, "p");
    let mut query = payload(id, &columns);
    query.spec.filters.condition = Some(Node::Group(Group {
        kind: GroupKind::And,
        children: vec![
            empty_text.clone(),
            other.clone(),
            nonempty_or_missing.clone(),
        ],
    }));
    assert_eq!(grouped(&store, query).total, 0);

    let mut query = payload(id, &columns);
    query.spec.filters.condition = Some(Node::Group(Group {
        kind: GroupKind::And,
        children: vec![
            empty_text.clone(),
            Node::Group(Group {
                kind: GroupKind::And,
                children: vec![other, nonempty_or_missing.clone()],
            }),
        ],
    }));
    assert_eq!(grouped(&store, query).total, 0);

    let mut query = payload(id, &columns);
    query.spec.filters.condition = Some(Node::Group(Group {
        kind: GroupKind::Or,
        children: vec![empty_text.clone(), nonempty_or_missing],
    }));
    assert_eq!(
        grouped(&store, query).total,
        7,
        "OR retains each leaf's semantics"
    );

    let mut query = payload(id, &columns);
    query.spec.filters.condition = Some(Node::Group(Group {
        kind: GroupKind::And,
        children: vec![empty_text, condition(&columns[0], Op::Ne, "")],
    }));
    assert_eq!(
        grouped(&store, query).total,
        1,
        "guards belong to their column"
    );
    root.close().unwrap();
}

#[test]
fn accepts_many_values_but_rejects_excessive_depth_and_duplicate_grouping_columns() {
    let mut body = String::from("value\n");
    for row in 0..10_001 {
        body.push_str(&format!("item-{row}\n"));
    }
    let (root, store, id, columns) = setup(&body, "csv");
    assert_eq!(columns.len(), 1);
    let tree = ops::group::group_tree(&store, payload(id, &columns)).unwrap();
    assert_eq!(tree.nodes.len(), 10_001);
    let repeated = vec![columns[0].clone(); 2];
    let error = ops::group::group_tree(&store, payload(id, &repeated))
        .unwrap_err()
        .to_string();
    assert!(error.contains("only once"), "{error}");
    let repeated = vec![columns[0].clone(); 9];
    let error = ops::group::group_tree(&store, payload(id, &repeated))
        .unwrap_err()
        .to_string();
    assert!(error.contains("at most 8"), "{error}");
    root.close().unwrap();
}
