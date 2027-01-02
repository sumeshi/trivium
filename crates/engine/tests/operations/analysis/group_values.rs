//! Exact grouping identities, drill-down and bounded result construction.
use super::{group_payload, predicate};
use std::fs;

use serde_json::json;
use trivium_engine::{
    condition::{Condition, Group, GroupKind, Node, Op},
    models::CellKind,
    ops::{self, group::group_tree},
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
    let grouped = |condition| {
        let mut request = group_payload(id, columns.clone(), vec![]);
        request.spec.filters.condition = condition;
        group_tree(&store, request).unwrap()
    };
    let response = grouped(None);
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
        let mut predicates = vec![predicate(&columns[0], Op::Eq, "p")];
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
            predicates.push(predicate(&columns[1], Op::Eq, &child.label));
        }
        let narrowed = grouped(Some(Node::Group(Group {
            kind: GroupKind::And,
            children: predicates,
        })));
        assert_eq!(narrowed.total, child.count, "exact path {:?}", child.label);
        assert_eq!(narrowed.nodes[0].children.len(), 1);
    }

    let empty_text = predicate(&columns[1], Op::Regex, "\\A\\z");
    let nonempty_or_missing = predicate(&columns[1], Op::Ne, "");
    let count = |condition| grouped(Some(condition)).total;
    assert_eq!(
        count(empty_text.clone()),
        1,
        "plain regex matches empty text"
    );

    let and = |children| {
        Node::Group(Group {
            kind: GroupKind::And,
            children,
        })
    };
    let other = predicate(&columns[0], Op::Eq, "p");
    for condition in [
        and(vec![
            empty_text.clone(),
            other.clone(),
            nonempty_or_missing.clone(),
        ]),
        and(vec![
            empty_text.clone(),
            and(vec![other, nonempty_or_missing.clone()]),
        ]),
    ] {
        assert_eq!(count(condition), 0);
    }
    let either = Node::Group(Group {
        kind: GroupKind::Or,
        children: vec![empty_text.clone(), nonempty_or_missing],
    });
    assert_eq!(count(either), 7, "OR retains each leaf's semantics");
    assert_eq!(
        count(and(vec![empty_text, predicate(&columns[0], Op::Ne, "")])),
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
    let tree = group_tree(&store, group_payload(id, columns.clone(), vec![])).unwrap();
    assert_eq!(tree.nodes.len(), 10_001);
    for (depth, reason) in [(2, "only once"), (9, "at most 8")] {
        let repeated = vec![columns[0].clone(); depth];
        let error = group_tree(&store, group_payload(id, repeated, vec![])).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
    }
    root.close().unwrap();
}
