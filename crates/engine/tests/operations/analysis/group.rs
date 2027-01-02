use super::{group_payload, predicate};
use crate::common;
use trivium_engine::{
    condition::Op,
    jobs::JobContext,
    ops::group::{group_tree, group_tree_with_job, GroupTreeNode, GroupTreeRequest},
};

fn counts(nodes: &[GroupTreeNode]) -> Vec<(&str, usize)> {
    nodes
        .iter()
        .map(|node| (node.label.as_str(), node.count))
        .collect()
}

#[test]
fn grouping_matches_table_filters_and_orders_counts_by_label() {
    let (_root, store, id, ids) = common::event_project("group.csv");
    let event = common::id(&ids, "EventID");
    let all = [("4624", 4), ("4625", 4), ("4688", 4)];
    for (search, expected) in [
        (None, all.as_slice()),
        (Some(common::search(&ids, "user", "alice|bob")), &all),
        (Some("4625".into()), &[("4625", 4)]),
    ] {
        let mut request = group_payload(id, vec![event.clone()], vec![]);
        request.spec.filters.search = search;
        let page = common::query(&store, id, request.spec.clone());
        let result = group_tree(&store, request).unwrap();
        assert_eq!(result.columns, [event.as_str()]);
        assert_eq!(counts(&result.nodes), expected);
        assert_eq!(
            result.total,
            expected.iter().map(|(_, count)| count).sum::<usize>()
        );
        assert_eq!(result.total, page.total_filtered_rows);
    }
}

#[test]
fn grouping_stacks_ordered_counts_at_each_level() {
    let (_root, store, id, ids) = common::event_project("group.csv");
    let columns = vec![common::id(&ids, "user"), common::id(&ids, "proc")];
    let result = group_tree(&store, group_payload(id, columns.clone(), vec![])).unwrap();
    assert_eq!(result.columns, columns);
    assert_eq!(counts(&result.nodes), [("alice", 6), ("bob", 6)]);
    for user in result.nodes {
        assert_eq!(
            counts(&user.children),
            [("cmd", 2), ("explorer", 2), ("powershell", 2)],
            "{}",
            user.label
        );
        assert_eq!(
            user.children.iter().map(|node| node.count).sum::<usize>(),
            user.count
        );
    }
}

#[test]
fn grouping_exact_match_tokens_replay_against_the_base_result() {
    let (_root, store, id, ids) = common::event_project("group.csv");
    let host = common::id(&ids, "host");
    let run = |token| {
        let mut action = group_payload(id, vec![host.clone()], vec![]);
        action.spec.filters.condition = Some(predicate(&ids["user"], Op::Eq, "alice"));
        group_tree_with_job(
            &store,
            GroupTreeRequest {
                action,
                expected_result_token: token,
                table_formats: None,
            },
            Some(predicate(&host, Op::Eq, "WS01")),
            &JobContext::none(),
        )
        .unwrap()
    };
    let first = run(None);
    assert_eq!(first.total, 1);
    let token = first.result_token.expect("filtered base result token");
    let replayed = run(Some(token.clone()));
    assert_eq!(replayed.total, 1);
    assert_eq!(replayed.result_token, Some(token));
}

#[test]
fn grouping_rejects_empty_and_missing_columns() {
    let (_root, store, id, _) = common::event_project("group.csv");
    for (columns, reason) in [
        (vec!["  ".into(), "".into()], "must not be empty"),
        (vec!["not_exists".into()], "not_exists"),
    ] {
        let error = group_tree(&store, group_payload(id, columns, vec![])).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
    }
}
