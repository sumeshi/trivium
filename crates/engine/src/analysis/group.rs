use std::collections::{hash_map::Entry, HashMap};

use crate::{models::CellKind, value_utils::json_kind};

use super::group_time::{GroupBucket, GroupTimeRange, UtcBucket};

#[derive(Debug)]
pub(crate) enum GroupValue {
    Exact {
        label: String,
        kind: CellKind,
        tag: u8,
    },
    Time(UtcBucket),
}

#[derive(Debug, PartialEq, Eq, Hash)]
enum GroupKey {
    Exact(String, CellKind),
    Time(UtcBucket),
}

// Move only keys and pointers when the map grows or siblings are sorted.
type Children = HashMap<GroupKey, Box<PartialNode>>;

pub const MAX_GROUP_LEVELS: usize = 8;
pub const MAX_GROUP_NODES: usize = super::MAX_PANEL_ITEMS;
pub(crate) const MAX_LABEL_BYTES: usize = super::MAX_PANEL_LABEL_BYTES;

#[derive(Debug, Default)]
struct PartialNode {
    count: usize,
    tag: u8,
    bucket: Option<Box<GroupBucket>>,
    observed: Option<ObservedBounds>,
    children: Children,
}

/// A timestamp and the zero-based identity of the original event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Observation {
    pub nanos: i64,
    pub row_index: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObservedBounds {
    pub first: Observation,
    pub last: Observation,
}

impl ObservedBounds {
    fn include(&mut self, event: Observation) {
        // Equal instants are ordered by their original source row.
        let key = (event.nanos, event.row_index);
        if key < (self.first.nanos, self.first.row_index) {
            self.first = event;
        }
        if key > (self.last.nanos, self.last.row_index) {
            self.last = event;
        }
    }
}

/// A normalized node. Text is exact, including whitespace; null is not empty.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupNode {
    pub label: String,
    pub count: usize,
    pub children: Vec<GroupNode>,
    pub range: Option<GroupTimeRange>,
    pub observed: Option<ObservedBounds>,
    pub(crate) tag: u8,
    pub(crate) kind: CellKind,
}

/// Bounded aggregation. Exceeding a limit rejects the entire result rather
/// than returning plausible-looking incomplete counts.
#[derive(Debug, Default)]
pub struct GroupTreeBuilder {
    root: PartialNode,
    nodes: usize,
    label_bytes: usize,
}

impl GroupTreeBuilder {
    pub(crate) fn add_levels(
        &mut self,
        levels: &mut Vec<GroupValue>,
        observation: Option<Observation>,
    ) -> Result<(), String> {
        self.insert(levels, observation, MAX_GROUP_NODES, MAX_LABEL_BYTES)
    }

    fn insert(
        &mut self,
        levels: &mut Vec<GroupValue>,
        observation: Option<Observation>,
        max_nodes: usize,
        max_bytes: usize,
    ) -> Result<(), String> {
        if levels.len() > MAX_GROUP_LEVELS {
            return Err(format!(
                "Grouping supports at most {MAX_GROUP_LEVELS} matching column levels."
            ));
        }
        let mut node = &mut self.root;
        for level in levels.drain(..) {
            let (key, tag) = match level {
                GroupValue::Exact { label, kind, tag } => (GroupKey::Exact(label, kind), tag),
                GroupValue::Time(time) => (GroupKey::Time(time), json_kind::CSV),
            };
            let child = match node.children.entry(key) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let (bytes, bucket) = match entry.key() {
                        GroupKey::Exact(label, _) => (label.len(), None),
                        GroupKey::Time(time) => {
                            let bucket = time.render();
                            (bucket.label.len(), Some(Box::new(bucket)))
                        }
                    };
                    if self.nodes >= max_nodes || bytes > max_bytes.saturating_sub(self.label_bytes)
                    {
                        return Err(format!("Too many group values (limit of {max_nodes} groups and {} MiB of labels). Add a filter or remove a grouping level.", max_bytes >> 20));
                    }
                    self.nodes += 1;
                    self.label_bytes += bytes;
                    entry.insert(Box::new(PartialNode {
                        bucket,
                        tag,
                        ..PartialNode::default()
                    }))
                }
            };
            child.count += 1;
            if let Some(event) = observation {
                child
                    .observed
                    .get_or_insert(ObservedBounds {
                        first: event,
                        last: event,
                    })
                    .include(event);
            }
            node = child;
        }
        Ok(())
    }

    pub fn finish(self) -> Vec<GroupNode> {
        finalize(self.root.children)
    }
}

fn finalize(children: Children) -> Vec<GroupNode> {
    let mut nodes: Vec<_> = children
        .into_iter()
        .map(|(key, mut child)| {
            let (label, kind) = match key {
                GroupKey::Exact(label, kind) => (label, kind),
                GroupKey::Time(_) => {
                    let bucket = child.bucket.as_mut().expect("calendar bucket");
                    (std::mem::take(&mut bucket.label), CellKind::String)
                }
            };
            ((label, kind), child)
        })
        .collect();
    nodes.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    nodes
        .into_iter()
        .map(|((label, kind), child)| GroupNode {
            label,
            count: child.count,
            children: finalize(child.children),
            range: child.bucket.map(|bucket| bucket.range),
            observed: child.observed,
            tag: child.tag,
            kind,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::analysis::group_time::{bucket_with, GroupGranularity};

    impl GroupTreeBuilder {
        fn add_with_limits(
            &mut self,
            values: &[Option<&str>],
            max_nodes: usize,
            max_bytes: usize,
        ) -> Result<(), String> {
            let mut levels = values
                .iter()
                .map(|value| GroupValue::Exact {
                    label: value.unwrap_or_default().to_owned(),
                    kind: if value.is_none() {
                        CellKind::Null
                    } else {
                        CellKind::String
                    },
                    tag: json_kind::CSV,
                })
                .collect();
            self.insert(&mut levels, None, max_nodes, max_bytes)
        }
    }

    #[test]
    fn exact_group_identity_and_nested_values_survive() {
        let mut tree = GroupTreeBuilder::default();
        for value in [None, Some(""), Some(" "), Some("a"), Some(" a ")] {
            tree.add_with_limits(&[Some("parent"), value], MAX_GROUP_NODES, MAX_LABEL_BYTES)
                .unwrap();
        }
        let nodes = tree.finish();
        assert_eq!(nodes.len(), 1);
        assert_eq!(nodes[0].count, 5);
        let children = &nodes[0].children;
        assert_eq!(children.len(), 5);
        assert_eq!(children.iter().map(|child| child.count).sum::<usize>(), 5);
        assert!(children
            .iter()
            .any(|child| child.kind == CellKind::Null && child.label.is_empty()));
        for value in ["", " ", "a", " a "] {
            assert!(children
                .iter()
                .any(|child| child.kind == CellKind::String && child.label == value));
        }
    }

    #[test]
    fn repeated_groups_fit_but_new_nodes_and_large_labels_are_rejected() {
        let mut tree = GroupTreeBuilder::default();
        for _ in 0..3 {
            tree.add_with_limits(&[Some("a")], 1, 1).unwrap();
        }
        assert_eq!((tree.nodes, tree.label_bytes), (1, 1));
        assert_eq!(tree.finish()[0].count, 3);
        let mut tree = GroupTreeBuilder::default();
        tree.add_with_limits(&[Some("a")], 1, 100).unwrap();
        assert!(tree.add_with_limits(&[Some("b")], 1, 100).is_err());
        assert!(GroupTreeBuilder::default()
            .add_with_limits(&[Some("long")], 10, 3)
            .is_err());
        assert!(GroupTreeBuilder::default()
            .add_with_limits(&[Some("a"); 9], MAX_GROUP_NODES, MAX_LABEL_BYTES)
            .is_err());
    }

    #[test]
    fn calendar_groups_charge_each_rendered_label_once() {
        let mut tree = GroupTreeBuilder::default();
        let day = |nanos| {
            GroupValue::Time(
                bucket_with(GroupGranularity::Day, || Some(nanos))
                    .unwrap()
                    .unwrap(),
            )
        };
        for instant in [0, 86_400_000_000_000, 1] {
            tree.insert(&mut vec![day(instant)], None, 3, 20).unwrap();
        }
        assert!(tree.insert(&mut vec![day(-1)], None, 3, 20).is_err());
        assert_eq!((tree.nodes, tree.label_bytes), (2, 20));
        let nodes = tree.finish();
        assert_eq!(nodes[0].count, 2);
        assert_eq!(nodes[0].label, "1970-01-01");
        assert_eq!(nodes[0].range.as_ref().unwrap().end, "1970-01-02T00:00:00Z");
        assert_eq!(nodes[1].label, "1970-01-02");
    }

    #[test]
    fn null_and_empty_nodes_remain_distinct_when_zero_label_bytes_are_available() {
        let mut tree = GroupTreeBuilder::default();
        for _ in 0..2 {
            for value in [None, Some("")] {
                tree.add_with_limits(&[value], 2, 0).unwrap();
            }
        }
        assert_eq!((tree.nodes, tree.label_bytes), (2, 0));
        let nodes = tree.finish();
        assert_eq!(nodes.len(), 2);
        assert!(nodes
            .iter()
            .all(|node| node.label.is_empty() && node.count == 2));
        assert!(nodes.iter().any(|node| node.kind == CellKind::Null));
        assert!(nodes.iter().any(|node| node.kind == CellKind::String));
    }

    #[test]
    fn rejected_vacant_nodes_leave_existing_counts_and_budget_totals_intact() {
        for (max_nodes, max_bytes) in [(1, 8), (8, 1)] {
            let mut tree = GroupTreeBuilder::default();
            tree.add_with_limits(&[Some("a")], max_nodes, max_bytes)
                .unwrap();
            assert!(tree
                .add_with_limits(&[Some("b")], max_nodes, max_bytes)
                .is_err());
            assert_eq!((tree.nodes, tree.label_bytes), (1, 1));
            let nodes = tree.finish();
            assert_eq!(nodes.len(), 1);
            assert_eq!(nodes[0].label, "a");
            assert_eq!(nodes[0].count, 1);
        }
    }
}
