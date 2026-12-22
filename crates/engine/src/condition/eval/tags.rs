use super::{GroupKind, PreparedNode, PreparedTag};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct TagFilter {
    search: String,
    condition: Option<TagPredicate>,
}

/// An opaque leaf stands for an unchanged source predicate, not a known match.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub(crate) enum TagPredicate {
    Tag(PreparedTag),
    Group {
        kind: GroupKind,
        children: Vec<Self>,
    },
    Source,
}

impl TagPredicate {
    pub(crate) fn project(node: &PreparedNode) -> Self {
        match node {
            PreparedNode::Tag(tag) => Self::Tag(tag.clone()),
            PreparedNode::Group(group) => Self::Group {
                kind: group.kind,
                children: group.children.iter().map(Self::project).collect(),
            },
            _ => Self::Source,
        }
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::Tag(tag) => tag.heap_bytes(),
            Self::Group { children, .. } => {
                children.capacity() * size_of::<Self>()
                    + children.iter().map(Self::heap_bytes).sum::<usize>()
            }
            Self::Source => 0,
        }
    }

    fn result(&self, tags: &[String]) -> Option<bool> {
        match self {
            Self::Source => None,
            Self::Tag(tag) => Some(tag.eval(tags)),
            Self::Group { kind, children } => {
                let decisive = *kind == GroupKind::Or;
                let mut result = Some(!decisive);
                for child in children {
                    match child.result(tags) {
                        Some(value) if value == decisive => return Some(value),
                        None => result = None,
                        _ => {}
                    }
                }
                result
            }
        }
    }

    pub(crate) fn affected(
        &self,
        before: &[String],
        after: &[String],
        previous: &dyn Fn() -> Option<bool>,
    ) -> bool {
        match (self.result(before), self.result(after)) {
            // Unknown on both sides can still depend on different source fields.
            (None, None) => matches!(self, Self::Group { children, .. }
                if children.iter().any(|child| child.affected(before, after, &|| None))),
            (None, Some(now)) => previous() != Some(now),
            (old, new) => old != new,
        }
    }
}

impl TagFilter {
    pub(crate) fn affected(self, before: &[String], after: &[String]) -> bool {
        let search = if self.search.contains('@') {
            let Ok(Some(node)) = crate::condition::parse_resolved_search_node(&self.search) else {
                return true;
            };
            let Ok(node) = PreparedNode::prepare_search(&node) else {
                return true;
            };
            Some(TagPredicate::project(&node))
        } else {
            None
        };
        let children = search.into_iter().chain(self.condition).collect();
        TagPredicate::Group {
            kind: GroupKind::And,
            children,
        }
        .affected(before, after, &|| None)
    }
}
