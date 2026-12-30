use super::{GroupKind, PreparedNode, PreparedTag};
use crate::error::AppError;
use serde::Deserialize;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
pub struct TagFilter {
    search: String,
    condition: Option<TagPredicate>,
    #[serde(rename = "matchedGeneration")]
    matched_generation: Option<Uuid>,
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

impl PreparedNode {
    pub(crate) fn reads_source(&self) -> bool {
        match self {
            Self::Tag(_) => false,
            Self::Group(group) => group.children.iter().any(Self::reads_source),
            Self::Condition(_) | Self::Format(_) => true,
        }
    }

    /// Keep an undecided source predicate eligible until its columns are read.
    pub(crate) fn may_match_tags(&self, tags: &[String]) -> bool {
        match self {
            Self::Tag(tag) => tag.eval(tags),
            Self::Group(group) => match group.kind {
                GroupKind::And => group
                    .children
                    .iter()
                    .all(|child| child.may_match_tags(tags)),
                GroupKind::Or => group
                    .children
                    .iter()
                    .any(|child| child.may_match_tags(tags)),
            },
            Self::Condition(_) | Self::Format(_) => true,
        }
    }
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

    pub(crate) fn reads_source(&self) -> bool {
        match self {
            Self::Source => true,
            Self::Tag(_) => false,
            Self::Group { children, .. } => children.iter().any(Self::reads_source),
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

    fn changes(&self, before: &[String], after: &[String]) -> Changes {
        match self {
            Self::Source => Changes::default(),
            Self::Tag(tag) => {
                let old = tag.eval(before);
                let new = tag.eval(after);
                Changes {
                    before: Some(old),
                    after: Some(new),
                    enter: !old && new,
                    leave: old && !new,
                }
            }
            Self::Group { kind, children } => {
                let decisive = *kind == GroupKind::Or;
                let combine = |a: Option<bool>, b: Option<bool>| {
                    if a == Some(decisive) || b == Some(decisive) {
                        Some(decisive)
                    } else {
                        a.and(b)
                    }
                };
                let mut group = Changes {
                    before: Some(!decisive),
                    after: Some(!decisive),
                    ..Default::default()
                };
                for child in children {
                    let change = child.changes(before, after);
                    group.before = combine(group.before, change.before);
                    group.after = combine(group.after, change.after);
                    if group.before == Some(decisive) && group.after == Some(decisive) {
                        break;
                    }
                    // An AND or OR can only flip in the same direction as a child.
                    group.enter |= change.enter;
                    group.leave |= change.leave;
                }
                group.enter &= group.before != Some(true) && group.after != Some(false);
                group.leave &= group.before != Some(false) && group.after != Some(true);
                group
            }
        }
    }

    pub(crate) fn affected(
        &self,
        before: &[String],
        after: &[String],
        previous: impl FnOnce() -> Option<bool>,
    ) -> bool {
        let change = self.changes(before, after);
        if change.enter == change.leave {
            return change.enter;
        }
        match change.before.or_else(previous) {
            Some(true) => change.leave,
            Some(false) => change.enter,
            None => true,
        }
    }
}

#[derive(Default)]
struct Changes {
    before: Option<bool>,
    after: Option<bool>,
    enter: bool,
    leave: bool,
}

pub(crate) struct PreparedTagFilter {
    predicate: TagPredicate,
    matched_generation: Option<Uuid>,
}

impl TagFilter {
    /// Validate and prepare the persisted predicate before applying an edit.
    pub(crate) fn prepare(self) -> Result<PreparedTagFilter, AppError> {
        crate::search::validate_search_query(&self.search).map_err(AppError::InvalidInput)?;
        let search = if self.search.contains('@') {
            let node = crate::condition::parse_resolved_search_node(&self.search)
                .map_err(AppError::InvalidInput)?
                .ok_or_else(|| {
                    AppError::InvalidInput(
                        "Invalid search query: enter at least one search term.".into(),
                    )
                })?;
            let node = PreparedNode::prepare_search(&node)
                .map_err(|error| AppError::InvalidInput(error.to_string()))?;
            Some(TagPredicate::project(&node))
        } else {
            None
        };
        let children = search.into_iter().chain(self.condition).collect();
        Ok(PreparedTagFilter {
            predicate: TagPredicate::Group {
                kind: GroupKind::And,
                children,
            },
            matched_generation: self.matched_generation,
        })
    }
}

impl PreparedTagFilter {
    pub(crate) fn affected(&self, before: &[String], after: &[String], generation: Uuid) -> bool {
        self.predicate.affected(before, after, || {
            (self.matched_generation == Some(generation)).then_some(true)
        })
    }
}
