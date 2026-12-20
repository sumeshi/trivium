use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub enum Op {
    Eq,
    Kind,
    Ne,
    Gt,
    Lt,
    Ge,
    Le,
    Contains,
    StartsWith,
    EndsWith,
    Regex,
    In,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub enum GroupKind {
    And,
    Or,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Condition {
    pub column: String,
    pub op: Op,
    #[serde(default)]
    pub values: Vec<String>,
    #[serde(default)]
    pub negated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FormatCondition {
    pub columns: Vec<String>,
    pub format: crate::formats::FormatDefinition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub equals: Option<String>,
    #[serde(default)]
    pub negated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TagCondition {
    pub tag: String,
    #[serde(default)]
    pub negated: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Group {
    pub kind: GroupKind,
    #[serde(default)]
    pub children: Vec<Node>,
}

/// An untagged tree of source, format, and annotation predicates.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ts_rs::TS)]
#[serde(untagged)]
pub enum Node {
    Condition(Condition),
    Format(FormatCondition),
    Tag(TagCondition),
    Group(Group),
}

impl Node {
    /// Visits every column referenced by this tree in traversal order.
    pub fn visit_columns<'a>(&'a self, visit: &mut impl FnMut(&'a str)) {
        match self {
            Self::Condition(condition) => visit(condition.column.as_str()),
            Self::Format(condition) => condition.columns.iter().for_each(|column| visit(column)),
            Self::Tag(_) => {}
            Self::Group(group) => {
                for child in &group.children {
                    child.visit_columns(visit);
                }
            }
        }
    }

    /// Column names referenced by this tree, in traversal order.
    pub fn columns(&self) -> Vec<&str> {
        let mut columns = Vec::new();
        self.visit_columns(&mut |column| columns.push(column));
        columns
    }

    pub(crate) fn reads_tags(&self) -> bool {
        match self {
            Self::Tag(_) => true,
            Self::Group(group) => group.children.iter().any(Self::reads_tags),
            Self::Condition(_) | Self::Format(_) => false,
        }
    }
}
