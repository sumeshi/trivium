use crate::common;
use trivium_engine::{
    analysis::{group_time::GroupGranularity, histogram::HistogramBucket},
    condition::{Condition, Group, GroupKind, Node, Op},
    models::{ProjectRow, RowTarget},
    ops::{
        group::GroupTreePayload,
        rows::{QueryFilters, QuerySpec},
    },
};
use uuid::Uuid;

mod diff;
mod dupes_null;
mod extraction_snapshot;
mod group;
mod group_time;
mod group_values;
mod histogram_decimal_precision;
mod histogram_limits;
mod histogram_scope_regression;
mod nearby;
mod panel_scope;
mod stats_limit;
mod value_types;

fn assert_origins(rows: &[ProjectRow], project_id: Uuid, indices: &[usize]) {
    assert_eq!(rows.len(), indices.len());
    for (row, &row_index) in rows.iter().zip(indices) {
        assert_eq!(
            row.origin,
            Some(RowTarget {
                project_id,
                row_index
            })
        );
    }
}

fn group_payload(
    id: Uuid,
    columns: Vec<String>,
    granularities: Vec<GroupGranularity>,
) -> GroupTreePayload {
    GroupTreePayload {
        project_id: id,
        spec: QuerySpec::default(),
        group_columns: columns,
        group_granularities: granularities,
        time_column: None,
    }
}

fn predicate(column: &str, op: Op, value: &str) -> Node {
    Node::Condition(Condition {
        column: column.into(),
        op,
        values: vec![value.into()],
        negated: false,
    })
}

fn bucket_query(column: &str, bucket: &HistogramBucket) -> QuerySpec {
    let upper = if bucket.end_inclusive { Op::Le } else { Op::Lt };
    common::filtered(QueryFilters {
        condition: Some(Node::Group(Group {
            kind: GroupKind::And,
            children: vec![
                predicate(column, Op::Ge, &bucket.start),
                predicate(column, upper, &bucket.end),
            ],
        })),
        ..Default::default()
    })
}
