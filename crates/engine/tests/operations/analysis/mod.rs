use trivium_engine::models::{ProjectRow, RowTarget};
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
