use std::collections::HashSet;

use super::{resolve_column, PreparedQuery};
use crate::{error::AppError, formats::FormatRows, models::ProjectMeta};

impl PreparedQuery {
    pub(in crate::ops::query) fn configure_project_formats(
        &mut self,
        meta: &ProjectMeta,
        columns: &[String],
    ) -> Result<(), AppError> {
        let Some(node) = &mut self.node else {
            return Ok(());
        };
        if meta.datetime_formats.is_some() {
            node.configure_datetime_formats(&|column| {
                meta.datetime_format(resolve_column(columns, column)?)
            })?;
        }
        if node.prepare_format_inputs(meta)? {
            self.format_column = FormatRows::column(meta);
            // Original records replace JSON paths. Grouped parents can
            // also cover requested descendants.
            let needed: HashSet<_> = node
                .columns()
                .into_iter()
                .map(str::to_ascii_lowercase)
                .collect();
            self.required_columns.retain(|id| needed.contains(id));
        }
        Ok(())
    }
}
