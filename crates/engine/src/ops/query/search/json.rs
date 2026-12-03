use polars::prelude::{DataFrame, StringChunked};

use crate::{error::AppError, models::ProjectMeta, project_io::INTERNAL_ORIGINAL};

use super::PreparedQuery;

impl PreparedQuery {
    pub(crate) fn configure_json_formats(&mut self, meta: &ProjectMeta) -> Result<(), AppError> {
        if !matches!(
            meta.source_format.as_deref(),
            Some("json" | "jsonl" | "ndjson")
        ) {
            return Ok(());
        }
        if let Some(node) = &mut self.node {
            let mut ordinary_columns = Vec::new();
            self.reads_json_formats =
                node.prepare_json_formats(&meta.columns, &mut ordinary_columns)?;
            if self.reads_json_formats {
                // A pattern reads the original record. Retain flattened
                // columns only for predicates that still consume their cells.
                self.required_columns.retain(|name| {
                    ordinary_columns
                        .iter()
                        .any(|column| column.eq_ignore_ascii_case(name))
                });
            }
        }
        Ok(())
    }

    pub(super) fn original_json<'a>(
        &self,
        frame: &'a DataFrame,
    ) -> Result<Option<&'a StringChunked>, AppError> {
        if !self.reads_json_formats {
            return Ok(None);
        }
        frame
            .column(INTERNAL_ORIGINAL)
            .and_then(|column| column.str())
            .map(Some)
            .map_err(|error| {
                AppError::Message(format!(
                    "Could not read original JSON records for format filters: {error}"
                ))
            })
    }
}
