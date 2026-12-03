//! Scan source JSON values using the same format input as query filters.
use std::path::Path;

use crate::{
    error::AppError,
    formats::{CompiledFormat, JsonSelection, PrimitiveSink},
    jobs::JobContext,
    models::ProjectMeta,
    project_io::{read_project_schema_columns, INTERNAL_ORIGINAL},
};

use super::aggregate::{limit_error, Accumulator};

pub(super) struct JsonExtraction(JsonSelection);

impl JsonExtraction {
    pub fn from_project(
        meta: &ProjectMeta,
        columns: &[String],
        path: &Path,
        job: &JobContext,
    ) -> Result<Option<Self>, AppError> {
        job.check_cancelled()?;
        match meta.source_format.as_deref() {
            Some("csv") => return Ok(None),
            Some("json" | "jsonl" | "ndjson") => {}
            Some(format) => {
                return Err(AppError::Message(format!(
                    "Unsupported extraction source format {format:?}. Reimport this project."
                )))
            }
            None => {
                return Err(AppError::Message(
                    "Extraction requires a saved source format. Reimport this project.".into(),
                ))
            }
        }
        if !read_project_schema_columns(path)
            .map_err(AppError::from)?
            .iter()
            .any(|column| column == INTERNAL_ORIGINAL)
        {
            return Err(AppError::Message(
                "JSON extraction requires stored original records. Reimport this project.".into(),
            ));
        }
        let mut selection = JsonSelection::default();
        for id in columns {
            let source = meta
                .columns
                .iter()
                .find(|column| column.id == *id)
                .map(|column| column.source.as_str())
                .ok_or_else(|| {
                    AppError::Message(
                        "JSON extraction requires source column paths. Reimport this project."
                            .into(),
                    )
                })?;
            selection.add_source(source)?;
        }
        Ok(Some(Self(selection)))
    }

    pub fn scan(
        &self,
        text: &str,
        row: usize,
        matcher: &CompiledFormat,
        accumulator: &mut Accumulator,
        job: &JobContext,
    ) -> Result<(), AppError> {
        let mut sink = Extraction {
            row,
            matcher,
            accumulator,
            job,
        };
        self.0.scan(text, row, &mut sink).map(|_| ())
    }
}

struct Extraction<'a> {
    row: usize,
    matcher: &'a CompiledFormat,
    accumulator: &'a mut Accumulator,
    job: &'a JobContext,
}

impl PrimitiveSink for Extraction<'_> {
    fn check(&mut self) -> Result<(), AppError> {
        self.job.check_cancelled()
    }

    fn check_scratch(&self, bytes: usize) -> Result<(), AppError> {
        if bytes > self.accumulator.available() {
            return Err(limit_error());
        }
        Ok(())
    }

    fn visit(&mut self, text: &str, transient: usize) -> Result<bool, AppError> {
        self.job.check_cancelled()?;
        let mut occurrences = self.matcher.occurrences(text);
        while let Some(found) = occurrences.next_with_check(&mut || self.job.check_cancelled())? {
            self.accumulator.observe(self.row, found, transient)?;
        }
        Ok(false)
    }
}
