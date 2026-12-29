use std::fs::File;
use std::io::BufWriter;
use std::path::Path;

use anyhow::{bail, Context, Result};
use polars::io::parquet::write::{BatchedWriter, KeyValueMetadata};
use polars::prelude::{
    CompatLevel, DataFrame, DataType, Field, ParquetWriter, Schema, StatisticsOptions,
};

use crate::models::{ColumnMeta, ProjectMeta};
use crate::source_file::open_data_file;
use crate::source_identity::DataRevision;

mod footer;
mod page;
#[cfg(feature = "test-support")]
mod read_stats;
mod reader;
#[cfg(feature = "test-support")]
mod test_support;
#[cfg(feature = "test-support")]
pub use test_support::*;

pub use page::{
    read_page_dataframe, read_page_dataframe_with_job, read_page_rows_dataframe,
    read_page_rows_dataframe_with_job,
};
#[cfg(feature = "test-support")]
pub use read_stats::*;
pub(crate) use reader::prefer_json_projection;
pub use reader::{ProjectBatch, ProjectBatchReader, PROJECT_BATCH_ROWS};

/// Original record JSON column.
pub const INTERNAL_ORIGINAL: &str = "__original";
/// One byte per source field, aligned with the flattened columns.
pub const INTERNAL_JSON_TYPES: &str = "__trivium_json_types";
/// Source record location for each imported row: the physical CSV/JSONL line
/// number or the 1-based JSON array element. Kept so an import error or a
/// later review can point back to the original record even when blank lines or
/// embedded newlines make the row id differ from the source location.
pub const INTERNAL_SOURCE_RECORD: &str = "__trivium_source_record";

#[derive(Clone, Copy)]
pub enum ProjectLayout {
    Csv,
    TypedCsv,
    Json,
}

impl ProjectLayout {
    pub(crate) fn csv(has_json_types: bool) -> Self {
        if has_json_types {
            Self::TypedCsv
        } else {
            Self::Csv
        }
    }

    fn internal_fields(self) -> impl Iterator<Item = (&'static str, DataType)> {
        [
            matches!(self, Self::Json).then_some((INTERNAL_ORIGINAL, DataType::String)),
            Some((INTERNAL_SOURCE_RECORD, DataType::Int64)),
            (!matches!(self, Self::Csv)).then_some((INTERNAL_JSON_TYPES, DataType::Binary)),
        ]
        .into_iter()
        .flatten()
    }
}

const PROJECT_ID_KEY: &str = "trivium.project_id";

/// Reject unsupported project formats before reading or changing case data.
pub(crate) fn validate_project_storage(meta: &ProjectMeta) -> Result<()> {
    crate::version::require_compatible("project", &meta.created_with_version)
        .map_err(anyhow::Error::msg)
}

/// Internal columns are never part of the data column list, search scope,
/// output columns, or analysis inputs.
pub fn is_internal_column(name: &str) -> bool {
    matches!(
        name,
        INTERNAL_ORIGINAL | INTERNAL_SOURCE_RECORD | INTERNAL_JSON_TYPES
    )
}

/// All column names in the file, including internal storage columns.
///
/// This reads the parquet footer only; it never materializes rows.
pub fn read_project_schema_columns(path: &Path) -> Result<Vec<String>> {
    Ok(read_project_schema_and_row_count(path)?.0)
}

/// Schema names and row count from one cached Parquet footer.
pub fn read_project_schema_and_row_count(path: &Path) -> Result<(Vec<String>, usize)> {
    let footer = footer::read(&mut open_data_file(path)?)?;
    Ok((
        footer
            .fields
            .iter_names()
            .map(ToString::to_string)
            .collect(),
        footer.num_rows,
    ))
}

/// Check the immutable evidence against its SQLite registration before using row IDs.
pub(crate) fn project_data_schema(
    path: &Path,
    meta: &ProjectMeta,
) -> Result<(std::sync::Arc<[String]>, DataRevision)> {
    let mut file = match open_data_file(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            bail!("Project data file missing.")
        }
        file => file?,
    };
    let revision = DataRevision::read(path, &file)?;
    let footer = footer::read(&mut file).context("Cannot read the project data footer.")?;
    let matches_id = match footer.project_ids.as_slice() {
        [Some(id)] => *id == meta.id.to_string(),
        _ => false,
    };
    if !matches_id {
        bail!(
            "Project data ID does not match project.sqlite. Restore both files from the same case."
        );
    }
    if footer.num_rows != meta.total_records {
        bail!("Project data row count does not match project.sqlite.");
    }
    let schema = &footer.schema;
    let layout = if meta.is_json() {
        ProjectLayout::Json
    } else if meta.source_format.as_deref() == Some("csv") {
        ProjectLayout::csv(meta.has_json_types)
    } else {
        bail!("Missing or unsupported project source format. Reimport this project.");
    };
    let columns = meta.columns.iter().map(|col| col.id.as_str());
    let internal = layout.internal_fields().map(|(name, _)| name);
    if !schema
        .iter()
        .map(String::as_str)
        .eq(columns.chain(internal))
        || meta
            .columns
            .iter()
            .enumerate()
            .any(|(i, col)| col.order != i || is_internal_column(&col.id))
        || (!meta.has_json_types && (meta.is_json() || meta.json_parents.is_some()))
        || layout.internal_fields().any(|(name, dtype)| {
            footer
                .fields
                .get(name)
                .is_none_or(|field| field.dtype != dtype.to_arrow(CompatLevel::newest()))
        })
    {
        bail!("Project data columns do not match project.sqlite.");
    }
    Ok((schema.clone(), revision))
}

fn project_writer(path: &Path, id: uuid::Uuid) -> Result<ParquetWriter<BufWriter<File>>> {
    let file =
        File::create(path).with_context(|| format!("failed to create parquet file {:?}", path))?;
    let identity = KeyValueMetadata::from_static(vec![(PROJECT_ID_KEY.to_owned(), id.to_string())]);
    // Readers select row groups by position and never use column statistics.
    Ok(ParquetWriter::new(BufWriter::new(file))
        .with_statistics(StatisticsOptions::empty())
        .with_key_value_metadata(Some(identity)))
}

/// Writes project Parquet one bounded batch at a time.
pub struct BatchDataWriter {
    inner: BatchedWriter<BufWriter<File>>,
}

impl BatchDataWriter {
    pub fn create(
        path: &Path,
        columns: &[ColumnMeta],
        project_id: uuid::Uuid,
        layout: ProjectLayout,
    ) -> Result<Self> {
        let schema: Schema = columns
            .iter()
            .map(|column| Field::new(column.id.clone().into(), DataType::String))
            .chain(
                layout
                    .internal_fields()
                    .map(|(name, dtype)| Field::new(name.into(), dtype)),
            )
            .collect();
        let inner = project_writer(path, project_id)?
            .batched(&schema)
            .context("failed to create parquet writer")?;
        Ok(Self { inner })
    }

    pub fn write_batch(&mut self, df: &DataFrame) -> Result<()> {
        self.inner
            .write_batch(df)
            .context("failed to write parquet batch")
    }

    pub fn finish(self) -> Result<()> {
        self.inner
            .finish()
            .context("failed to finish parquet file")?;
        Ok(())
    }
}
