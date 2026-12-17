use std::fs::File;
use std::io::BufWriter;
use std::path::Path;

use anyhow::{bail, Context, Result};
use polars::io::parquet::write::{BatchedWriter, KeyValueMetadata};
use polars::prelude::{
    DataFrame, DataType, Field, ParquetReader, ParquetWriter, Schema, SerReader,
};

use crate::models::{ColumnMeta, ProjectMeta};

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
pub use reader::{ProjectBatch, ProjectBatchReader, PROJECT_BATCH_ROWS};

/// Internal row id column.
pub const INTERNAL_ROW_ID: &str = "__rowid";
/// Original record JSON column.
pub const INTERNAL_ORIGINAL: &str = "__original";
/// Source record location for each imported row: the physical CSV/JSONL line
/// number or the 1-based JSON array element. Kept so an import error or a
/// later review can point back to the original record even when blank lines or
/// embedded newlines make the row id differ from the source location.
pub const INTERNAL_SOURCE_RECORD: &str = "__trivium_source_record";

pub const PROJECT_STORAGE_VERSION: u32 = 3;
const PROJECT_ID_KEY: &str = "trivium.project_id";

/// Reject unsupported project formats before reading or changing case data.
pub fn validate_project_storage(meta: &ProjectMeta) -> Result<()> {
    if !matches!(meta.storage_version, 2 | PROJECT_STORAGE_VERSION) {
        let creator = meta
            .created_with_version
            .as_deref()
            .map(|version| format!(" Created with Trivium {version}."))
            .unwrap_or_default();
        bail!(
            "Unsupported project storage version {}.{creator} This application supports versions 2 and {}.",
            meta.storage_version,
            PROJECT_STORAGE_VERSION
        );
    }
    Ok(())
}

/// Internal columns are never part of the data column list, search scope,
/// output columns, or analysis inputs.
pub fn is_internal_column(name: &str) -> bool {
    name == INTERNAL_ROW_ID || name == INTERNAL_ORIGINAL || name == INTERNAL_SOURCE_RECORD
}

/// All column names in the file, including internal storage columns.
///
/// This reads the parquet footer only; it never materializes rows.
pub fn read_project_schema_columns(path: &Path) -> Result<Vec<String>> {
    Ok(read_project_schema_and_row_count(path)?.0)
}

/// Schema names and row count from one cached Parquet footer.
pub fn read_project_schema_and_row_count(path: &Path) -> Result<(Vec<String>, usize)> {
    let mut reader = ParquetReader::new(File::open(path)?);
    let columns = reader
        .schema()
        .context("failed to read parquet schema")?
        .iter_names()
        .map(ToString::to_string)
        .collect();
    let rows = reader
        .num_rows()
        .context("failed to read parquet row count")?;
    Ok((columns, rows))
}

/// Check the immutable evidence against its SQLite registration before using row IDs.
pub(crate) fn project_data_schema(
    path: &Path,
    meta: &ProjectMeta,
) -> Result<std::sync::Arc<[String]>> {
    let mut file = match File::open(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            bail!("Project data file missing.")
        }
        file => file?,
    };
    let footer = footer::read(&mut file).context("Cannot read the project data footer.")?;
    let matches_id = match footer.project_ids.as_slice() {
        [] => meta.storage_version == 2,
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
    let columns = schema.iter().filter(|name| !is_internal_column(name));
    if !columns.eq(meta.columns.iter().map(|col| &col.id))
        || !schema.iter().any(|field| field == INTERNAL_ORIGINAL)
        || !schema.iter().any(|field| field == INTERNAL_ROW_ID)
        || (meta.storage_version >= 3
            && !schema.iter().any(|field| field == INTERNAL_SOURCE_RECORD))
    {
        bail!("Project data columns do not match project.sqlite.");
    }
    Ok(schema.clone())
}

fn project_identity(id: uuid::Uuid) -> KeyValueMetadata {
    KeyValueMetadata::from_static(vec![(PROJECT_ID_KEY.to_owned(), id.to_string())])
}

/// Materialize a projected frame with cancellation between bounded batches.
/// Streaming callers should consume [`ProjectBatchReader`] directly instead.
pub fn read_project_columns_with_job(
    path: &Path,
    columns: &[String],
    job: &crate::jobs::JobContext,
) -> Result<DataFrame> {
    job.check_cancelled()?;
    #[cfg(feature = "test-support")]
    record_column_read_projection(columns);
    let mut reader = ProjectBatchReader::open(path, columns)?;
    let mut output = reader.empty_frame()?;
    while let Some(batch) = reader.next_with_job(job) {
        output.vstack_mut(&batch?.frame)?;
    }
    job.check_cancelled()?;
    Ok(output)
}

/// Writes project Parquet one bounded batch at a time.
///
/// [`ParquetWriter::batched`] writes every
/// [`write_batch`](Self::write_batch) call as its own row group and only
/// writes the footer on [`finish`](Self::finish). The schema is fixed from the
/// CSV header so every batch has the same columns: the imported data columns,
/// then `__original`, `__rowid`, and `__trivium_source_record`.
pub struct BatchDataWriter {
    inner: BatchedWriter<BufWriter<File>>,
}

impl BatchDataWriter {
    pub fn create(path: &Path, columns: &[ColumnMeta], project_id: uuid::Uuid) -> Result<Self> {
        let fields: Vec<Field> = columns
            .iter()
            .map(|column| Field::new(column.id.clone().into(), DataType::String))
            .chain([
                Field::new(INTERNAL_ORIGINAL.into(), DataType::String),
                Field::new(INTERNAL_ROW_ID.into(), DataType::Int64),
                Field::new(INTERNAL_SOURCE_RECORD.into(), DataType::Int64),
            ])
            .collect();
        let schema: Schema = fields.into_iter().collect();
        let file = File::create(path)
            .with_context(|| format!("failed to create parquet file {:?}", path))?;
        let inner = ParquetWriter::new(BufWriter::new(file))
            .with_key_value_metadata(Some(project_identity(project_id)))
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

/// Thin id/label/source mapping for a project's data columns.
///
/// Column identities and source names come from the recorded project metadata.
#[derive(Debug, Clone)]
pub struct ProjectColumns {
    columns: Vec<ColumnMeta>,
}

impl ProjectColumns {
    pub fn from_meta(meta: &ProjectMeta) -> Self {
        let columns = meta
            .columns
            .iter()
            .filter(|column| !is_internal_column(&column.id))
            .cloned()
            .collect();
        Self { columns }
    }

    pub fn columns(&self) -> &[ColumnMeta] {
        &self.columns
    }

    pub fn ids(&self) -> Vec<String> {
        self.columns
            .iter()
            .map(|column| column.id.clone())
            .collect()
    }

    /// Display label for an id, using the id when the column is unknown.
    pub fn label(&self, id: &str) -> String {
        self.columns
            .iter()
            .find(|column| column.id == id)
            .map(|column| column.label.clone())
            .unwrap_or_else(|| id.to_string())
    }
}
