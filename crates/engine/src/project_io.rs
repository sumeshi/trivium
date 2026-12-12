use std::fs::File;
use std::io::BufWriter;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};

use anyhow::{bail, Context, Result};
use polars::io::parquet::write::{BatchedWriter, KeyValueMetadata};
use polars::prelude::{
    AnyValue, DataFrame, DataType, Field, ParquetReader, ParquetWriter, Schema, SerReader,
};
use serde_json::Value;

use crate::models::{ColumnMeta, ProjectMeta};
use crate::value_utils::anyvalue_to_search_string;

mod page;
mod read_stats;
mod reader;

pub use page::{
    read_page_dataframe, read_page_dataframe_with_job, read_page_rows_dataframe,
    read_page_rows_dataframe_with_job,
};
pub use read_stats::{project_read_stats, reset_project_read_stats, ProjectReadStats};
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
        bail!(
            "Unsupported project storage version {}. This application supports versions 2 and {}.",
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

/// Number of [`read_project_dataframe`] calls since process start.
///
/// Test instrumentation only: annotation updates must not increment this.
pub static PROJECT_DATA_READS: AtomicU64 = AtomicU64::new(0);
/// Number of full-frame parquet reads since process start.
///
/// Test instrumentation only. [`read_project_dataframe`] increments this;
/// page and column projections do not.
pub static PROJECT_FULL_READS: AtomicU64 = AtomicU64::new(0);
/// Number of page reads made through [`read_page_dataframe`] since process
/// start, including reads that serve an arbitrary row-id page.
///
/// Test instrumentation only.
pub static PROJECT_PAGE_READS: AtomicU64 = AtomicU64::new(0);

fn last_page_projection_store() -> &'static Mutex<Vec<String>> {
    static PROJECTION: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    PROJECTION.get_or_init(|| Mutex::new(Vec::new()))
}

fn last_column_read_projection_store() -> &'static Mutex<Vec<String>> {
    static PROJECTION: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    PROJECTION.get_or_init(|| Mutex::new(Vec::new()))
}

fn record_projection(store: &'static Mutex<Vec<String>>, columns: &[String]) {
    let mut recorded = store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    recorded.clear();
    recorded.extend_from_slice(columns);
}

/// Reads the counter maintained by [`read_project_dataframe`]. Test-only.
pub fn project_data_reads() -> u64 {
    PROJECT_DATA_READS.load(Ordering::Relaxed)
}

/// Full-frame reads made through [`read_project_dataframe`]. Test-only.
pub fn project_full_reads() -> u64 {
    PROJECT_FULL_READS.load(Ordering::Relaxed)
}

/// Page reads made through [`read_page_dataframe`]. Test-only.
pub fn project_page_reads() -> u64 {
    PROJECT_PAGE_READS.load(Ordering::Relaxed)
}

/// Record projected streaming query reads alongside materialized reads.
pub(crate) fn record_column_read_projection(columns: &[String]) {
    record_projection(last_column_read_projection_store(), columns);
}

/// Column projection of the most recent page read. Test-only.
pub fn last_page_projection() -> Vec<String> {
    last_page_projection_store()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

/// Column projection of the most recent projected column read. Test-only.
pub fn last_column_read_projection() -> Vec<String> {
    last_column_read_projection_store()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
}

/// Resets [`PROJECT_DATA_READS`] and the recorded projections. Test-only.
pub fn reset_project_data_reads() {
    PROJECT_DATA_READS.store(0, Ordering::Relaxed);
}

/// Resets both full-read and page-read counters and their projections.
/// Test-only.
pub fn reset_project_read_counters() {
    reset_project_read_stats();
    PROJECT_DATA_READS.store(0, Ordering::Relaxed);
    PROJECT_FULL_READS.store(0, Ordering::Relaxed);
    PROJECT_PAGE_READS.store(0, Ordering::Relaxed);
    last_page_projection_store()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
    last_column_read_projection_store()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
}

pub fn read_project_dataframe(path: &Path) -> Result<DataFrame> {
    PROJECT_DATA_READS.fetch_add(1, Ordering::Relaxed);
    PROJECT_FULL_READS.fetch_add(1, Ordering::Relaxed);
    ParquetReader::new(File::open(path)?)
        .finish()
        .context("failed to read parquet file")
}

/// All column names in the file, including internal storage columns.
///
/// This reads the parquet footer only; it never materializes rows.
pub fn read_project_schema_columns(path: &Path) -> Result<Vec<String>> {
    let mut reader = ParquetReader::new(File::open(path)?);
    let schema = reader.schema().context("failed to read parquet schema")?;
    Ok(schema.iter_names().map(ToString::to_string).collect())
}

/// Row count from the parquet footer, without materializing any column.
pub fn read_project_row_count(path: &Path) -> Result<usize> {
    let mut reader = ParquetReader::new(File::open(path)?);
    reader
        .num_rows()
        .context("failed to read parquet row count")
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
pub(crate) fn project_data_schema(path: &Path, meta: &ProjectMeta) -> Result<Vec<String>> {
    let mut file = match File::open(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            bail!("Project data file missing.")
        }
        file => file?,
    };
    let footer = polars_parquet::read::read_metadata(&mut file)
        .context("Cannot read the project data footer.")?;
    let mut ids = footer
        .key_value_metadata
        .iter()
        .flatten()
        .filter(|kv| kv.key == PROJECT_ID_KEY);
    let matches_id = match ids.next() {
        None => meta.storage_version == 2,
        Some(pair) => pair.value.as_deref() == Some(&meta.id.to_string()) && ids.next().is_none(),
    };
    if !matches_id {
        bail!(
            "Project data ID does not match project.sqlite. Restore both files from the same case."
        );
    }
    if footer.num_rows != meta.total_records {
        bail!("Project data row count does not match project.sqlite.");
    }
    let schema: Vec<_> = footer
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_owned())
        .collect();
    let columns = schema.iter().filter(|name| !is_internal_column(name));
    if !columns.eq(meta.columns.iter().map(|col| &col.id))
        || !schema.iter().any(|field| field == INTERNAL_ORIGINAL)
        || !schema.iter().any(|field| field == INTERNAL_ROW_ID)
        || (meta.storage_version >= 3
            && !schema.iter().any(|field| field == INTERNAL_SOURCE_RECORD))
    {
        bail!("Project data columns do not match project.sqlite.");
    }
    Ok(schema)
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
    record_projection(last_column_read_projection_store(), columns);
    let mut reader = ProjectBatchReader::open(path, columns)?;
    let mut output = reader.empty_frame()?;
    while let Some(batch) = reader.next_with_job(job) {
        output.vstack_mut(&batch?.frame)?;
    }
    job.check_cancelled()?;
    Ok(output)
}

pub fn write_project_dataframe(path: &Path, df: &mut DataFrame) -> Result<()> {
    let file =
        File::create(path).with_context(|| format!("failed to create parquet file {:?}", path))?;
    let writer = ParquetWriter::new(file);
    writer.finish(df).context("failed to write parquet file")?;
    Ok(())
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

/// Reads and parses the `__original` column, one JSON value per row.
///
/// CSV projects store a string array of the original cells; JSON projects
/// store the original object. JSON numbers are parsed by `serde_json` without
/// rounding, and a missing key stays missing while an explicit null stays null.
pub fn read_original_records(project_dir: &Path) -> Result<Vec<Value>> {
    let df = read_project_dataframe(&project_dir.join("data.parquet"))?;
    let series = df.column(INTERNAL_ORIGINAL).with_context(|| {
        format!(
            "project at {:?} has no {} column",
            project_dir, INTERNAL_ORIGINAL
        )
    })?;
    let mut records = Vec::with_capacity(series.len());
    for index in 0..series.len() {
        let value = series.get(index)?;
        let parsed = match value {
            AnyValue::Null => Value::Null,
            other => {
                let text = anyvalue_to_search_string(&other).unwrap_or_default();
                crate::import::parse_json_value(text.as_bytes())
                    .with_context(|| format!("failed to parse original record at row {}", index))?
            }
        };
        records.push(parsed);
    }
    Ok(records)
}
