use super::*;
use crate::value_utils::anyvalue_to_search_string;
use polars::prelude::{AnyValue, ParquetReader, SerReader};
use serde_json::Value;

pub fn read_project_dataframe(path: &Path) -> Result<DataFrame> {
    read_stats::record_full_read();
    ParquetReader::new(open_data_file(path)?)
        .finish()
        .context("failed to read parquet file")
}

pub fn write_project_dataframe(path: &Path, id: uuid::Uuid, df: &mut DataFrame) -> Result<()> {
    let file =
        File::create(path).with_context(|| format!("failed to create parquet file {:?}", path))?;
    let writer = ParquetWriter::new(file).with_key_value_metadata(Some(project_identity(id)));
    writer.finish(df).context("failed to write parquet file")?;
    Ok(())
}

/// Read the original JSON objects, preserving exact numbers and missing keys.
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
