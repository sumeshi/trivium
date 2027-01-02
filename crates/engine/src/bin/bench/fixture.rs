use anyhow::{Context, Result};
use trivium_engine::models::ProjectMeta;

pub fn source_column(meta: &ProjectMeta, source: &str) -> Result<String> {
    let pointer = format!("/{source}");
    meta.columns
        .iter()
        .find(|column| column.source == source || column.source == pointer)
        .or_else(|| meta.columns.iter().find(|column| column.label == source))
        .map(|column| column.id.clone())
        .with_context(|| format!("fixture has no {source} column"))
}
