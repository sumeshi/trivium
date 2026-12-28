//! Declarative named formats shared by filters and extraction.
pub mod catalog;
mod input;
mod json;
mod matcher;
mod model;
mod validation;

pub use catalog::{
    delete_format, list_formats, save_format, DeleteFormatPayload, FormatCatalog,
    FormatCatalogEntry, SaveFormatPayload,
};
pub(crate) use input::{FormatInput, FormatRow, FormatRows, FormatSource};
pub(crate) use json::PrimitiveSink;
pub use matcher::{CompiledFormat, FormatOccurrence, FormatOccurrences};
pub use model::{FormatDefinition, FormatExample, FormatValidation};

#[cfg(test)]
mod tests;
