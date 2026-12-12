use anyhow::Error;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BulkUndoRejection {
    #[error("No bulk operation to undo.")]
    NoOperation,
    #[error("Annotation changed since the bulk operation; undo would overwrite it.")]
    AnnotationChanged,
}

#[derive(Debug, Error)]
pub enum AppError {
    #[error("{0}")]
    Message(String),
    #[error("{0}")]
    InvalidImportSource(String),
    #[error("{0}")]
    InvalidIocRules(String),
    #[error("{0}")]
    InvalidFormatDefinition(String),
    #[error("The saved note changed. Review it before saving again.")]
    MemoConflict,
    #[error(transparent)]
    BulkUndoRejected(#[from] BulkUndoRejection),
    #[error(transparent)]
    Other(#[from] Error),
}

impl From<AppError> for String {
    fn from(err: AppError) -> Self {
        err.to_string()
    }
}
