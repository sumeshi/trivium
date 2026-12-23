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
    CatalogRejected(String),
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

/// Messages that the desktop client uses to classify string rejections.
pub mod messages {
    pub const PREVIEW_TARGET_CHANGED: &str = "Target changed; preview again.";
    pub const PREVIEW_ANNOTATIONS_CHANGED: &str = "Annotations changed; preview again.";
    pub const CURRENT_RESULTS_CHANGED: &str =
        "The current results changed. Refresh the table and try again.";
    pub const SELECTION_CHANGED: &str =
        "Selected rows are no longer in the current result. Select again.";
    pub const CANCELLED: &str = "Cancelled.";
    pub const OPERATION_QUEUE_FULL: &str =
        "The operation queue is full. Wait for an operation to finish.";
    pub const STORAGE_QUEUE_FULL: &str = "The storage queue is full. Wait for a save to finish.";
}
