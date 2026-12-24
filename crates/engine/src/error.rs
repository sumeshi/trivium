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
    /// User-correctable validation or stale-state rejection, not a storage write failure.
    #[error("{0}")]
    Rejected(String),
    #[error("The saved note changed. Review it before saving again.")]
    MemoConflict,
    #[error(transparent)]
    BulkUndoRejected(#[from] BulkUndoRejection),
    #[error(transparent)]
    Other(#[from] Error),
}

impl AppError {
    /// A validation or stale-state rejection did not fail because storage could not write.
    pub fn is_rejection(&self) -> bool {
        match self {
            Self::Rejected(_)
            | Self::InvalidImportSource(_)
            | Self::InvalidIocRules(_)
            | Self::CatalogRejected(_)
            | Self::MemoConflict
            | Self::BulkUndoRejected(_) => true,
            Self::Other(error) => {
                error.downcast_ref::<Self>().is_some_and(Self::is_rejection)
                    || error
                        .chain()
                        .any(|cause| cause.downcast_ref::<Self>().is_some_and(Self::is_rejection))
            }
            Self::Message(_) => false,
        }
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejections_are_distinguished_from_storage_failures() {
        assert!(AppError::Rejected("Invalid format.".into()).is_rejection());
        assert!(AppError::CatalogRejected("This pattern changed.".into()).is_rejection());
        assert!(AppError::Other(anyhow::Error::new(AppError::Rejected(
            "The date/time format changed.".into(),
        )))
        .is_rejection());
        assert!(!AppError::Message("disk full".into()).is_rejection());
        assert!(!AppError::Other(anyhow::anyhow!("disk full")).is_rejection());
    }
}
