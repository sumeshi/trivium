use anyhow::Error;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BulkUndoRejection {
    #[error("No bulk operation to undo.")]
    NoOperation,
    #[error("Annotations changed. Review the current rows before undoing the latest bulk edit.")]
    ReviewChanged,
    #[error("Annotation changed since the bulk operation; undo would overwrite it.")]
    AnnotationChanged,
}

/// Stable machine-readable error categories for engine operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorCode {
    InvalidInput,
    NotFound,
    StaleResult,
    StalePreview,
    Conflict,
    MemoConflict,
    OverwriteRequired,
    JobLimit,
    Cancelled,
    OperationFailed,
}

impl ErrorCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidInput => "invalid_input",
            Self::NotFound => "not_found",
            Self::StaleResult => "stale_result",
            Self::StalePreview => "stale_preview",
            Self::Conflict => "conflict",
            Self::MemoConflict => "memo_conflict",
            Self::OverwriteRequired => "overwrite_required",
            Self::JobLimit => "job_limit",
            Self::Cancelled => "cancelled",
            Self::OperationFailed => "operation_failed",
        }
    }
}

#[derive(Debug, Error)]
pub enum AppError {
    #[error("{0}")]
    Message(String),
    #[error("{0}")]
    InvalidInput(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    StaleResult(&'static str),
    #[error("{0}")]
    StalePreview(&'static str),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    InvalidImportSource(String),
    #[error("{0}")]
    InvalidIocRules(String),
    #[error("{0}")]
    CatalogRejected(String),
    #[error("The saved flag changed. Review it before trying again.")]
    FlagConflict,
    #[error("The saved note changed. Review it before saving again.")]
    MemoConflict,
    #[error("{0}")]
    OverwriteRequired(String),
    #[error("{0}")]
    JobLimit(String),
    #[error("{}", messages::CANCELLED)]
    Cancelled,
    #[error(transparent)]
    BulkUndoRejected(#[from] BulkUndoRejection),
    #[error(transparent)]
    Other(Error),
}

impl AppError {
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::InvalidInput(_)
            | Self::InvalidImportSource(_)
            | Self::InvalidIocRules(_)
            | Self::CatalogRejected(_) => ErrorCode::InvalidInput,
            Self::NotFound(_) => ErrorCode::NotFound,
            Self::StaleResult(_) => ErrorCode::StaleResult,
            Self::StalePreview(_) => ErrorCode::StalePreview,
            Self::Conflict(_) | Self::FlagConflict => ErrorCode::Conflict,
            Self::BulkUndoRejected(BulkUndoRejection::NoOperation) => ErrorCode::InvalidInput,
            Self::BulkUndoRejected(_) => ErrorCode::Conflict,
            Self::MemoConflict => ErrorCode::MemoConflict,
            Self::OverwriteRequired(_) => ErrorCode::OverwriteRequired,
            Self::JobLimit(_) => ErrorCode::JobLimit,
            Self::Cancelled => ErrorCode::Cancelled,
            Self::Other(error) => error
                .downcast_ref::<Self>()
                .map_or(ErrorCode::OperationFailed, Self::code),
            Self::Message(_) => ErrorCode::OperationFailed,
        }
    }

    pub fn is_rejection(&self) -> bool {
        self.code() != ErrorCode::OperationFailed
    }
}

impl From<Error> for AppError {
    fn from(error: Error) -> Self {
        match error.downcast::<AppError>() {
            Ok(error) => error,
            Err(error) => Self::Other(error),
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
    pub const DATETIME_FORMATS_CHANGED: &str =
        "Date/time settings changed. Reopen the project and try again.";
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
        assert!(AppError::InvalidInput("Invalid format.".into()).is_rejection());
        assert!(AppError::CatalogRejected("This pattern changed.".into()).is_rejection());
        assert!(AppError::Other(anyhow::Error::new(AppError::InvalidInput(
            "The date/time format changed.".into(),
        )))
        .is_rejection());
        assert!(!AppError::Message("disk full".into()).is_rejection());
        assert!(!AppError::Other(anyhow::anyhow!("disk full")).is_rejection());
    }

    #[test]
    fn stable_codes_cover_each_error_category() {
        let cases = [
            (AppError::InvalidInput("bad".into()), "invalid_input"),
            (AppError::NotFound("missing".into()), "not_found"),
            (
                AppError::StaleResult(messages::CURRENT_RESULTS_CHANGED),
                "stale_result",
            ),
            (
                AppError::StalePreview(messages::PREVIEW_TARGET_CHANGED),
                "stale_preview",
            ),
            (AppError::Conflict("changed".into()), "conflict"),
            (AppError::MemoConflict, "memo_conflict"),
            (
                AppError::OverwriteRequired("exists".into()),
                "overwrite_required",
            ),
            (
                AppError::JobLimit(messages::OPERATION_QUEUE_FULL.into()),
                "job_limit",
            ),
            (AppError::Cancelled, "cancelled"),
            (AppError::Message("failed".into()), "operation_failed"),
        ];
        for (error, expected) in cases {
            assert_eq!(error.code().as_str(), expected, "{error}");
        }
        assert_eq!(
            AppError::InvalidImportSource("bad import".into())
                .code()
                .as_str(),
            "invalid_input"
        );
        assert_eq!(
            AppError::BulkUndoRejected(BulkUndoRejection::NoOperation)
                .code()
                .as_str(),
            "invalid_input"
        );
        assert_eq!(
            AppError::BulkUndoRejected(BulkUndoRejection::AnnotationChanged)
                .code()
                .as_str(),
            "conflict"
        );
    }

    #[test]
    fn anyhow_wrapping_a_typed_error_keeps_its_category() {
        let wrapped: anyhow::Error =
            AppError::StalePreview(messages::PREVIEW_ANNOTATIONS_CHANGED).into();
        let error = AppError::from(wrapped);
        assert_eq!(error.code(), ErrorCode::StalePreview);
        assert_eq!(error.to_string(), messages::PREVIEW_ANNOTATIONS_CHANGED);
    }
}
