pub use crate::export::csv::{
    export_project, export_project_with_job, ExportProjectPayload, ExportResult,
};

use serde::Deserialize;

use super::query::ResultRequest;

/// CLI/desktop export request with the optional stale-result token.
#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct ExportRequest {
    #[serde(flatten)]
    pub payload: ExportProjectPayload,
    #[serde(rename = "expectedResultToken")]
    pub expected_result_token: Option<String>,
}

impl From<ExportRequest> for ResultRequest<ExportProjectPayload> {
    fn from(request: ExportRequest) -> Self {
        Self {
            action: request.payload,
            expected_result_token: request.expected_result_token,
        }
    }
}
