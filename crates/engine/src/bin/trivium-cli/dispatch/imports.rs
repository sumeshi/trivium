use serde::Deserialize;
use trivium_engine::{
    error::AppError,
    jobs::JobContext,
    models::ProjectSummary,
    ops::{
        import_preview::{preview_import_from_path_with_job, PreviewImportPayload},
        projects::{create_project, CreateProjectPayload},
    },
    store::ProjectsStore,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    schema: String,
    #[serde(default)]
    exclude: Vec<usize>,
}

#[derive(Deserialize)]
pub(super) struct Import {
    #[serde(rename = "columnSelection")]
    selection: Option<Selection>,
    #[serde(flatten)]
    payload: CreateProjectPayload,
}

pub(super) fn create(store: &ProjectsStore, request: Import) -> Result<ProjectSummary, AppError> {
    let mut payload = request.payload;
    if let Some(selection) = request.selection {
        let options = payload.import_options.get_or_insert_default();
        if options.has_column_selection() {
            return Err(AppError::InvalidInput(
                "Use columnSelection or named columns, not both.".into(),
            ));
        }
        let preview = PreviewImportPayload {
            path: payload.path.clone(),
            delimiter: payload.delimiter.clone(),
            restore_annotations: payload.restore_annotations,
            import_options: Some(options.clone()),
        };
        let sample = preview_import_from_path_with_job(
            &preview,
            payload.path.as_ref(),
            true,
            &JobContext::none(),
        )?;
        if sample.column_sources.is_empty() || sample.column_schema != selection.schema {
            return Err(AppError::InvalidImportSource(
                "Column schema changed. Run preview_import again.".into(),
            ));
        }
        let columns = sample.column_sources;
        let mut seen = vec![false; columns.len()];
        for i in selection.exclude {
            if i >= columns.len() || std::mem::replace(&mut seen[i], true) {
                return Err(AppError::InvalidInput(format!(
                    "Invalid or repeated column index {i}."
                )));
            }
            options.excluded_columns.push((i, columns[i].clone()));
        }
        options.expected_columns = columns;
        options.expected_header_width = sample.csv_header_width;
    }
    create_project(store, payload)
}
