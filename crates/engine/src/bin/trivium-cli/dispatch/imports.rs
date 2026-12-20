use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use trivium_engine::{
    error::AppError,
    jobs::JobContext,
    models::ProjectSummary,
    ops::{
        import_preview::{
            preview_import, preview_import_from_path_with_job, ImportPreview, PreviewImportPayload,
        },
        projects::{create_project, CreateProjectPayload},
    },
    store::ProjectsStore,
};

// Long JSON pointer prefixes repeat across many columns. Bind indices to the
// ordered sample without sending all those paths back through the CLI.
fn schema_id(sample: &ImportPreview) -> String {
    let mut hash = Sha256::new();
    if let Some(width) = sample.csv_header_width {
        hash.update(b"csv");
        hash.update((width as u64).to_le_bytes());
    }
    for column in &sample.column_sources {
        hash.update((column.len() as u64).to_le_bytes());
        hash.update(column.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

#[derive(Serialize)]
pub(super) struct Preview {
    #[serde(rename = "columnSchema")]
    schema: String,
    #[serde(flatten)]
    sample: ImportPreview,
}

pub(super) fn preview(
    _: &ProjectsStore,
    payload: PreviewImportPayload,
) -> Result<Preview, AppError> {
    let sample = preview_import(payload)?;
    Ok(Preview {
        schema: schema_id(&sample),
        sample,
    })
}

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
        if !options.expected_columns.is_empty()
            || options.expected_header_width.is_some()
            || !options.excluded_columns.is_empty()
        {
            return Err(AppError::Message(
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
        if sample.column_sources.is_empty() || schema_id(&sample) != selection.schema {
            return Err(AppError::InvalidImportSource(
                "Column schema changed. Run preview_import again.".into(),
            ));
        }
        let columns = sample.column_sources;
        let mut seen = vec![false; columns.len()];
        for i in selection.exclude {
            if i >= columns.len() || std::mem::replace(&mut seen[i], true) {
                return Err(AppError::Message(format!(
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
