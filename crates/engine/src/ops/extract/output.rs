use crate::{
    error::AppError, jobs::JobContext, models::ProjectSummary, ops::derived_csv,
    store::ProjectsStore,
};

use super::scan::ExtractedTable;

pub(super) fn open_csv(
    store: &ProjectsStore,
    table: ExtractedTable,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let ExtractedTable {
        revision,
        history,
        headers,
        values,
        filename,
        description,
    } = table;
    let options = derived_csv::CsvOptions {
        fields: &[derived_csv::Field::Computed(history)],
        ..Default::default()
    };
    derived_csv::open_csv(store, &filename, description, job, options, move |csv| {
        csv.write_record(headers)
            .map_err(|error| AppError::Other(error.into()))?;
        for (index, value) in values.iter().enumerate() {
            if index.is_multiple_of(256) {
                job.check_cancelled()?;
                job.report_progress(
                    index as u64,
                    Some(values.len() as u64),
                    Some("Preparing extracted CSV".into()),
                );
            }
            csv.write_record([
                value.value.as_str(),
                &value.count.to_string(),
                &value.rows.to_string(),
            ])
            .map_err(|error| AppError::Other(error.into()))?;
        }
        Ok(None)
    })?
    .publish(job, [&revision])
}
