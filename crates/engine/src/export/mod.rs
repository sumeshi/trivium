mod annotations;
pub(crate) mod atomic;
#[cfg(feature = "test-support")]
pub use atomic::set_export_after_write_hook;
pub mod csv;
mod csv_fields;
pub(crate) use csv_fields::CsvRecord;
mod csv_record_limit;
pub(crate) use csv_record_limit::write_checked_csv;

mod destination;
pub use destination::SelectedOutput;
pub(crate) mod headers;
pub(crate) mod limited;
pub(crate) mod ranks;
pub(crate) mod record_sink;
pub(crate) mod sorted_runs;

/// Publish a portable definition selected in the desktop Save dialog with the
/// same managed-storage protection and atomic replacement as evidence exports.
pub fn write_export_file(
    store: &crate::store::ProjectsStore,
    destination: &std::path::Path,
    allow_overwrite: bool,
    contents: &[u8],
) -> Result<(), crate::error::AppError> {
    use anyhow::Context;
    use std::io::Write;

    atomic::write_atomically(
        destination,
        &crate::jobs::JobContext::none(),
        || destination::validate_destination(destination, store, allow_overwrite),
        |_, output| {
            output
                .write_all(contents)
                .context("failed to write definition")?;
            Ok(())
        },
    )
}
