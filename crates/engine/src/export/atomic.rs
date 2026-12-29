//! Shared atomic output transaction and source-evidence guard.
use crate::{error::AppError, jobs::JobContext, store::ProjectsStore};
use anyhow::Context;
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::{Path, PathBuf},
};

pub(crate) use super::destination::validate_destination;
use super::destination::{recheck_destination, PublishMode};

#[cfg(feature = "test-support")]
type AfterWriteHook = Box<dyn FnMut(&Path) + Send>;

#[cfg(feature = "test-support")]
static AFTER_WRITE_HOOK: parking_lot::Mutex<Option<AfterWriteHook>> = parking_lot::Mutex::new(None);

/// Test-only hook invoked after the output workspace has been written and synced.
#[cfg(feature = "test-support")]
pub fn set_export_after_write_hook(hook: Option<AfterWriteHook>) {
    *AFTER_WRITE_HOOK.lock() = hook;
}

#[cfg(feature = "test-support")]
fn invoke_after_write_hook(destination: &Path) {
    if let Some(hook) = AFTER_WRITE_HOOK.lock().as_mut() {
        hook(destination);
    }
}

struct Workspace(PathBuf);
impl Drop for Workspace {
    fn drop(&mut self) {
        crate::store::remove_workspace_directory(&self.0, "export workspace");
    }
}

pub(crate) struct PreparedOutput<'a> {
    path: &'a Path,
    store: &'a ProjectsStore,
    allow_overwrite: bool,
    approved: PublishMode,
}

impl<'a> PreparedOutput<'a> {
    pub fn prepare(
        path: &'a Path,
        store: &'a ProjectsStore,
        allow_overwrite: bool,
        job: &JobContext,
    ) -> Result<Self, AppError> {
        job.check_cancelled()?;
        let approved = validate_destination(path, store, allow_overwrite)?;
        Ok(Self {
            path,
            store,
            allow_overwrite,
            approved,
        })
    }

    pub fn write<T>(
        self,
        job: &JobContext,
        verify_sources: impl Fn() -> Result<(), AppError>,
        write: impl FnOnce(&Path, &mut BufWriter<File>) -> Result<T, AppError>,
    ) -> Result<T, AppError> {
        job.check_cancelled()?;
        recheck_destination(self.path, self.store, self.allow_overwrite, &self.approved)?;
        verify_sources()?;
        publish(
            self.path,
            job,
            self.approved,
            || {
                let mode = validate_destination(self.path, self.store, self.allow_overwrite)?;
                verify_sources()?;
                Ok(mode)
            },
            write,
        )
    }
}

pub(crate) fn write_atomically<T>(
    destination: &Path,
    job: &JobContext,
    validate: impl Fn() -> Result<PublishMode, AppError>,
    write: impl FnOnce(&Path, &mut BufWriter<File>) -> Result<T, AppError>,
) -> Result<T, AppError> {
    job.check_cancelled()?;
    let approved = validate()?;
    publish(destination, job, approved, validate, write)
}

/// All intermediate files live in one sibling directory, removed on error,
/// cancellation, or success. The destination changes only after flush/sync.
fn publish<T>(
    destination: &Path,
    job: &JobContext,
    approved: PublishMode,
    validate: impl FnOnce() -> Result<PublishMode, AppError>,
    write: impl FnOnce(&Path, &mut BufWriter<File>) -> Result<T, AppError>,
) -> Result<T, AppError> {
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).context("failed to create output directory")?;
    if destination.file_name().is_none() {
        return Err(AppError::InvalidInput(
            "Output destination has no file name.".into(),
        ));
    }
    let directory = parent.join(format!(".trivium-export-{}", uuid::Uuid::new_v4()));
    crate::storage::create_private_dir(&directory).context("failed to create output workspace")?;
    let workspace = Workspace(directory);
    let (file, pending) = tempfile::NamedTempFile::new_in(&workspace.0)
        .context("failed to create output file")?
        .into_parts();
    let mut writer = BufWriter::new(file);
    let result = write(&workspace.0, &mut writer)?;
    writer.flush().context("failed to flush output")?;
    writer
        .get_ref()
        .sync_all()
        .context("failed to sync output")?;
    drop(writer);
    #[cfg(feature = "test-support")]
    invoke_after_write_hook(destination);
    job.check_cancelled()?;
    // Revalidate aliases after a potentially long write, then enforce consent
    // in the publication itself. A newly created output must never overwrite
    // another writer that arrived after the final existence check.
    if validate()? != approved {
        return Err(super::destination::output_changed());
    }
    job.check_cancelled()?;
    match approved {
        PublishMode::Replace(_) => pending
            .persist(destination)
            .context("failed to finalize output")?,
        PublishMode::CreateNew => {
            pending.persist_noclobber(destination).map_err(|failure| {
                if failure.error.kind() == std::io::ErrorKind::AlreadyExists {
                    AppError::OverwriteRequired(format!(
                        "Overwrite confirmation required: {}",
                        destination.display()
                    ))
                } else {
                    AppError::from(
                        anyhow::Error::new(failure.error).context("failed to finalize output"),
                    )
                }
            })?;
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancelled_export_preserves_existing_output_and_removes_pending_files() {
        use crate::jobs::{cancel_operation_request, queue_job_with_request, JobKind};

        let directory = tempfile::tempdir().unwrap();
        let store = crate::store::ProjectsStore::new(directory.path().into()).unwrap();
        let destination = directory.path().join("evidence.csv");
        fs::write(&destination, b"existing evidence").unwrap();
        let request_id = uuid::Uuid::new_v4().to_string();
        let guard =
            queue_job_with_request(JobKind::Export, None, Some(request_id.clone())).unwrap();
        let job = JobContext::with_job(guard, None);

        let result = write_atomically(
            &destination,
            &job,
            || validate_destination(&destination, &store, true),
            |_, writer| {
                writer
                    .write_all(b"partial replacement")
                    .context("write CSV")?;
                assert_eq!(cancel_operation_request(&request_id), 1);
                Ok(())
            },
        );
        assert_eq!(result.unwrap_err().to_string(), "Cancelled.");
        assert_eq!(fs::read(&destination).unwrap(), b"existing evidence");
        assert!(!fs::read_dir(directory.path()).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".trivium-export-")));
    }

    #[cfg(unix)]
    #[test]
    fn export_workspace_and_published_evidence_are_private() {
        use std::os::unix::fs::PermissionsExt;

        let directory = tempfile::tempdir().unwrap();
        let store = crate::store::ProjectsStore::new(directory.path().into()).unwrap();
        let destination = directory.path().join("evidence.csv");
        for overwrite in [false, true] {
            write_atomically(
                &destination,
                &JobContext::none(),
                || validate_destination(&destination, &store, overwrite),
                |workspace, writer| {
                    assert_eq!(
                        fs::metadata(workspace).unwrap().permissions().mode() & 0o077,
                        0
                    );
                    writer.write_all(b"evidence").context("write CSV")?;
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                fs::metadata(&destination).unwrap().permissions().mode() & 0o077,
                0
            );
        }
    }
    #[test]
    fn overwrite_consent_does_not_cover_an_edit_during_export() {
        let directory = tempfile::tempdir().unwrap();
        let store = crate::store::ProjectsStore::new(directory.path().into()).unwrap();
        let destination = directory.path().join("existing.csv");
        fs::write(&destination, b"original").unwrap();
        let error = write_atomically(
            &destination,
            &JobContext::none(),
            || validate_destination(&destination, &store, true),
            |_, writer| {
                writer.write_all(b"export").unwrap();
                fs::write(&destination, b"concurrent edit").unwrap();
                Ok(())
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("output changed"));
        assert_eq!(fs::read(&destination).unwrap(), b"concurrent edit");
    }

    #[test]
    fn competing_unapproved_writers_publish_once_and_never_replace_each_other() {
        use std::{
            cell::Cell,
            sync::{Arc, Barrier},
            thread,
        };
        let root =
            std::env::temp_dir().join(format!("trivium-publish-race-{}", uuid::Uuid::new_v4()));
        let store = crate::store::ProjectsStore::new(root.clone()).unwrap();
        let destination = root.join("shared.csv");
        let barrier = Arc::new(Barrier::new(2));
        let writers = (0..2)
            .map(|index| {
                let store = store.clone();
                let destination = destination.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    let checks = Cell::new(0);
                    write_atomically(
                        &destination,
                        &JobContext::none(),
                        || {
                            let mode = validate_destination(&destination, &store, false)?;
                            checks.set(checks.get() + 1);
                            // Both writers have checked the absent destination. The
                            // publication itself must still reject the second one.
                            if checks.get() == 2 {
                                barrier.wait();
                            }
                            Ok(mode)
                        },
                        |_, writer| {
                            writer
                                .write_all(&[b'A' + index])
                                .context("write candidate")?;
                            Ok(())
                        },
                    )
                })
            })
            .collect::<Vec<_>>();
        let results = writers
            .into_iter()
            .map(|writer| writer.join().unwrap())
            .collect::<Vec<_>>();
        let published = fs::read(&destination).unwrap();
        let workspaces = fs::read_dir(&root)
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(".trivium-export-")
            })
            .count();
        fs::remove_dir_all(root).unwrap();
        assert_eq!(
            results.iter().filter(|result| result.is_ok()).count(),
            1,
            "exactly one writer may claim a new output name"
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| result.as_ref().is_err_and(|error| error
                    .to_string()
                    .starts_with("Overwrite confirmation required:")))
                .count(),
            1
        );
        assert!(published == b"A" || published == b"B");
        assert_eq!(workspaces, 0);
    }
    #[test]
    fn destination_created_during_write_requires_confirmation_before_replacement() {
        let directory =
            std::env::temp_dir().join(format!("trivium-revalidate-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        let destination = directory.join("output.csv");
        let store = crate::store::ProjectsStore::new(directory.clone()).unwrap();
        let result = write_atomically(
            &destination,
            &JobContext::none(),
            || validate_destination(&destination, &store, false),
            |workspace, writer| {
                writer.write_all(b"replacement").context("output")?;
                fs::write(workspace.join("run"), b"temporary").context("run")?;
                fs::write(&destination, b"concurrent output")
                    .context("create concurrent output")?;
                Ok(())
            },
        );
        assert!(result
            .unwrap_err()
            .to_string()
            .starts_with("Overwrite confirmation required:"));
        assert_eq!(fs::read(&destination).unwrap(), b"concurrent output");
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);
        fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn cancellation_after_writing_preserves_destination_and_cleans_all_runs() {
        use crate::jobs::{queue_job, request_cancel, JobKind};
        let directory =
            std::env::temp_dir().join(format!("trivium-atomic-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&directory).unwrap();
        let destination = directory.join("saved.csv");
        fs::write(&destination, b"old destination").unwrap();
        let store = crate::store::ProjectsStore::new(directory.join("workspace")).unwrap();
        let guard = queue_job(JobKind::Export, None).unwrap();
        let id = guard.id();
        let job = JobContext::with_job(guard, None);
        let result = write_atomically(
            &destination,
            &job,
            || validate_destination(&destination, &store, true),
            |workspace, writer| {
                fs::write(workspace.join("intermediate-run"), b"temporary").context("run")?;
                writer.write_all(b"replacement").context("output")?;
                assert!(request_cancel(id));
                Ok(())
            },
        );
        assert_eq!(result.unwrap_err().to_string(), "Cancelled.");
        assert_eq!(fs::read(&destination).unwrap(), b"old destination");
        assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);
        fs::remove_dir_all(directory).unwrap();
    }
}
