use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};

use same_file::Handle;
use sha2::{Digest, Sha256};

use crate::{
    error::AppError,
    jobs::JobContext,
    source_file::{open_data_file, open_regular},
    source_identity::SourceStamp,
};

fn source_changed() -> AppError {
    AppError::Conflict("Source file changed during import. Try again.".into())
}

fn preview_changed() -> AppError {
    AppError::InvalidImportSource(
        "Source file changed since the preview. Preview the file again before importing.".into(),
    )
}

pub(super) enum Origin<'a> {
    Selected {
        path: &'a Path,
        preview_token: Option<&'a str>,
    },
    Generated,
}

pub(super) struct SourceSnapshot {
    pub(super) canonical_path: String,
    identity: Handle,
    pub(super) stamp: SourceStamp,
}

pub(super) fn stored_path(path: PathBuf) -> Result<String, AppError> {
    path.into_os_string().into_string().map_err(|_| {
        AppError::InvalidImportSource("The resolved source path is not valid UTF-8. Move the file to a UTF-8 path before importing.".into())
    })
}

impl SourceSnapshot {
    fn capture(path: &Path, origin: &Origin) -> Result<Self, AppError> {
        let open_error = |e: std::io::Error| {
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::InvalidInput
            ) {
                AppError::InvalidInput(format!("Failed to open file: {e}"))
            } else {
                AppError::Message(format!("Failed to open file: {e}"))
            }
        };
        let (path, file) = match origin {
            Origin::Selected { path, .. } => {
                let path = fs::canonicalize(path).map_err(open_error)?;
                let file = open_regular(&path);
                (path, file)
            }
            Origin::Generated => (path.to_path_buf(), open_data_file(path)),
        };
        let canonical_path = stored_path(path)?;
        let identity = file.and_then(Handle::from_file).map_err(open_error)?;
        let stamp = SourceStamp::read(identity.as_file())
            .map_err(|e| AppError::Message(format!("Failed to inspect file metadata: {e}")))?;
        Ok(Self {
            canonical_path,
            identity,
            stamp,
        })
    }

    pub(super) fn verify(&self) -> Result<(), AppError> {
        let current = open_data_file(Path::new(&self.canonical_path))
            .and_then(Handle::from_file)
            .map_err(|_| source_changed())?;
        let current_stamp = SourceStamp::read(current.as_file()).map_err(|_| source_changed())?;
        if current != self.identity || self.stamp != current_stamp {
            return Err(source_changed());
        }
        Ok(())
    }
}

pub(super) struct StagedSource {
    pub(super) path: PathBuf,
    pub(super) snapshot: SourceSnapshot,
    pub(super) sha256: String,
    pub(super) size: u64,
}

/// Hash the exact bytes used for import, copying only external sources.
pub(super) fn stage(
    path: PathBuf,
    origin: Origin<'_>,
    job: &JobContext,
) -> Result<StagedSource, AppError> {
    job.check_cancelled()?;
    let snapshot = SourceSnapshot::capture(&path, &origin)?;
    let (mut output, expected, progress) = match origin {
        Origin::Selected { preview_token, .. } => {
            let expected = preview_token
                .map(|token| {
                    snapshot
                        .stamp
                        .expected_digest(token)
                        .ok_or_else(preview_changed)
                })
                .transpose()?;
            let file = File::create_new(&path).map_err(|e| {
                AppError::Message(format!("Failed to create temporary import file: {}", e))
            })?;
            (Some(file), expected, "Copying source")
        }
        Origin::Generated => (None, None, "Checking result"),
    };
    let mut input = snapshot.identity.as_file();
    let mut hasher = Sha256::new();
    let mut preview_hash = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    let mut size = 0u64;
    loop {
        job.check_cancelled()?;
        let read = input
            .read(&mut buffer)
            .map_err(|e| AppError::Message(format!("Failed to read file: {}", e)))?;
        if read == 0 {
            break;
        }
        if read as u64 > snapshot.stamp.len - size {
            return Err(source_changed());
        }
        if let Some(output) = &mut output {
            output.write_all(&buffer[..read]).map_err(|e| {
                AppError::Message(format!("Failed to write temporary import file: {}", e))
            })?;
        }
        hasher.update(&buffer[..read]);
        if expected.is_some() {
            crate::source_identity::update_content_hash(
                &mut preview_hash,
                snapshot.stamp.len,
                size,
                &buffer[..read],
            );
        }
        size += read as u64;
        job.report_progress(size, Some(snapshot.stamp.len), Some(progress.into()));
    }
    job.check_cancelled()?;

    drop(output);
    snapshot.verify()?;
    if size != snapshot.stamp.len {
        return Err(source_changed());
    }
    if expected.is_some_and(|digest| digest != format!("{:x}", preview_hash.finalize())) {
        return Err(preview_changed());
    }

    Ok(StagedSource {
        path,
        snapshot,
        sha256: format!("{:x}", hasher.finalize()),
        size,
    })
}
