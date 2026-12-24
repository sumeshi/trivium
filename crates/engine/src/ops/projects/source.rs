use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Path, PathBuf},
};

use same_file::Handle;
use sha2::{Digest, Sha256};

use crate::{error::AppError, jobs::JobContext, source_file::open_regular};

fn source_changed() -> AppError {
    AppError::Conflict("Source file changed during import. Try again.".into())
}

fn preview_changed() -> AppError {
    AppError::InvalidImportSource(
        "Source file changed since the preview. Preview the file again before importing.".into(),
    )
}

pub(super) struct SourceSnapshot {
    pub(super) canonical_path: PathBuf,
    identity: Handle,
    metadata: fs::Metadata,
    stamp: [u8; 32],
}

fn open_source(path: &Path) -> std::io::Result<Handle> {
    Handle::from_file(open_regular(path)?)
}

impl SourceSnapshot {
    fn capture(path: &Path) -> Result<Self, AppError> {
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
        let canonical_path = fs::canonicalize(path).map_err(open_error)?;
        let identity = open_source(&canonical_path).map_err(open_error)?;
        let metadata = identity
            .as_file()
            .metadata()
            .map_err(|e| AppError::Message(format!("Failed to read file metadata: {e}")))?;
        let stamp = crate::source_identity::metadata_stamp(identity.as_file(), &metadata)
            .map_err(|e| AppError::Message(format!("Failed to inspect file metadata: {e}")))?;
        Ok(Self {
            canonical_path,
            identity,
            metadata,
            stamp,
        })
    }

    pub(super) fn verify(&self) -> Result<(), AppError> {
        let current = open_source(&self.canonical_path).map_err(|_| source_changed())?;
        let after = current.as_file().metadata().map_err(|_| source_changed())?;
        let current_stamp = crate::source_identity::metadata_stamp(current.as_file(), &after)
            .map_err(|_| source_changed())?;
        if current != self.identity
            || self.metadata.len() != after.len()
            || self.stamp != current_stamp
        {
            return Err(source_changed());
        }
        Ok(())
    }
}

pub(super) struct CopiedSource {
    pub(super) path: PathBuf,
    pub(super) snapshot: SourceSnapshot,
    pub(super) sha256: String,
    pub(super) size: u64,
}

/// Hash the same bytes that the parser will read from staging.
pub(super) fn copy(
    source: &Path,
    staging: &Path,
    job: &JobContext,
    preview_token: Option<&str>,
) -> Result<CopiedSource, AppError> {
    job.check_cancelled()?;
    let snapshot = SourceSnapshot::capture(source)?;
    let mut input = snapshot.identity.as_file();
    let destination = staging.join("source");
    let mut output = File::create_new(&destination)
        .map_err(|e| AppError::Message(format!("Failed to create temporary import file: {}", e)))?;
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
        output.write_all(&buffer[..read]).map_err(|e| {
            AppError::Message(format!("Failed to write temporary import file: {}", e))
        })?;
        hasher.update(&buffer[..read]);
        crate::source_identity::update_content_hash(
            &mut preview_hash,
            snapshot.metadata.len(),
            size,
            &buffer[..read],
        );
        size += read as u64;
        job.report_progress(
            size,
            Some(snapshot.metadata.len()),
            Some("Copying source".into()),
        );
    }
    job.check_cancelled()?;
    drop(output);

    snapshot.verify()?;
    if size != snapshot.metadata.len() {
        return Err(source_changed());
    }
    if let Some(expected) = preview_token {
        let actual = crate::source_identity::fingerprint_token(&snapshot.stamp, preview_hash);
        if actual != expected {
            return Err(preview_changed());
        }
    }

    Ok(CopiedSource {
        path: destination,
        snapshot,
        sha256: format!("{:x}", hasher.finalize()),
        size,
    })
}
