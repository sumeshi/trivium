//! Require explicit overwrite consent and protect managed storage and original evidence files.
use crate::{error::AppError, source_identity::SourceStamp, store::ProjectsStore};
use anyhow::Context;
use std::{
    collections::HashSet,
    fs, io,
    path::{Component, Path, PathBuf},
};

/// The validator is the single source of overwrite authorization for the
/// final filesystem operation; a preceding existence check is not a lock.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum PublishMode {
    CreateNew,
    Replace(SourceStamp),
}

fn normalize(path: &Path) -> PathBuf {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                result.pop();
            }
            other => result.push(other.as_os_str()),
        }
    }
    result
}

/// Resolve an existing ancestor even if the destination's directory does not
/// exist yet. Canonicalization follows existing symlinks before folding `..`.
fn canonical_path(path: &Path) -> io::Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut ancestor = absolute.as_path();
    let mut suffix = Vec::new();
    loop {
        match fs::canonicalize(ancestor) {
            Ok(mut resolved) => {
                for component in suffix.iter().rev() {
                    resolved.push(component);
                }
                return Ok(normalize(&resolved));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let component = ancestor
            .components()
            .next_back()
            .ok_or_else(|| io::Error::other("Cannot resolve output path"))?;
        suffix.push(component.as_os_str().to_os_string());
        ancestor = ancestor
            .parent()
            .ok_or_else(|| io::Error::other("Cannot resolve output parent"))?;
    }
}

/// Existing outputs require explicit consent. Application storage and
/// original evidence files remain protected even when consent is given.
/// Re-run immediately before replacement to catch a newly created destination.
pub(crate) fn validate_destination(
    destination: &Path,
    store: &ProjectsStore,
    allow_overwrite: bool,
) -> Result<PublishMode, AppError> {
    let current = existing_output(destination, store)?;
    publish_mode(destination, store, allow_overwrite, current)
}

/// Recheck the path and file after row processing. Both approval and final
/// publication also scan original evidence and managed files for aliases.
pub(super) fn recheck_destination(
    destination: &Path,
    store: &ProjectsStore,
    allow_overwrite: bool,
    approved: &PublishMode,
) -> Result<(), AppError> {
    checked_paths(destination, store)?;
    let current = selected_stamp(destination).map_err(|_| output_changed())?;
    if publish_mode(destination, store, allow_overwrite, current)? != *approved {
        return Err(output_changed());
    }
    Ok(())
}

fn publish_mode(
    destination: &Path,
    store: &ProjectsStore,
    allow_overwrite: bool,
    current: Option<SourceStamp>,
) -> Result<PublishMode, AppError> {
    if let Some(selection) = &store.selected_output {
        selection.check(destination, &current)?;
    }
    let Some(stamp) = current else {
        return Ok(PublishMode::CreateNew);
    };
    if !allow_overwrite {
        return Err(AppError::OverwriteRequired(format!(
            "Overwrite confirmation required: {}",
            destination.display()
        )));
    }
    Ok(PublishMode::Replace(stamp))
}

/// Managed case and configuration trees are not export directories. Desktop
/// preference paths are configured explicitly or detected from the desktop
/// workspace layout; an ordinary CLI store's parent stays usable.
fn checked_paths(
    output: &Path,
    store: &ProjectsStore,
) -> Result<(PathBuf, Vec<PathBuf>), AppError> {
    let (mut directories, files) = store.managed_output_paths();
    let destination_path = canonical_path(output).context("failed to resolve output path")?;
    for directory in &directories {
        let path = canonical_path(directory).context("failed to resolve managed storage")?;
        if matches_managed_path(&destination_path, &path, true) {
            return Err(managed_error());
        }
    }
    for file in &files {
        let path = canonical_path(file).context("failed to resolve managed setting")?;
        if matches_managed_path(&destination_path, &path, false) {
            return Err(managed_error());
        }
    }
    directories.extend(files);
    Ok((destination_path, directories))
}

fn existing_output(output: &Path, store: &ProjectsStore) -> Result<Option<SourceStamp>, AppError> {
    let (destination_path, mut pending) = checked_paths(output, store)?;
    let destination = match regular_file_identity(output) {
        Ok(identity) => identity,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
            return Err(AppError::InvalidInput(
                "Choose a regular file as the output destination.".into(),
            ));
        }
        Err(error) => {
            return Err(anyhow::Error::new(error)
                .context("failed to inspect output identity")
                .into())
        }
    };
    if destination_path.to_str().is_none() {
        return Err(AppError::InvalidInput(
            "Cannot verify an existing file outside a UTF-8 path. Choose a new file or move the source to a UTF-8 path and reimport it.".into(),
        ));
    }
    let stamp = output_stamp(&destination).context("failed to inspect output revision")?;
    if matches_original_source(store, &destination_path, &destination, &stamp.evidence_id())
        .map_err(|error| {
            AppError::InvalidInput(format!(
                "Cannot verify the original evidence files. Retry or choose a new file name. {error}"
            ))
        })?
    {
        return Err(source_evidence_error());
    }
    let mut visited = HashSet::new();
    while let Some(path) = pending.pop() {
        // Managed storage is protected by identity, not by following links into
        // unrelated trees. Symlink entries themselves are not regular files.
        let metadata = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(anyhow::Error::new(error)
                    .context("failed to inspect managed output guard")
                    .into())
            }
        };
        if metadata.is_dir() {
            if !visited
                .insert(fs::canonicalize(&path).context("failed to resolve managed directory")?)
            {
                continue;
            }
            for entry in fs::read_dir(&path).context("failed to inspect managed directory")? {
                pending.push(entry.context("failed to inspect managed entry")?.path());
            }
        } else if metadata.is_file()
            && same_regular_file(&path, &metadata, &destination)
                .context("failed to inspect managed file identity")?
        {
            return Err(managed_error());
        }
    }
    // A long scan can outlive the selected file or a concurrent edit.
    if selected_stamp(output)
        .map_err(|_| output_changed())?
        .as_ref()
        != Some(&stamp)
    {
        return Err(output_changed());
    }
    Ok(Some(stamp))
}

// A partial scan can never authorize replacing an existing file.
fn matches_original_source(
    store: &ProjectsStore,
    path: &Path,
    destination: &RegularFile,
    evidence_id: &str,
) -> anyhow::Result<bool> {
    for entry in fs::read_dir(store.checked_projects_root()?)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let Some((source, identity)) = crate::storage::read_project_source(&entry.path())
            .with_context(|| {
                format!(
                    "Could not read project {}.",
                    entry.file_name().to_string_lossy()
                )
            })?
        else {
            continue;
        };
        let source = Path::new(&source);
        if identity.as_deref() == Some(evidence_id) || matches_managed_path(path, source, false) {
            return Ok(true);
        }
        // A moved source's old path can now be a directory or have a file as an ancestor.
        let metadata = match fs::metadata(source) {
            Ok(metadata) => metadata,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                continue
            }
            Err(error) => return Err(error.into()),
        };
        if metadata.is_file() && same_regular_file(source, &metadata, destination)? {
            return Ok(true);
        }
    }
    Ok(false)
}

// Closing any descriptor for a SQLite file can release this process's POSIX locks.
// Never open candidates on Unix, including hard links outside managed storage.
#[cfg(unix)]
type RegularFile = fs::Metadata;
#[cfg(not(unix))]
type RegularFile = same_file::Handle;

fn regular_file_identity(path: &Path) -> io::Result<RegularFile> {
    let metadata = fs::metadata(path)?;
    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Not a regular file",
        ));
    }
    #[cfg(unix)]
    return Ok(metadata);
    #[cfg(not(unix))]
    same_file::Handle::from_path(path)
}

fn same_regular_file(
    _path: &Path,
    _file: &fs::Metadata,
    destination: &RegularFile,
) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(_file.dev() == destination.dev() && _file.ino() == destination.ino())
    }
    #[cfg(not(unix))]
    match same_file::Handle::from_path(_path) {
        Ok(file) => Ok(&file == destination),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn output_stamp(file: &RegularFile) -> io::Result<SourceStamp> {
    #[cfg(unix)]
    return SourceStamp::from_metadata(file);
    #[cfg(not(unix))]
    SourceStamp::read(file.as_file())
}

fn selected_stamp(path: &Path) -> io::Result<Option<SourceStamp>> {
    match regular_file_identity(path) {
        Ok(file) => output_stamp(&file).map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(any(unix, windows))]
use crate::source_identity::FileIdentity as SelectionIdentity;

#[cfg(not(any(unix, windows)))]
type SelectionIdentity = same_file::Handle;

/// The directory and file approved by the native Save dialog.
#[derive(Debug)]
pub struct SelectedOutput {
    path: PathBuf,
    directory: SelectionIdentity,
    file: Option<SourceStamp>,
}

impl SelectedOutput {
    pub fn capture(path: &Path) -> io::Result<Self> {
        let directory = Self::directory(path)?;
        let file = selected_stamp(path)?;
        Ok(Self {
            path: path.to_owned(),
            directory,
            file,
        })
    }

    fn directory(path: &Path) -> io::Result<SelectionIdentity> {
        let parent = path
            .parent()
            .filter(|_| path.is_absolute() && path.file_name().is_some())
            .ok_or_else(|| io::Error::other("Choose an absolute output file path."))?;
        #[cfg(unix)]
        let directory = {
            let directory = fs::metadata(parent)?;
            if !directory.is_dir() {
                return Err(io::Error::other("Choose an output directory."));
            }
            SelectionIdentity::from_metadata(&directory)
        };
        #[cfg(windows)]
        let directory = SelectionIdentity::from_handle(same_file::Handle::from_path(parent)?)?;
        #[cfg(not(any(unix, windows)))]
        let directory = same_file::Handle::from_path(parent)?;
        Ok(directory)
    }

    fn check(&self, path: &Path, file: &Option<SourceStamp>) -> Result<(), AppError> {
        if self.path != path
            || self.file != *file
            || self.directory != Self::directory(path).map_err(|_| output_changed())?
        {
            return Err(output_changed());
        }
        Ok(())
    }
}

pub(super) fn output_changed() -> AppError {
    AppError::InvalidInput("The selected output changed. Choose its destination again.".into())
}

fn matches_managed_path(destination: &Path, managed: &Path, directory: bool) -> bool {
    #[cfg(windows)]
    {
        let destination: Vec<_> = destination.components().collect();
        let managed: Vec<_> = managed.components().collect();
        (directory || destination.len() == managed.len())
            && destination.len() >= managed.len()
            && destination.iter().zip(managed).all(|(left, right)| {
                left.as_os_str()
                    .to_string_lossy()
                    .eq_ignore_ascii_case(&right.as_os_str().to_string_lossy())
            })
    }
    #[cfg(not(windows))]
    {
        if directory {
            destination.starts_with(managed)
        } else {
            destination == managed
        }
    }
}

fn source_evidence_error() -> AppError {
    AppError::InvalidInput(
        "Choose a different file name: the destination is an original evidence file.".into(),
    )
}

fn managed_error() -> AppError {
    AppError::InvalidInput(
        "Choose a different file name: the destination is managed case storage.".into(),
    )
}

#[cfg(test)]
mod tests;
