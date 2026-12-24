//! Require explicit overwrite consent and protect managed storage and original evidence files.
use crate::{error::AppError, store::ProjectsStore};
use anyhow::Context;
use std::{
    collections::HashSet,
    fs, io,
    path::{Component, Path, PathBuf},
};

/// The validator is the single source of overwrite authorization for the
/// final filesystem operation; a preceding existence check is not a lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PublishMode {
    CreateNew,
    Replace,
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
    let allow_overwrite = match &store.selected_output {
        Some(selection) => selection.check(destination)? && allow_overwrite,
        None => allow_overwrite,
    };
    if !existing_output(destination, store)? {
        return Ok(PublishMode::CreateNew);
    }
    if !allow_overwrite {
        return Err(AppError::OverwriteRequired(format!(
            "Overwrite confirmation required: {}",
            destination.display()
        )));
    }
    Ok(PublishMode::Replace)
}

/// Managed case and configuration trees are not export directories. Desktop
/// preference paths are configured explicitly or detected from the desktop
/// workspace layout; an ordinary CLI store's parent stays usable.
fn existing_output(destination: &Path, store: &ProjectsStore) -> Result<bool, AppError> {
    let (directories, files) = store.managed_output_paths();
    let destination_path = canonical_path(destination).context("failed to resolve output path")?;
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
    let destination = match regular_file_identity(destination) {
        Ok(identity) => identity,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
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
    if matches_original_source(store, &destination_path, &destination).map_err(|error| {
        AppError::InvalidInput(format!(
            "Cannot verify the original evidence files. Retry or choose a new file name. {error}"
        ))
    })? {
        return Err(source_evidence_error());
    }
    let mut pending = directories;
    pending.extend(files);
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
            && same_file_if_present(&path, &destination)
                .context("failed to inspect managed file identity")?
        {
            return Err(managed_error());
        }
    }
    Ok(true)
}

// A partial scan can never authorize replacing an existing file.
fn matches_original_source(
    store: &ProjectsStore,
    path: &Path,
    destination: &same_file::Handle,
) -> anyhow::Result<bool> {
    for entry in fs::read_dir(store.checked_projects_root()?)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let Some(source) =
            crate::storage::read_project_source(&entry.path()).with_context(|| {
                format!(
                    "Could not read project {}.",
                    entry.file_name().to_string_lossy()
                )
            })?
        else {
            continue;
        };
        let source = Path::new(&source);
        if matches_managed_path(path, source, false) || same_file_if_present(source, destination)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn same_file_if_present(path: &Path, destination: &same_file::Handle) -> io::Result<bool> {
    match regular_file_identity(path) {
        Ok(handle) => Ok(&handle == destination),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

// Use the nonblocking regular-file open on Unix before testing hard-link identity.
// A selected pipe (or a managed entry replaced by one) must not stall an export.
fn regular_file_identity(path: &Path) -> io::Result<same_file::Handle> {
    #[cfg(unix)]
    {
        same_file::Handle::from_file(crate::source_file::open_regular(path)?)
    }
    #[cfg(not(unix))]
    {
        if !fs::metadata(path)?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Not a regular file",
            ));
        }
        same_file::Handle::from_path(path)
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
    file: Option<SelectionIdentity>,
}

impl SelectedOutput {
    pub fn capture(path: &Path) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|_| path.is_absolute() && path.file_name().is_some())
            .ok_or_else(|| io::Error::other("Choose an absolute output file path."))?;
        #[cfg(unix)]
        let directory = {
            use std::os::unix::fs::OpenOptionsExt;
            let directory = fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NONBLOCK)
                .open(parent)?;
            SelectionIdentity::from_metadata(&directory.metadata()?)
        };
        #[cfg(windows)]
        let directory = SelectionIdentity::from_handle(same_file::Handle::from_path(parent)?)?;
        #[cfg(not(any(unix, windows)))]
        let directory = same_file::Handle::from_path(parent)?;
        #[cfg(unix)]
        let file = match crate::source_file::open_regular(path) {
            Ok(file) => Some(SelectionIdentity::from_metadata(&file.metadata()?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        #[cfg(not(unix))]
        let file = match regular_file_identity(path) {
            Ok(file) => Some(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        #[cfg(windows)]
        let file = file.map(SelectionIdentity::from_handle).transpose()?;
        Ok(Self {
            path: path.to_owned(),
            directory,
            file,
        })
    }

    fn check(&self, path: &Path) -> Result<bool, AppError> {
        let current = Self::capture(path).map_err(|_| {
            AppError::InvalidInput(
                "The selected output changed. Choose its destination again.".into(),
            )
        })?;
        if self.path != current.path
            || self.directory != current.directory
            || self.file != current.file
        {
            return Err(AppError::InvalidInput(
                "The selected output changed. Choose its destination again.".into(),
            ));
        }
        Ok(self.file.is_some())
    }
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
