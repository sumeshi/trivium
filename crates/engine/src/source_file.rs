//! Open existing files without accepting devices or pipes.
use std::{
    fs::{self, File, OpenOptions},
    io,
    path::Path,
};

/// User-selected files may be reached through links.
pub fn open_regular(path: &Path) -> io::Result<File> {
    open_file(path, Kind::Selected)
}

pub(crate) fn open_data_file(path: &Path) -> io::Result<File> {
    open_file(path, Kind::Data)
}

// Exclusive locking on NFS requires a writable handle. Never create a missing lease.
pub(crate) fn open_lease(path: &Path) -> io::Result<File> {
    open_file(path, Kind::Lease)
}

enum Kind {
    Selected,
    Data,
    Lease,
}

fn open_file(path: &Path, kind: Kind) -> io::Result<File> {
    let managed = !matches!(kind, Kind::Selected);
    let (metadata, message) = if managed {
        (
            fs::symlink_metadata(path)?,
            "Project data must be an ordinary file.",
        )
    } else {
        (fs::metadata(path)?, "Selected path is not a regular file.")
    };
    // Avoid opening known devices, then check the actual handle in case of replacement.
    if !metadata.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    }
    let mut options = OpenOptions::new();
    options.read(true).write(matches!(kind, Kind::Lease));
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | if managed { libc::O_NOFOLLOW } else { 0 });
    }
    #[cfg(windows)]
    if managed {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, message));
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    #[test]
    fn regular_files_are_read_only_and_directories_are_rejected() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source.csv");
        fs::write(&path, b"value\nexact\n").unwrap();
        let mut file = open_regular(&path).unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"value\nexact\n");
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(
            open_regular(root.path()).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[cfg(unix)]
    #[test]
    fn fifo_and_devices_are_rejected_without_opening_them_and_regular_symlinks_work() {
        use std::{os::unix::fs::symlink, process::Command};
        let root = tempfile::tempdir().unwrap();
        let fifo = root.path().join("pipe.csv");
        assert!(Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success());
        assert_eq!(
            open_regular(&fifo).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            open_regular(Path::new("/dev/zero")).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let path = root.path().join("source.csv");
        let alias = root.path().join("alias.csv");
        fs::write(&path, b"value\nexact\n").unwrap();
        symlink(&path, &alias).unwrap();
        let mut bytes = Vec::new();
        open_regular(&alias)
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, b"value\nexact\n");
    }
}
