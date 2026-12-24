//! Open input files without accepting devices or pipes.
use std::{
    fs::{self, File, OpenOptions},
    io,
    path::Path,
};

/// User-selected files may be reached through links.
pub fn open_regular(path: &Path) -> io::Result<File> {
    open_file(path, false)
}

pub(crate) fn open_data_file(path: &Path) -> io::Result<File> {
    open_file(path, true)
}

fn open_file(path: &Path, managed: bool) -> io::Result<File> {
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
    options.read(true);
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
    struct Fixture(std::path::PathBuf);
    impl Fixture {
        fn new() -> Self {
            let path = std::env::temp_dir()
                .join(format!("trivium-regular-source-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn regular_files_are_read_only_and_directories_are_rejected() {
        let root = Fixture::new();
        let path = root.0.join("source.csv");
        fs::write(&path, b"value\nexact\n").unwrap();
        let mut file = open_regular(&path).unwrap();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"value\nexact\n");
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(
            open_regular(&root.0).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }

    #[cfg(unix)]
    #[test]
    fn fifo_and_devices_are_rejected_without_opening_them_and_regular_symlinks_work() {
        use std::{os::unix::fs::symlink, process::Command};
        let root = Fixture::new();
        let fifo = root.0.join("pipe.csv");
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
        let path = root.0.join("source.csv");
        let alias = root.0.join("alias.csv");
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
