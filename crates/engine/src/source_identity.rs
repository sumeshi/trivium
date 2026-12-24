//! File identity for output approvals, import previews and cached results.

use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use sha2::{Digest, Sha256};

/// Capture identity without keeping a handle open while a dialog is visible.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    volume: u64,
    index: u64,
    created: Option<SystemTime>,
}

impl FileIdentity {
    #[cfg(unix)]
    pub(crate) fn from_metadata(meta: &fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            volume: meta.dev(),
            index: meta.ino(),
            created: meta.created().ok(),
        }
    }

    #[cfg(windows)]
    pub(crate) fn from_file(file: &File) -> io::Result<Self> {
        let info = winapi_util::file::information(file)?;
        if info.file_index() == 0 {
            return Err(io::Error::other("Cannot verify the identity of the file."));
        }
        Ok(Self {
            volume: info.volume_serial_number(),
            index: info.file_index(),
            created: file.metadata()?.created().ok(),
        })
    }

    #[cfg(windows)]
    pub(crate) fn from_handle(handle: same_file::Handle) -> io::Result<Self> {
        Self::from_file(handle.as_file())
    }
}

#[cfg(windows)]
fn windows_change_time(file: &File) -> io::Result<i64> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        FileBasicInfo, GetFileInformationByHandleEx, FILE_BASIC_INFO,
    };

    let mut info = FILE_BASIC_INFO::default();
    let result = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileBasicInfo,
            std::ptr::from_mut(&mut info).cast(),
            std::mem::size_of::<FILE_BASIC_INFO>() as u32,
        )
    };
    if result == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(info.ChangeTime)
}

fn nanos(time: SystemTime) -> i128 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(before) => -(before.duration().as_nanos() as i128),
    }
}

fn identity(meta: &fs::Metadata, #[cfg(windows)] file: &File) -> io::Result<Sha256> {
    let mut hash = Sha256::new();
    hash.update(meta.len().to_le_bytes());
    hash.update(nanos(meta.modified()?).to_le_bytes());
    #[cfg(unix)]
    let id = {
        use std::os::unix::fs::MetadataExt;
        hash.update(meta.ctime().to_le_bytes());
        hash.update(meta.ctime_nsec().to_le_bytes());
        FileIdentity::from_metadata(meta)
    };
    #[cfg(windows)]
    let id = FileIdentity::from_file(file)?;
    #[cfg(any(unix, windows))]
    {
        hash.update(id.volume.to_le_bytes());
        hash.update(id.index.to_le_bytes());
        hash.update(id.created.map(nanos).unwrap_or_default().to_le_bytes());
    }
    #[cfg(windows)]
    hash.update(windows_change_time(file)?.to_le_bytes());
    Ok(hash)
}

pub(crate) fn revision(path: &Path) -> io::Result<[u8; 32]> {
    #[cfg(windows)]
    let hash = {
        let file = crate::source_file::open_regular(path)?;
        identity(&file.metadata()?, &file)?
    };
    #[cfg(not(windows))]
    let hash = identity(&fs::metadata(path)?)?;
    Ok(hash.finalize().into())
}

/// Bind the token to the preview bytes (including a possible BOM) and sample
/// the middle and tail without a full scan on every import option change.
pub(crate) fn fingerprint(mut file: &File) -> io::Result<String> {
    const WINDOW: u64 = crate::ops::import_preview::MAX_PREVIEW_BYTES as u64 + 4;
    let metadata = file.metadata()?;
    let mut hash = identity(
        &metadata,
        #[cfg(windows)]
        file,
    )?;
    let last = metadata.len().saturating_sub(WINDOW);
    let mut end = 0;
    for start in [0, last / 2, last] {
        let offset = start.max(end);
        end = (start + WINDOW).min(metadata.len());
        if offset < end {
            file.seek(SeekFrom::Start(offset))?;
            io::copy(&mut file.take(end - offset), &mut hash)?;
        }
    }
    file.rewind()?;
    Ok(format!("{:x}", hash.finalize()))
}
