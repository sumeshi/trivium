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

fn hash_optional_time(hash: &mut Sha256, time: Option<SystemTime>) {
    match time {
        Some(time) => {
            hash.update([1]);
            hash.update(nanos(time).to_le_bytes());
        }
        None => hash.update([0]),
    }
}

fn identity(meta: &fs::Metadata, #[cfg(windows)] file: &File) -> io::Result<Sha256> {
    let mut hash = Sha256::new();
    hash.update(b"trivium-file-identity-v2");
    hash.update(meta.len().to_le_bytes());
    hash_optional_time(&mut hash, meta.modified().ok());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        hash.update(meta.ctime().to_le_bytes());
        hash.update(meta.ctime_nsec().to_le_bytes());
    }
    #[cfg(unix)]
    let id = FileIdentity::from_metadata(meta);
    #[cfg(windows)]
    let id = FileIdentity::from_file(file)?;
    #[cfg(any(unix, windows))]
    {
        hash.update(id.volume.to_le_bytes());
        hash.update(id.index.to_le_bytes());
        hash_optional_time(&mut hash, id.created);
    }
    #[cfg(windows)]
    {
        // FAT/exFAT and some network shares report no change time. Keep that
        // distinct from a real value so identity comparisons remain stable on
        // those filesystems while metadata-only revisions stay fail-closed.
        let change = windows_change_time(file)?;
        if change == 0 {
            hash.update(b"change-time-missing");
        } else {
            hash.update(b"change-time");
            hash.update(change.to_le_bytes());
        }
    }
    Ok(hash)
}

/// Hash filesystem metadata, including Windows change time when available.
pub(crate) fn metadata_stamp(_file: &File, meta: &fs::Metadata) -> io::Result<[u8; 32]> {
    let hash = identity(
        meta,
        #[cfg(windows)]
        _file,
    )?;
    Ok(hash.finalize().into())
}

pub(crate) fn revision(path: &Path) -> io::Result<[u8; 32]> {
    #[cfg(windows)]
    let hash = {
        let file = crate::source_file::open_regular(path)?;
        let metadata = file.metadata()?;
        metadata_stamp(&file, &metadata)?
    };
    #[cfg(not(windows))]
    let hash = {
        let metadata = fs::metadata(path)?;
        identity(&metadata)?.finalize().into()
    };
    Ok(hash)
}

const FINGERPRINT_WINDOW: u64 = crate::ops::import_preview::MAX_PREVIEW_BYTES as u64 + 4;
const FINGERPRINT_DOMAIN: &[u8] = b"trivium-source-fingerprint-v1\0";

fn content_windows(len: u64) -> Vec<(u64, u64)> {
    let last = len.saturating_sub(FINGERPRINT_WINDOW);
    let mut ranges = Vec::with_capacity(3);
    let mut end = 0;
    for start in [0, last / 2, last] {
        let offset = start.max(end);
        end = (start + FINGERPRINT_WINDOW).min(len);
        if offset < end {
            ranges.push((offset, end));
        }
    }
    ranges
}

/// Feed one sequential chunk of the source into the bounded fingerprint.
/// Passing the exact bytes written to staging binds the import token to the
/// copied snapshot rather than a separate pre-copy read of the source.
pub(crate) fn update_content_hash(hash: &mut Sha256, len: u64, offset: u64, bytes: &[u8]) {
    let chunk_end = offset.saturating_add(bytes.len() as u64);
    for (start, end) in content_windows(len) {
        let overlap_start = start.max(offset);
        let overlap_end = end.min(chunk_end);
        if overlap_start < overlap_end {
            let from = (overlap_start - offset) as usize;
            let to = (overlap_end - offset) as usize;
            hash.update(&bytes[from..to]);
        }
    }
}

fn hash_content_windows(mut source: impl Read + Seek, len: u64) -> io::Result<Sha256> {
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    for (start, end) in content_windows(len) {
        source.seek(SeekFrom::Start(start))?;
        let mut remaining = end - start;
        while remaining > 0 {
            let limit = remaining.min(buffer.len() as u64) as usize;
            match source.read(&mut buffer[..limit]) {
                Ok(0) => break,
                Ok(count) => {
                    hash.update(&buffer[..count]);
                    remaining -= count as u64;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        }
    }
    Ok(hash)
}

pub(crate) fn fingerprint_token(metadata_stamp: &[u8; 32], content_hash: Sha256) -> String {
    let mut hash = Sha256::new();
    hash.update(FINGERPRINT_DOMAIN);
    hash.update(metadata_stamp);
    hash.update(content_hash.finalize());
    format!("{:x}", hash.finalize())
}

/// Bind the token to filesystem metadata and the preview sample windows
/// without a full scan on every import option change.
pub(crate) fn fingerprint(mut file: &File) -> io::Result<String> {
    let metadata = file.metadata()?;
    let stamp = metadata_stamp(file, &metadata)?;
    let content = hash_content_windows(&mut file, metadata.len())?;
    file.rewind()?;
    Ok(fingerprint_token(&stamp, content))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn content_digest_detects_edits_outside_a_64_kib_sample_without_metadata() {
        let len = 5 * crate::ops::import_preview::MAX_PREVIEW_BYTES;
        let mut bytes = vec![b'a'; len];
        let baseline = hash_content_windows(Cursor::new(&bytes), len as u64).unwrap();
        let baseline: [u8; 32] = baseline.finalize().into();

        let mut first_window = bytes.clone();
        first_window[crate::ops::import_preview::MAX_PREVIEW_BYTES - 1] = b'b';
        let first: [u8; 32] = hash_content_windows(Cursor::new(first_window), len as u64)
            .unwrap()
            .finalize()
            .into();
        assert_ne!(first, baseline, "edit between 64 KiB and the sample window");

        for offset in [len / 2, len - 2] {
            bytes[offset] = b'b';
            let edited: [u8; 32] = hash_content_windows(Cursor::new(&bytes), len as u64)
                .unwrap()
                .finalize()
                .into();
            assert_ne!(edited, baseline, "edit at {offset}");
            bytes[offset] = b'a';
        }
    }

    #[test]
    fn streaming_hash_matches_window_read_hash_byte_for_byte() {
        let len = 5 * crate::ops::import_preview::MAX_PREVIEW_BYTES + 17;
        let bytes: Vec<u8> = (0..len).map(|index| (index % 251) as u8).collect();
        let mut streamed = Sha256::new();
        for (index, chunk) in bytes.chunks(64 * 1024).enumerate() {
            update_content_hash(&mut streamed, len as u64, (index * 64 * 1024) as u64, chunk);
        }
        let read: [u8; 32] = hash_content_windows(Cursor::new(&bytes), len as u64)
            .unwrap()
            .finalize()
            .into();
        let streamed: [u8; 32] = streamed.finalize().into();
        assert_eq!(streamed, read);
    }
}
