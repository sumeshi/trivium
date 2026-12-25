//! File identity for output approvals, import previews and cached results.

use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use sha2::{digest::Output, Digest, Sha256};

use crate::{error::AppError, jobs::JobContext, ops::import_preview::MAX_PREVIEW_BYTES};

/// Capture identity without keeping a handle open while a dialog is visible.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileIdentity {
    volume: u64,
    index: u64,
    created: Option<SystemTime>,
}

impl FileIdentity {
    fn update_hash(&self, hash: &mut Sha256) {
        hash.update(self.volume.to_le_bytes());
        hash.update(self.index.to_le_bytes());
        hash_optional_time(hash, self.created);
    }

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

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SourceStamp {
    pub len: u64,
    identity: FileIdentity,
    modified: SystemTime,
    digest: Output<Sha256>,
}

impl SourceStamp {
    pub fn read(file: &File) -> io::Result<Self> {
        Self::from_metadata(
            &file.metadata()?,
            #[cfg(windows)]
            file,
        )
    }

    pub(crate) fn from_metadata(
        meta: &fs::Metadata,
        #[cfg(windows)] file: &File,
    ) -> io::Result<Self> {
        let mut hash = Sha256::new();
        hash.update(meta.len().to_le_bytes());
        let modified = meta.modified()?;
        hash.update(nanos(modified).to_le_bytes());
        #[cfg(unix)]
        let id = {
            use std::os::unix::fs::MetadataExt;
            hash.update(meta.ctime().to_le_bytes());
            hash.update(meta.ctime_nsec().to_le_bytes());
            FileIdentity::from_metadata(meta)
        };
        #[cfg(windows)]
        let id = FileIdentity::from_file(file)?;
        id.update_hash(&mut hash);
        #[cfg(windows)]
        hash.update(windows_change_time(file)?.to_le_bytes());
        Ok(Self {
            len: meta.len(),
            identity: id,
            modified,
            digest: hash.finalize(),
        })
    }

    /// A rename changes ctime. Where birth time is absent, include size and
    /// mtime to avoid mistaking a recycled file number for the original.
    pub(crate) fn evidence_id(&self) -> String {
        let mut hash = Sha256::new();
        self.identity.update_hash(&mut hash);
        if self.identity.created.is_none() {
            hash.update(self.len.to_le_bytes());
            hash.update(nanos(self.modified).to_le_bytes());
        }
        format!("{:x}", hash.finalize())
    }

    fn token(&self, content: Sha256) -> String {
        format!("{:x}.{:x}", self.digest, content.finalize())
    }

    /// Reject stale metadata before copying potentially large sources.
    pub fn expected_digest<'a>(&self, token: &'a str) -> Option<&'a str> {
        let (stamp, content) = token.split_once('.')?;
        (stamp == format!("{:x}", self.digest)
            && content.len() == 64
            && content.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then_some(content)
    }
}

pub(crate) fn revision(path: &Path) -> io::Result<[u8; 32]> {
    #[cfg(windows)]
    let stamp = SourceStamp::read(&crate::source_file::open_regular(path)?)?;
    #[cfg(not(windows))]
    let stamp = SourceStamp::from_metadata(&fs::metadata(path)?)?;
    Ok(stamp.digest.into())
}

/// Keep the identity of the handle whose Parquet footer was checked against SQLite.
/// Workspace copies can share a project ID, so cache keys also include the path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DataRevision {
    pub path: Box<Path>,
    pub identity: [u8; 32],
}

impl DataRevision {
    pub fn read(path: &Path, file: &File) -> io::Result<Self> {
        Ok(Self {
            path: path.into(),
            identity: SourceStamp::read(file)?.digest.into(),
        })
    }

    pub fn verify(&self) -> Result<(), AppError> {
        if revision(&self.path).map_err(anyhow::Error::from)? != self.identity {
            return Err(AppError::Conflict(
                "The source data changed. Try again.".into(),
            ));
        }
        Ok(())
    }
}

// Cover the entire preview even when a four-byte BOM precedes it.
const FINGERPRINT_WINDOW: u64 = MAX_PREVIEW_BYTES as u64 + 4;

fn content_windows(len: u64) -> impl Iterator<Item = (u64, u64)> {
    let last = len.saturating_sub(FINGERPRINT_WINDOW);
    let mut end = 0;
    [0, last / 2, last].into_iter().filter_map(move |start| {
        let offset = start.max(end);
        end = (start + FINGERPRINT_WINDOW).min(len);
        (offset < end).then_some((offset, end))
    })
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

fn preview_changed() -> AppError {
    AppError::InvalidImportSource(
        "Source file changed while previewing. Preview the file again.".into(),
    )
}

fn preview_error(error: io::Error) -> AppError {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        return preview_changed();
    }
    AppError::Message(format!("Failed to read preview source: {error}"))
}

fn read_windows(
    mut source: impl Read + Seek,
    len: u64,
    job: &JobContext,
) -> Result<(Vec<u8>, Sha256), AppError> {
    let mut prefix = Vec::with_capacity(len.min(FINGERPRINT_WINDOW) as usize);
    let mut hash = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    for (start, end) in content_windows(len) {
        source.seek(SeekFrom::Start(start)).map_err(preview_error)?;
        let mut remaining = (end - start) as usize;
        while remaining > 0 {
            job.check_cancelled()?;
            let count = remaining.min(buffer.len());
            let bytes = &mut buffer[..count];
            source.read_exact(bytes).map_err(preview_error)?;
            if start == 0 {
                prefix.extend_from_slice(bytes);
            }
            hash.update(bytes);
            remaining -= count;
        }
    }
    Ok((prefix, hash))
}

/// Hash the same prefix the preview decodes and recheck the selected path.
pub(crate) fn read_preview(
    file: &mut File,
    path: &Path,
    job: &JobContext,
) -> Result<(Vec<u8>, u64, String), AppError> {
    let stamp = SourceStamp::read(file).map_err(preview_error)?;
    let (prefix, hash) = read_windows(file, stamp.len, job)?;
    if revision(path).map_err(preview_error)? != <[u8; 32]>::from(stamp.digest) {
        return Err(preview_changed());
    }
    Ok((prefix, stamp.len, stamp.token(hash)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn preview_digest_detects_edits_in_each_window_without_metadata() {
        let len = 5 * MAX_PREVIEW_BYTES;
        let mut bytes = vec![b'a'; len];
        let digest = |bytes: &[u8]| {
            read_windows(Cursor::new(bytes), len as u64, &JobContext::none())
                .unwrap()
                .1
                .finalize()
        };
        let baseline = digest(&bytes);
        for offset in [MAX_PREVIEW_BYTES + 3, len / 2, len - 2] {
            bytes[offset] = b'b';
            assert_ne!(digest(&bytes), baseline, "edit at {offset}");
            bytes[offset] = b'a';
        }
    }

    #[test]
    fn preview_and_staged_bytes_agree_for_short_overlapping_and_disjoint_windows() {
        for len in [
            0,
            9,
            MAX_PREVIEW_BYTES + 4,
            2 * MAX_PREVIEW_BYTES,
            5 * MAX_PREVIEW_BYTES + 17,
        ] {
            let bytes: Vec<u8> = (0..len).map(|index| (index % 251) as u8).collect();
            let (prefix, read) =
                read_windows(Cursor::new(&bytes), len as u64, &JobContext::none()).unwrap();
            assert_eq!(prefix, bytes[..len.min(MAX_PREVIEW_BYTES + 4)]);
            let mut streamed = Sha256::new();
            for (index, chunk) in bytes.chunks(65537).enumerate() {
                update_content_hash(&mut streamed, len as u64, (index * 65537) as u64, chunk);
            }
            assert_eq!(streamed.finalize(), read.finalize());
        }
    }

    #[test]
    fn a_truncated_sample_does_not_issue_a_token() {
        assert!(matches!(
            read_windows(Cursor::new(b"ab"), 3, &JobContext::none()),
            Err(AppError::InvalidImportSource(_))
        ));
    }
}
