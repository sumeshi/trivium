//! Lightweight source identity for binding an import to a previewed file.
//! It uses file metadata/identity and a bounded prefix rather than reading
//! the whole source again during preview.
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    time::UNIX_EPOCH,
};

use sha2::{Digest, Sha256};

const SAMPLE_BYTES: usize = 64 * 1024;

/// Hash the opened source's identity, size, modification/change metadata,
/// and leading bytes. The caller owns the file cursor; it is reset to the
/// beginning before returning or failing.
pub(crate) fn fingerprint(file: &File) -> io::Result<String> {
    let metadata = file.metadata()?;
    let mut reader = file.try_clone()?;
    reader.seek(SeekFrom::Start(0))?;
    let mut sample = vec![0u8; SAMPLE_BYTES];
    let mut read_bytes = 0;
    while read_bytes < sample.len() {
        match reader.read(&mut sample[read_bytes..]) {
            Ok(0) => break,
            Ok(count) => read_bytes += count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    reader.seek(SeekFrom::Start(0))?;

    let mut hash = Sha256::new();
    hash.update(b"trivium-source-identity-v1");
    hash.update(metadata.len().to_le_bytes());
    match metadata.modified() {
        Ok(time) => {
            hash.update([1]);
            match time.duration_since(UNIX_EPOCH) {
                Ok(duration) => {
                    hash.update(duration.as_secs().to_le_bytes());
                    hash.update(duration.subsec_nanos().to_le_bytes());
                }
                Err(error) => {
                    let duration = error.duration();
                    hash.update([2]);
                    hash.update(duration.as_secs().to_le_bytes());
                    hash.update(duration.subsec_nanos().to_le_bytes());
                }
            }
        }
        Err(_) => hash.update([0]),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        hash.update(metadata.dev().to_le_bytes());
        hash.update(metadata.ino().to_le_bytes());
        hash.update(metadata.mtime().to_le_bytes());
        hash.update(metadata.mtime_nsec().to_le_bytes());
        hash.update(metadata.ctime().to_le_bytes());
        hash.update(metadata.ctime_nsec().to_le_bytes());
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        hash.update(metadata.volume_serial_number().unwrap_or(0).to_le_bytes());
        hash.update(metadata.file_index().unwrap_or(0).to_le_bytes());
        hash.update(metadata.last_write_time().to_le_bytes());
        hash.update(metadata.creation_time().to_le_bytes());
        hash.update(metadata.file_size().to_le_bytes());
    }
    hash.update((read_bytes as u64).to_le_bytes());
    hash.update(&sample[..read_bytes]);
    Ok(format!("{:x}", hash.finalize()))
}
