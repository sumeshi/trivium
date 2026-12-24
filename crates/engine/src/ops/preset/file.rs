//! Presets are small settings files, not another path for reading whole logs.
use std::{
    io::{Read, Write},
    path::Path,
};

use anyhow::Context;
use serde::Serialize;

use crate::{error::AppError, export::limited::write_limited, source_file::open_regular};

const MAX_PRESET_BYTES: usize = 32 * 1024 * 1024;

const LIMIT_MESSAGE: &str = "Preset file exceeds the 32 MiB size limit.";

pub(super) fn read(path: &Path) -> Result<Vec<u8>, AppError> {
    let file =
        open_regular(path).with_context(|| format!("failed to read preset {}", path.display()))?;
    if file.metadata().context("failed to inspect preset")?.len() > MAX_PRESET_BYTES as u64 {
        return Err(AppError::Message(LIMIT_MESSAGE.into()));
    }
    read_limited(file)
}

fn read_limited(reader: impl Read) -> Result<Vec<u8>, AppError> {
    let mut data = Vec::new();
    // A file can grow after metadata is checked. Do not read it all first.
    reader
        .take(MAX_PRESET_BYTES as u64 + 1)
        .read_to_end(&mut data)
        .context("failed to read preset")?;
    if data.len() > MAX_PRESET_BYTES {
        return Err(AppError::Message(LIMIT_MESSAGE.into()));
    }
    Ok(data)
}

pub(super) fn write(value: &impl Serialize, output: &mut impl Write) -> Result<(), AppError> {
    write_limited(
        output,
        MAX_PRESET_BYTES as u64,
        || anyhow::Error::new(AppError::InvalidInput(LIMIT_MESSAGE.into())),
        |writer| serde_json::to_writer_pretty(writer, value).context("failed to write preset"),
    )
    .map_err(AppError::from)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn a_growing_source_is_read_only_until_one_byte_beyond_the_limit() {
        let mut remaining = io::repeat(b' ').take(MAX_PRESET_BYTES as u64 + 50);
        assert!(read_limited(&mut remaining)
            .unwrap_err()
            .to_string()
            .contains("32 MiB"));
        assert_eq!(remaining.limit(), 49);
    }
}
