use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use anyhow::{ensure, Result};
use parking_lot::Mutex;
use polars_buffer::Buffer;
use polars_parquet::parquet::{
    metadata::FileMetadata, read::deserialize_metadata, FOOTER_SIZE, HEADER_SIZE, PARQUET_MAGIC,
};

use super::PROJECT_ID_KEY;

const MAX_ENTRIES: usize = 128;
const MAX_FOOTER_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct ProjectFooter {
    pub project_ids: Vec<Option<String>>,
    pub num_rows: usize,
    pub schema: Arc<[String]>,
}

fn summary(metadata: FileMetadata) -> Arc<ProjectFooter> {
    Arc::new(ProjectFooter {
        project_ids: metadata
            .key_value_metadata
            .iter()
            .flatten()
            .filter(|kv| kv.key == PROJECT_ID_KEY)
            .map(|kv| kv.value.clone())
            .collect(),
        num_rows: metadata.num_rows,
        schema: metadata
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().to_owned())
            .collect(),
    })
}

struct Entry {
    bytes: Buffer<u8>,
    footer: Arc<ProjectFooter>,
}

// A restored file can have the same path, size and modification time. Cache
// only the decode, and always compare the current footer against SQLite.
static CACHE: Mutex<Vec<Entry>> = Mutex::new(Vec::new());

pub(super) fn read(file: &mut File) -> Result<Arc<ProjectFooter>> {
    let end = file.seek(SeekFrom::End(-(FOOTER_SIZE as i64)))?;
    let mut trailer = [0; FOOTER_SIZE as usize];
    file.read_exact(&mut trailer)?;
    ensure!(trailer[4..] == PARQUET_MAGIC, "Invalid Parquet trailer");
    let len = u32::from_le_bytes(trailer[..4].try_into().unwrap()) as u64;
    ensure!(end >= len + HEADER_SIZE, "Invalid Parquet footer length");
    if len + FOOTER_SIZE > MAX_FOOTER_BYTES as u64 {
        return Ok(summary(polars_parquet::read::read_metadata(file)?));
    }
    file.seek(SeekFrom::Start(end - len))?;
    let mut bytes = vec![0; (len + FOOTER_SIZE) as usize];
    file.read_exact(&mut bytes)?;
    ensure!(bytes[len as usize..] == trailer, "Parquet footer changed");
    let bytes = Buffer::from_vec(bytes);
    {
        let mut cache = CACHE.lock();
        if let Some(index) = cache.iter().position(|entry| entry.bytes == bytes) {
            let hit = cache.remove(index);
            let footer = hit.footer.clone();
            cache.push(hit);
            return Ok(footer);
        }
    }

    let footer = summary(deserialize_metadata(bytes.clone())?);
    let mut cache = CACHE.lock();
    cache.retain(|entry| entry.bytes != bytes);
    let mut used: usize = cache.iter().map(|entry| entry.bytes.len()).sum();
    while cache.len() >= MAX_ENTRIES || used + bytes.len() > MAX_FOOTER_BYTES {
        used -= cache.remove(0).bytes.len();
    }
    cache.push(Entry {
        bytes,
        footer: footer.clone(),
    });
    Ok(footer)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{models::ColumnMeta, project_io::BatchDataWriter};
    use uuid::Uuid;

    #[test]
    fn truncated_and_malformed_footers_are_rejected() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("data.parquet");
        for bytes in [
            b"PAR1".as_slice(),
            b"PAR1\xff\xff\xff\xffPAR1",
            b"PAR1\0\0\0\0FAIL",
            b"PAR1\0\0\0\0PAR1",
        ] {
            std::fs::write(&path, bytes)?;
            assert!(read(&mut File::open(&path)?).is_err());
        }
        Ok(())
    }

    #[test]
    fn reuse_requires_identical_footer_bytes_even_when_size_and_mtime_match() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("data.parquet");
        let write = |id, name: &str| {
            let column = ColumnMeta {
                id: name.into(),
                label: name.into(),
                source: name.into(),
                source_position: None,
                source_occurrence: None,
                origin: None,
                alias: None,
                order: 0,
            };
            BatchDataWriter::create(&path, &[column], id, false)?.finish()
        };
        let original = Uuid::new_v4();
        write(original, "a")?;
        let stat = path.metadata()?;
        let first = read(&mut File::open(&path)?)?;
        assert!(Arc::ptr_eq(&first, &read(&mut File::open(&path)?)?));

        for (id, name) in [(Uuid::new_v4(), "a"), (original, "b")] {
            write(id, name)?;
            let mut file = File::options().read(true).write(true).open(&path)?;
            file.set_modified(stat.modified()?)?;
            assert_eq!(file.metadata()?.len(), stat.len());
            assert_eq!(file.metadata()?.modified()?, stat.modified()?);
            let current = read(&mut file)?;
            assert_eq!(current.project_ids, [Some(id.to_string())]);
            assert_eq!(current.schema[0], name);
        }
        Ok(())
    }
}
