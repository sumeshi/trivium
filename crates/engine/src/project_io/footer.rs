use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use anyhow::{ensure, Result};
use parking_lot::Mutex;
use polars::prelude::{ArrowField, ArrowSchema};
use polars_buffer::Buffer;
use polars_parquet::parquet::{
    metadata::{ColumnDescriptor, FileMetadata, RowGroupMetadata},
    read::{deserialize_metadata, read_metadata},
    FOOTER_SIZE, HEADER_SIZE, PARQUET_MAGIC,
};
use polars_parquet::read::infer_schema;

use super::PROJECT_ID_KEY;

const MAX_ENTRIES: usize = 128;
const MAX_CACHE_BYTES: usize = 64 * 1024 * 1024;
const MAX_FOOTER_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct ProjectFooter {
    pub project_ids: Vec<Option<String>>,
    pub num_rows: usize,
    pub schema: Arc<[String]>,
    pub fields: ArrowSchema,
}

fn decode(metadata: &FileMetadata) -> Result<Arc<ProjectFooter>> {
    Ok(Arc::new(ProjectFooter {
        fields: infer_schema(metadata)?,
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
    }))
}

type Groups = Arc<[Arc<RowGroupMetadata>]>;

fn row_groups(metadata: FileMetadata) -> Groups {
    metadata.row_groups.into_iter().map(Arc::new).collect()
}

#[derive(Clone)]
pub(super) struct Entry {
    pub header: Arc<ProjectFooter>,
    bytes: Buffer<u8>,
    groups: Option<Groups>,
    weight: usize,
}

impl Entry {
    fn new(metadata: FileMetadata) -> Result<Self> {
        let header = decode(&metadata)?;
        let bytes = metadata.footer_buf.clone();
        let groups = row_groups(metadata);
        let weight = Self::header_weight(&header, &bytes)
            + 2 * groups
                .iter()
                .map(|group| size_of::<RowGroupMetadata>() + size_of_val(group.parquet_columns()))
                .sum::<usize>();
        Ok(Self {
            bytes,
            header,
            groups: Some(groups),
            weight,
        })
    }

    // Allow for names, lookup tables and allocation overhead alongside the decoded structures.
    fn header_weight(header: &ProjectFooter, bytes: &[u8]) -> usize {
        2 * (bytes.len()
            + header.schema.len()
                * (size_of::<ColumnDescriptor>() + size_of::<ArrowField>() + size_of::<String>()))
    }

    pub fn groups(self) -> Result<Groups> {
        match self.groups {
            Some(groups) => Ok(groups),
            None => Ok(row_groups(deserialize_metadata(self.bytes)?)),
        }
    }
}

// A restored file can have the same path, size and modification time. Cache
// only the decode, and always compare the current footer against SQLite.
static CACHE: Mutex<Vec<Entry>> = Mutex::new(Vec::new());

pub(super) fn read(file: &mut (impl Read + Seek)) -> Result<Arc<ProjectFooter>> {
    Ok(load(file)?.header)
}

pub(super) fn load(file: &mut (impl Read + Seek)) -> Result<Entry> {
    let end = file.seek(SeekFrom::End(-(FOOTER_SIZE as i64)))?;
    let mut trailer = [0; FOOTER_SIZE as usize];
    file.read_exact(&mut trailer)?;
    ensure!(trailer[4..] == PARQUET_MAGIC, "Invalid Parquet trailer");
    let len = u32::from_le_bytes(trailer[..4].try_into().unwrap()) as u64;
    ensure!(end >= len + HEADER_SIZE, "Invalid Parquet footer length");
    if len + FOOTER_SIZE > MAX_FOOTER_BYTES as u64 {
        return Entry::new(read_metadata(file)?);
    }
    file.seek(SeekFrom::Start(end - len))?;
    let mut bytes = vec![0; (len + FOOTER_SIZE) as usize];
    file.read_exact(&mut bytes)?;
    ensure!(bytes[len as usize..] == trailer, "Parquet footer changed");
    cached_decode(Buffer::from_vec(bytes), &CACHE, MAX_CACHE_BYTES)
}

fn cached_decode(bytes: Buffer<u8>, entries: &Mutex<Vec<Entry>>, budget: usize) -> Result<Entry> {
    {
        let mut cache = entries.lock();
        if let Some(index) = cache.iter().position(|entry| entry.bytes == bytes) {
            let hit = cache.remove(index);
            cache.push(hit.clone());
            return Ok(hit);
        }
    }

    let decoded = Entry::new(deserialize_metadata(bytes)?)?;
    let mut entry = decoded.clone();
    // A wide file can have more row-group metadata than the entire cache.
    // Keep its header for project checks without pinning all column chunks.
    if entry.weight > budget {
        entry.groups = None;
        entry.weight = Entry::header_weight(&entry.header, &entry.bytes);
    }
    if entry.weight <= budget {
        let mut cache = entries.lock();
        cache.retain(|other| other.bytes != entry.bytes);
        let mut used: usize = cache.iter().map(|other| other.weight).sum();
        while cache.len() >= MAX_ENTRIES || used + entry.weight > budget {
            used -= cache.remove(0).weight;
        }
        cache.push(entry);
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        models::ColumnMeta,
        project_io::{BatchDataWriter, ProjectLayout},
    };
    use polars::prelude::{df, ParquetCompression, ParquetWriter, StatisticsOptions};
    use std::fs::File;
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
    fn decoded_groups_count_toward_the_budget_without_limiting_reads() -> Result<()> {
        let bytes = |name: &str| -> Result<_> {
            let mut data = std::io::Cursor::new(Vec::new());
            ParquetWriter::new(&mut data).finish(&mut df!(name => [1_i64])?)?;
            Ok(read_metadata(&mut data)?.footer_buf)
        };
        let cache = Mutex::new(Vec::new());
        let a = bytes("a")?;
        let first = cached_decode(a.clone(), &cache, a.len())?;
        assert!(cache.lock().is_empty());
        let budget = Entry::header_weight(&first.header, &a);
        cached_decode(a.clone(), &cache, budget)?;
        let hit = cached_decode(a, &cache, budget)?;
        assert!(hit.groups.is_none());
        assert_eq!(hit.groups()?[0].num_rows(), 1);
        let second = cached_decode(bytes("b")?, &cache, budget)?;
        assert_eq!(cache.lock().len(), 1);
        assert!(Arc::ptr_eq(&second.header, &cache.lock()[0].header));
        Ok(())
    }

    #[test]
    fn identical_footers_never_share_data_pages() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().join("data.parquet");
        let mut previous = None;
        for value in [17_i64, 42, 17] {
            let mut frame = df!("value" => [value])?;
            ParquetWriter::new(File::create(&path)?)
                .with_statistics(StatisticsOptions::empty())
                .with_compression(ParquetCompression::Uncompressed)
                .finish(&mut frame)?;
            let current = load(&mut File::open(&path)?)?.groups()?;
            if let Some(previous) = previous.replace(current.clone()) {
                assert!(Arc::ptr_eq(&current, &previous));
            }
            let page = crate::project_io::read_page_dataframe(&path, &["value".into()], 0, 1)?;
            assert_eq!(page.column("value")?.i64()?.get(0), Some(value));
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
            BatchDataWriter::create(&path, &[column], id, ProjectLayout::Csv)?.finish()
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
