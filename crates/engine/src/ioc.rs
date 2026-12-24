use std::io::{Cursor, Read, Write};
use std::path::Path;

use anyhow::{bail, Context, Result};
use csv::{ReaderBuilder, WriterBuilder};

use crate::error::AppError;
use crate::export::limited::write_limited;
use crate::flags::normalize_flag_value;
use crate::import::csv::{PhysicalPositions, QuoteCheckedReader};
use crate::models::{CellKind, ExpectedIocs, IocCellMatch, IocEntry, IocLoadError};
use crate::search::trim_search_text;
use crate::storage::setting_revision;

pub const MAX_IOC_CELL_VALUE_BYTES: usize = 64 * 1024;
const MAX_IOC_CSV_BYTES: u64 = 4 * 1024 * 1024;
const IOC_SIZE_MESSAGE: &str = "IOC CSV must be 4 MiB or smaller.";
const MAX_IOC_RULES: usize = 10_000;
const IOC_CSV_HEADERS: [&str; 6] = ["flag", "tag", "query", "column", "value", "kind"];

pub(crate) fn read_ioc_rules(project_dir: &Path) -> Result<(Vec<IocEntry>, Option<IocLoadError>)> {
    let Some(data) = crate::storage::load_setting_bytes(project_dir, "iocs")? else {
        return Ok((Vec::new(), None));
    };
    Ok(match serde_json::from_slice(&data) {
        Ok(rules) => (rules, None),
        Err(_) => (
            Vec::new(),
            Some(IocLoadError {
                message: "Saved IOC rules are invalid. Import or save new rules to replace them."
                    .into(),
                revision: setting_revision(Some(&data)),
            }),
        ),
    })
}

pub fn load_ioc_entries(project_dir: &Path) -> Result<Vec<IocEntry>> {
    let (entries, error) = read_ioc_rules(project_dir)?;
    if let Some(error) = error {
        bail!(error.message);
    }
    Ok(entries)
}

pub fn save_ioc_entries(
    project_dir: &Path,
    entries: &[IocEntry],
    expected: ExpectedIocs,
) -> Result<(), AppError> {
    // Validate the entire replacement before writing any project setting.
    // Clone one definition at a time, never the entire unbounded input slice.
    let entries = prepare_ioc_iter(entries.iter().cloned(), |_, _| Ok(()))?;
    save_prepared_ioc_entries(project_dir, &entries, &expected)
}

pub(crate) fn save_prepared_ioc_entries(
    project_dir: &Path,
    entries: &[IocEntry],
    expected: &ExpectedIocs,
) -> Result<(), AppError> {
    check_ioc_rule_count(entries.len())?;
    let data = serde_json::to_vec(entries).context("failed to serialize ioc entries")?;
    let saved = crate::storage::save_setting_bytes_checked(project_dir, "iocs", &data, |old| {
        Ok(match expected {
            ExpectedIocs::Unreadable(revision) => {
                old.is_some() && setting_revision(old) == *revision
            }
            ExpectedIocs::Rules(baseline) => match old {
                None => baseline.is_empty() || entries.is_empty(),
                Some(bytes) => serde_json::from_slice::<Vec<IocEntry>>(bytes)
                    .is_ok_and(|current| current == *baseline || current == entries),
            },
        })
    })?;
    if !saved {
        return Err(AppError::InvalidIocRules(
            "IOC rules changed. Reload the project to see the latest rules.".into(),
        ));
    }
    Ok(())
}

/// Reads portable CSV definitions. Cell columns here are source names/pointers;
/// `ops::iocs::import_iocs` resolves them to project IDs before saving them.
pub fn read_ioc_csv(path: &Path) -> Result<Vec<IocEntry>> {
    let source = crate::source_file::open_regular(path)
        .with_context(|| format!("failed to open IOC CSV {:?}", path))?;
    check_ioc_csv_size(
        source
            .metadata()
            .context("failed to inspect IOC CSV")?
            .len(),
    )?;
    // Bound actual reads too: a regular file can grow after the metadata check.
    // Parse only this bounded snapshot, including headers and quoted fields.
    let positions = PhysicalPositions::default();
    let source = QuoteCheckedReader::new(
        Cursor::new(read_ioc_csv_bytes(source)?),
        b',',
        None,
        positions.clone(),
    );
    let mut reader = ReaderBuilder::new().has_headers(true).from_reader(source);
    let headers = reader
        .headers()
        .map_err(|error| anyhow::anyhow!("IOC CSV header: {}", positions.error(&error)))?;
    validate_ioc_csv_headers(headers)?;
    if let Some(error) = positions.record(headers.position())?.quote_error() {
        bail!("IOC CSV header: {error}");
    }
    let mut entries = Vec::new();
    for record in reader.into_records() {
        let record = record.map_err(|error| {
            anyhow::anyhow!("Failed to read IOC CSV record: {}", positions.error(&error))
        })?;
        let start = positions.record(record.position())?;
        if let Some(error) = start.quote_error() {
            bail!("IOC CSV: {error}");
        }
        let flag_value = record.get(0).unwrap_or("");
        let flag = flag_value.to_string();
        let tag = record.get(1).unwrap_or("").to_string();
        let query = record.get(2).unwrap_or("").to_string();
        let column = record.get(3).unwrap_or("");
        let value = record.get(4).unwrap_or("");
        let kind = record
            .get(5)
            .filter(|s| !s.is_empty())
            .map(|name| {
                CellKind::parse(name)
                    .with_context(|| format!("IOC CSV: invalid cell type {name:?}."))
            })
            .transpose()?;
        let cell = if kind.is_none()
            && column.is_empty()
            && value.is_empty()
            && !trim_search_text(&query).is_empty()
        {
            None
        } else {
            Some(IocCellMatch {
                kind,
                column: column.into(),
                value: value.into(),
            })
        };
        match prepare_ioc_entry(
            IocEntry {
                flag,
                tag,
                query,
                cell,
                pending_apply: false,
            },
            "IOC CSV",
        ) {
            Ok(Some(entry)) => push_ioc_entry(&mut entries, entry)?,
            Ok(None) => {}
            Err(error) => {
                let detail = error.to_string();
                bail!(
                    "IOC CSV line {}: {}",
                    start.line,
                    detail.strip_prefix("IOC CSV: ").unwrap_or(&detail)
                );
            }
        }
    }
    Ok(entries)
}

fn check_ioc_csv_size(bytes: u64) -> Result<()> {
    if bytes > MAX_IOC_CSV_BYTES {
        bail!(IOC_SIZE_MESSAGE);
    }
    Ok(())
}

fn read_ioc_csv_bytes(source: impl Read) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    source
        .take(MAX_IOC_CSV_BYTES + 1)
        .read_to_end(&mut bytes)
        .context("failed to read IOC CSV")?;
    check_ioc_csv_size(bytes.len() as u64)?;
    Ok(bytes)
}

fn check_ioc_rule_count(count: usize) -> Result<()> {
    if count > MAX_IOC_RULES {
        bail!("IOC definitions support at most 10000 rules.");
    }
    Ok(())
}

fn push_ioc_entry(entries: &mut Vec<IocEntry>, entry: IocEntry) -> Result<()> {
    check_ioc_rule_count(entries.len() + 1)?;
    entries.push(entry);
    Ok(())
}

pub(crate) fn write_ioc_csv_to_writer(
    entries: &[IocEntry],
    mut writer: impl Write,
) -> Result<(), AppError> {
    write_limited(
        &mut writer,
        MAX_IOC_CSV_BYTES,
        || AppError::InvalidIocRules(IOC_SIZE_MESSAGE.into()),
        |output| {
            let mut writer = WriterBuilder::new().has_headers(true).from_writer(output);
            let width = if entries
                .iter()
                .any(|entry| entry.cell.as_ref().and_then(|cell| cell.kind).is_some())
            {
                6
            } else {
                5
            };
            writer
                .write_record(&IOC_CSV_HEADERS[..width])
                .context("failed to write IOC CSV header")
                .map_err(AppError::from)?;
            for entry in entries {
                let record = [
                    entry.flag.as_str(),
                    entry.tag.as_str(),
                    entry.query.as_str(),
                    entry.cell.as_ref().map_or("", |cell| cell.column.as_str()),
                    entry.cell.as_ref().map_or("", |cell| cell.value.as_str()),
                    entry
                        .cell
                        .as_ref()
                        .and_then(|cell| cell.kind)
                        .map_or("", CellKind::as_str),
                ];
                writer
                    .write_record(&record[..width])
                    .context("failed to write IOC CSV row")
                    .map_err(AppError::from)?;
            }
            writer
                .flush()
                .context("failed to flush IOC CSV writer")
                .map_err(AppError::from)
        },
    )
}

fn validate_ioc_flag(value: &str, location: &str) -> Result<String> {
    let flag = normalize_flag_value(value);
    if flag.is_empty() {
        bail!("{location}: invalid IOC flag {value:?}. Expected safe, suspicious, or critical.");
    }
    Ok(flag)
}

fn validate_ioc_query(query: &str, location: &str) -> Result<()> {
    crate::search::validate_search_query(query)
        .map_err(|error| anyhow::anyhow!("{location}: {error}"))
}

pub fn prepare_ioc_entries(entries: Vec<IocEntry>) -> Result<Vec<IocEntry>> {
    prepare_ioc_entries_checked(entries, |_, _| Ok(()))
}

pub(crate) fn prepare_ioc_entries_checked(
    entries: Vec<IocEntry>,
    check: impl FnMut(usize, &mut IocEntry) -> Result<()>,
) -> Result<Vec<IocEntry>> {
    prepare_ioc_iter(entries, check)
}

fn prepare_ioc_iter(
    entries: impl IntoIterator<Item = IocEntry>,
    mut check: impl FnMut(usize, &mut IocEntry) -> Result<()>,
) -> Result<Vec<IocEntry>> {
    let mut prepared = Vec::new();
    for (index, entry) in entries.into_iter().enumerate() {
        if let Some(mut entry) = prepare_ioc_entry(entry, &format!("IOC rule {}", index + 1))? {
            check(index + 1, &mut entry)?;
            push_ioc_entry(&mut prepared, entry)?;
        }
    }
    Ok(prepared)
}

fn prepare_ioc_entry(entry: IocEntry, location: &str) -> Result<Option<IocEntry>> {
    let flag = validate_ioc_flag(&entry.flag, location)?;
    let query = trim_search_text(&entry.query).to_owned();
    if let Some(cell) = &entry.cell {
        if !query.is_empty() {
            bail!("{location}: choose a query or a literal cell match, not both.");
        }
        if cell.column.trim().is_empty() {
            bail!("{location}: a literal cell match requires a nonempty column.");
        }
        if matches!(cell.kind, Some(CellKind::Missing | CellKind::Null)) {
            bail!("{location}: a literal cell match requires a present value.");
        }
        if cell.value.len() > MAX_IOC_CELL_VALUE_BYTES {
            bail!("{location}: literal cell value exceeds the 64 KiB limit.");
        }
        if let Some(kind) = cell.kind {
            if kind != CellKind::String
                && crate::value_utils::json_kind::literal_kind(&cell.value) != Some(kind)
            {
                bail!(
                    "{location}: cell value does not match type {}.",
                    kind.as_str()
                );
            }
        }
    } else if query.is_empty() {
        return Ok(None);
    } else {
        validate_ioc_query(&query, location)?;
    }
    Ok(Some(IocEntry {
        flag,
        tag: trim_search_text(&entry.tag).into(),
        query,
        cell: entry.cell,
        pending_apply: entry.pending_apply,
    }))
}

fn validate_ioc_csv_headers(headers: &csv::StringRecord) -> Result<()> {
    if !matches!(headers.len(), 5 | 6) {
        bail!("IOC CSV header: expected flag,tag,query,column,value with optional kind.");
    }
    for (index, (actual, expected)) in headers.iter().zip(IOC_CSV_HEADERS).enumerate() {
        if actual != expected {
            bail!("IOC CSV header: column {} must be {expected:?}.", index + 1);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    struct CountReads<'a, R> {
        source: R,
        bytes: &'a mut u64,
    }

    impl<R: Read> Read for CountReads<'_, R> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let count = self.source.read(buffer)?;
            *self.bytes += count as u64;
            Ok(count)
        }
    }

    #[test]
    fn a_file_that_grows_after_metadata_cannot_exceed_the_read_budget() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("growing.csv");
        std::fs::write(
            &path,
            b"flag,tag,query,column,value\nsafe,review,needle,,\n",
        )
        .unwrap();
        let source = crate::source_file::open_regular(&path).unwrap();
        check_ioc_csv_size(source.metadata().unwrap().len()).unwrap();

        // Grow the already-open regular file after its successful stat, before
        // the byte read. No timing-dependent writer thread is needed.
        let mut append = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        io::copy(
            &mut io::repeat(b'\n').take(MAX_IOC_CSV_BYTES + 8192),
            &mut append,
        )
        .unwrap();
        drop(append);
        let size = std::fs::metadata(&path).unwrap().len();

        let mut bytes_read = 0;
        let result = read_ioc_csv_bytes(CountReads {
            source,
            bytes: &mut bytes_read,
        });
        let error = match result {
            Err(error) => error,
            Ok(bytes) => panic!("expected byte-limit rejection, read {} bytes", bytes.len()),
        };
        assert!(error.to_string().contains("4 MiB"), "{error}");
        assert_eq!(bytes_read, MAX_IOC_CSV_BYTES + 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), size);
    }
}
