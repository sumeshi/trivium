use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, File},
    io::{self, Write},
    path::PathBuf,
};

use anyhow::Context;
use uuid::Uuid;

use crate::{
    error::AppError,
    import::csv::MAX_CSV_COLUMNS,
    jobs::JobContext,
    models::{ColumnMeta, FlagEntry, ProjectMeta, ProjectSummary},
    storage::{save_flags, update_project_meta},
    store::ProjectsStore,
};

use super::projects::{
    create_temporary_project_with_job, delete_project, CreateProjectPayload, ImportColumns,
    ProjectRequest,
};

pub(super) fn check_datetime_formats(
    source: &ProjectMeta,
    expected: &BTreeMap<String, Option<String>>,
) -> Result<(), AppError> {
    for (column, pattern) in expected {
        let id = &source.require_column(column)?.id;
        let current = source.datetime_formats.as_ref().and_then(|f| f.get(id));
        if current != pattern.as_ref() {
            return Err(AppError::Message(
                "Date/time settings changed. Reopen the project and try again.".into(),
            ));
        }
    }
    Ok(())
}

/// The importer retains its own copy of the generated input inside the case.
struct GeneratedWorkspace(PathBuf);

impl Drop for GeneratedWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy)]
pub(super) struct CsvLimit {
    pub bytes: usize,
    pub message: &'static str,
}

pub(super) struct CsvOptions {
    pub byte_limit: Option<CsvLimit>,
    pub max_columns: usize,
    pub quote_style: csv::QuoteStyle,
    pub allow_short_rows: bool,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            byte_limit: None,
            max_columns: MAX_CSV_COLUMNS,
            quote_style: csv::QuoteStyle::Necessary,
            allow_short_rows: false,
        }
    }
}

pub(super) struct GeneratedOutput {
    file: File,
    remaining: Option<usize>,
    limit_exceeded: bool,
}

impl Write for GeneratedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self
            .remaining
            .is_some_and(|remaining| bytes.len() > remaining)
        {
            self.limit_exceeded = true;
            return Err(io::Error::other("result byte limit exceeded"));
        }
        let written = self.file.write(bytes)?;
        if let Some(remaining) = &mut self.remaining {
            *remaining -= written;
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

pub(super) type RowTypes = Option<Vec<Vec<u8>>>;

pub(super) fn open_csv(
    store: &ProjectsStore,
    filename: &str,
    description: String,
    job: &JobContext,
    options: CsvOptions,
    write: impl FnOnce(&mut csv::Writer<&mut GeneratedOutput>) -> Result<RowTypes, AppError>,
) -> Result<ProjectSummary, AppError> {
    open_generated(
        store,
        filename,
        description,
        job,
        options.byte_limit,
        Some(","),
        |output| {
            let mut csv = csv::WriterBuilder::new()
                .quote_style(options.quote_style)
                .flexible(options.allow_short_rows)
                .from_writer(output);
            let json_types = write(&mut csv)?;
            csv.flush().context("failed to flush result CSV")?;
            Ok(ImportColumns::Discover {
                max_columns: options.max_columns,
                allow_short_rows: options.allow_short_rows,
                json_types,
            })
        },
    )
}

pub(super) fn open_jsonl(
    store: &ProjectsStore,
    filename: &str,
    description: String,
    job: &JobContext,
    limit: CsvLimit,
    columns: &[ColumnMeta],
    write: impl FnOnce(&mut GeneratedOutput) -> Result<(), AppError>,
) -> Result<ProjectSummary, AppError> {
    open_generated(
        store,
        filename,
        description,
        job,
        Some(limit),
        None,
        |output| {
            write(output)?;
            Ok(ImportColumns::Json(columns))
        },
    )
}

fn open_generated<'a>(
    store: &ProjectsStore,
    filename: &str,
    description: String,
    job: &JobContext,
    limit: Option<CsvLimit>,
    delimiter: Option<&str>,
    write: impl FnOnce(&mut GeneratedOutput) -> Result<ImportColumns<'a>, AppError>,
) -> Result<ProjectSummary, AppError> {
    job.check_cancelled()?;
    fs::create_dir_all(store.staging_root()).context("failed to create result workspace")?;
    let directory = store
        .staging_root()
        .join(format!("derived-result-{}", uuid::Uuid::new_v4()));
    crate::storage::create_private_dir(&directory).context("failed to create result workspace")?;
    let workspace = GeneratedWorkspace(directory);
    let path = workspace.0.join(filename);
    let file = File::create(&path).context("failed to create result source")?;
    let mut output = GeneratedOutput {
        file,
        remaining: limit.map(|limit| limit.bytes),
        limit_exceeded: false,
    };
    let written = write(&mut output);
    if let Some(limit) = limit.filter(|_| output.limit_exceeded) {
        return Err(AppError::Message(limit.message.into()));
    }
    let columns = written?;
    output.flush().context("failed to flush result source")?;
    drop(output);
    job.check_cancelled()?;
    create_temporary_project_with_job(
        store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().into(),
            description: Some(description),
            delimiter: delimiter.map(str::to_owned),
            restore_annotations: Some(false),
        },
        job,
        columns,
    )
}

/// A result remains private until its data and annotations are both complete.
struct PendingResult<'a> {
    store: &'a ProjectsStore,
    id: Uuid,
    ready: bool,
}

impl Drop for PendingResult<'_> {
    fn drop(&mut self) {
        if self.ready {
            return;
        }
        if delete_project(
            self.store,
            ProjectRequest {
                project_id: self.id,
            },
        )
        .is_err()
        {
            // This newly generated directory is exclusively ours. A failed
            // annotation write may also leave its metadata unreadable.
            let _ = std::fs::remove_dir_all(self.store.project_dir(&self.id));
        }
    }
}

/// Match output fields to source IDs in order. Generated fields have no source.
pub(super) fn finish_result<'a>(
    store: &ProjectsStore,
    source: &ProjectMeta,
    result: ProjectSummary,
    source_columns: impl Iterator<Item = Option<&'a String>>,
    flags: Option<&HashMap<usize, FlagEntry>>,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let annotations = crate::annotation_columns::annotation_sources(source);
    let track_annotations = !annotations.known.is_empty() || !annotations.possible.is_empty();
    let json_parents = if result.meta.source_format.as_deref() == Some("csv") {
        source.json_parents()
    } else {
        Vec::new()
    };
    let positions: HashMap<_, _> = source
        .columns
        .iter()
        .filter(|c| c.needs_source_identity())
        .map(|c| (&c.id, c))
        .collect();
    let map_columns = source.datetime_formats.is_some()
        || track_annotations
        || !json_parents.is_empty()
        || !positions.is_empty();
    if flags.is_none() && !map_columns {
        return Ok(result);
    }
    let mut pending = PendingResult {
        store,
        id: result.meta.id,
        ready: false,
    };
    if let Some(flags) = flags {
        job.report_progress(1, Some(1), Some("Copying annotations".into()));
        job.check_cancelled()?;
        if !flags.is_empty() {
            save_flags(&store.database_path(&pending.id), flags)?;
        }
    }
    job.check_cancelled()?;
    if map_columns {
        let known: HashSet<_> = annotations.known.into_iter().collect();
        let mut formats = BTreeMap::new();
        let mut mapped = Vec::new();
        let mut positioned = Vec::new();
        let mut remap = HashMap::new();
        for (original, derived) in source_columns.zip(&result.meta.columns) {
            let Some(id) = original else { continue };
            if let Some(column) = positions.get(id).filter(|c| {
                c.source == derived.source
                    || (source.is_json()
                        && c.source.strip_prefix('/') == Some(derived.source.as_str()))
            }) {
                positioned.push((derived.order, *column));
            }
            if !json_parents.is_empty() {
                remap.insert(id, &derived.id);
            }
            if let Some(pattern) = source.datetime_formats.as_ref().and_then(|f| f.get(id)) {
                formats.insert(derived.id.clone(), pattern.clone());
            }
            if known.contains(id) {
                mapped.push(derived.id.clone());
            }
        }
        let mut parents = Vec::new();
        for (parent, children) in json_parents {
            let Some(&id) = remap.get(&parent) else {
                continue;
            };
            // A dropped child still exists inside its parent's original JSON text.
            let retained = children
                .iter()
                .map(|child| remap.get(child).copied().cloned())
                .collect::<Option<Vec<_>>>()
                .unwrap_or_default();
            parents.push((id.clone(), retained));
        }
        if !formats.is_empty() || track_annotations || !parents.is_empty() || !positioned.is_empty()
        {
            update_project_meta(&store.project_dir(&pending.id), |meta| {
                for (index, original) in positioned {
                    meta.columns[index].source_position = original.source_position;
                    meta.columns[index].source_occurrence = original.source_occurrence;
                    meta.columns[index].label.clone_from(&original.label);
                }
                if !formats.is_empty() {
                    meta.datetime_formats = Some(formats);
                }
                if let Some(report) = &mut meta.import_report {
                    report.derived_annotation_columns = track_annotations.then_some(mapped);
                    report.derived_json_parents = parents;
                }
            })?;
        }
    }
    job.check_cancelled()?;
    let meta = store
        .try_find(&pending.id)?
        .ok_or_else(|| AppError::Message("Generated result is unavailable.".into()))?;
    pending.ready = true;
    Ok(ProjectSummary { meta })
}

pub(super) fn safe_name(name: &str) -> String {
    let mut safe = String::new();
    for character in name.chars() {
        let character = if character.is_control() || r#"<>:"/\|?*"#.contains(character) {
            '_'
        } else {
            character
        };
        // Count UTF-8 bytes and leave room for the prefix and extension.
        if safe.len() + character.len_utf8() > 80 {
            break;
        }
        safe.push(character);
    }
    let name = safe.trim_end_matches([' ', '.']);
    if name.is_empty() {
        "source".into()
    } else {
        name.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_csv_names_bound_utf8_bytes_and_remove_path_separators() {
        let name = safe_name(&"調査🔍".repeat(50));
        assert!(name.len() <= 80 && !name.is_empty());
        assert!("調査🔍".repeat(50).starts_with(&name));
        assert_eq!(safe_name("host/path\\log:one. "), "host_path_log_one");
        assert_eq!(safe_name("..."), "source");
    }

    #[test]
    fn result_csv_limit_counts_escaped_bytes_and_cleans_failed_staging() {
        let root = std::env::temp_dir().join(format!("trivium-csv-limit-{}", uuid::Uuid::new_v4()));
        let store = ProjectsStore::new(root.clone()).unwrap();
        let job = JobContext::none();
        let expected = b"Value,Count\n\"a\"\"b\",1\n";
        let open = |bytes| {
            open_csv(
                &store,
                "grouped.csv",
                "Group fixture".into(),
                &job,
                CsvOptions {
                    byte_limit: Some(CsvLimit {
                        bytes,
                        message: "Narrow the results or remove grouping levels.",
                    }),
                    ..Default::default()
                },
                |csv| {
                    csv.write_record(["Value", "Count"])
                        .context("write header")?;
                    csv.write_record(["a\"b", "1"]).context("write group")?;
                    Ok(None)
                },
            )
        };
        let error = open(expected.len() - 1).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Narrow the results or remove grouping levels."
        );
        assert!(store.try_all().unwrap().is_empty());
        assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);

        let project = open(expected.len()).unwrap();
        let path = project.meta.source_path.unwrap();
        assert_eq!(fs::read(path).unwrap(), expected);
        assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);
        fs::remove_dir_all(root).unwrap();
    }
}
