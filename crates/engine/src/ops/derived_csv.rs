use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::{BufWriter, Write},
    path::PathBuf,
};

use anyhow::Context;
use uuid::Uuid;

use crate::{
    analysis::group_time::GroupGranularity,
    error::AppError,
    export::limited::write_limited,
    jobs::JobContext,
    models::{ColumnMeta, ColumnOrigin, JsonParent, ProjectMeta, ProjectSummary},
    source_identity::DataRevision,
    storage::update_project_meta,
    store::{ProjectsStore, StagingLease},
};

use super::projects::{
    create_temporary_project_with_job, delete_project, CreateProjectPayload, ProjectRequest,
};

pub(super) fn check_datetime_formats(
    source: &ProjectMeta,
    expected: &BTreeMap<String, Option<String>>,
) -> Result<(), AppError> {
    for (column, pattern) in expected {
        let id = &source.require_column(column)?.id;
        let current = source.datetime_formats.as_ref().and_then(|f| f.get(id));
        if current != pattern.as_ref() {
            return Err(AppError::Conflict(
                "Date/time settings changed. Reopen the project and try again.".into(),
            ));
        }
    }
    Ok(())
}

/// The importer retains its own copy of the generated input inside the case.
pub(super) struct GeneratedWorkspace {
    pub(super) path: PathBuf,
    lease: StagingLease,
}

impl GeneratedWorkspace {
    pub(super) fn new(store: &ProjectsStore) -> Result<Self, AppError> {
        crate::store::ensure_ordinary_directory(&store.staging_root())
            .context("failed to create result workspace")?;
        let name = format!("derived-result-{}", Uuid::new_v4());
        let path = store.staging_root().join(&name);
        let mut lease = store.acquire_staging_lease(&name)?;
        if let Err(error) =
            crate::storage::create_private_dir(&path).context("failed to create result workspace")
        {
            lease.release();
            return Err(error.into());
        }
        Ok(Self { path, lease })
    }
}

impl Drop for GeneratedWorkspace {
    fn drop(&mut self) {
        if crate::store::remove_workspace_directory(&self.path, "generated result workspace") {
            self.lease.release();
        }
    }
}

const RESULT_GIB: u64 = 4;
pub(super) const RESULT_BYTES: u64 = RESULT_GIB << 30;

pub(super) fn result_too_large() -> AppError {
    AppError::InvalidInput(format!(
        "Temporary result exceeds {RESULT_GIB} GiB. Narrow the results or choose fewer columns."
    ))
}

pub(super) enum GeneratedColumns<'a> {
    Csv {
        options: CsvOptions<'a>,
        json_types: RowTypes,
    },
    Json(&'a [ColumnMeta]),
}

pub(super) struct CsvOptions<'a> {
    pub fields: &'a [Field<'a>],
    pub byte_limit: u64,
    pub quote_style: csv::QuoteStyle,
    pub allow_short_rows: bool,
}

impl Default for CsvOptions<'_> {
    fn default() -> Self {
        Self {
            fields: &[],
            byte_limit: RESULT_BYTES,
            quote_style: csv::QuoteStyle::Necessary,
            allow_short_rows: false,
        }
    }
}

pub(super) type RowTypes = Option<Vec<Vec<u8>>>;

pub(super) fn open_csv<'s>(
    store: &'s ProjectsStore,
    filename: &str,
    description: String,
    job: &JobContext,
    options: CsvOptions<'_>,
    write: impl FnOnce(&mut csv::Writer<&mut dyn Write>) -> Result<RowTypes, AppError>,
) -> Result<PendingResult<'s>, AppError> {
    open_encoded_csv(
        store,
        filename,
        description,
        job,
        options,
        |output, builder| {
            let mut csv = builder.from_writer(output);
            let json_types = write(&mut csv)?;
            csv.flush().context("failed to flush result CSV")?;
            Ok(json_types)
        },
    )
}

pub(super) fn open_encoded_csv<'s>(
    store: &'s ProjectsStore,
    filename: &str,
    description: String,
    job: &JobContext,
    options: CsvOptions<'_>,
    write: impl FnOnce(&mut dyn Write, &csv::WriterBuilder) -> Result<RowTypes, AppError>,
) -> Result<PendingResult<'s>, AppError> {
    open_generated(
        store,
        filename,
        description,
        job,
        options.byte_limit,
        Some(","),
        |output| {
            let mut builder = csv::WriterBuilder::new();
            builder
                .quote_style(options.quote_style)
                .flexible(options.allow_short_rows);
            let json_types = write(output, &builder)?;
            Ok(GeneratedColumns::Csv {
                options,
                json_types,
            })
        },
    )
}

pub(super) fn open_jsonl<'s>(
    store: &'s ProjectsStore,
    filename: &str,
    description: String,
    job: &JobContext,
    columns: &[ColumnMeta],
    write: impl FnOnce(&mut dyn Write) -> Result<(), AppError>,
) -> Result<PendingResult<'s>, AppError> {
    open_generated(
        store,
        filename,
        description,
        job,
        RESULT_BYTES,
        None,
        |output| {
            write(output)?;
            Ok(GeneratedColumns::Json(columns))
        },
    )
}

fn open_generated<'a, 's>(
    store: &'s ProjectsStore,
    filename: &str,
    description: String,
    job: &JobContext,
    limit: u64,
    delimiter: Option<&str>,
    write: impl FnOnce(&mut dyn Write) -> Result<GeneratedColumns<'a>, AppError>,
) -> Result<PendingResult<'s>, AppError> {
    job.check_cancelled()?;
    let workspace = GeneratedWorkspace::new(store)?;
    let path = workspace.path.join(filename);
    let file = File::create(&path).context("failed to create result source")?;
    let mut file = BufWriter::new(file);
    let columns = write_limited(&mut file, limit, result_too_large, write)?;
    file.flush().context("failed to flush result source")?;
    drop(file);
    job.check_cancelled()?;
    let result = create_temporary_project_with_job(
        store,
        CreateProjectPayload {
            import_options: None,
            path: path.to_string_lossy().into(),
            description: Some(description),
            delimiter: delimiter.map(str::to_owned),
            restore_annotations: Some(false),

            preview_token: None,
        },
        job,
        columns,
    )?;
    Ok(PendingResult {
        store,
        meta: result.meta,
        ready: false,
    })
}

/// A result remains private until its data and annotations are both complete.
pub(super) struct PendingResult<'a> {
    store: &'a ProjectsStore,
    pub(super) meta: ProjectMeta,
    ready: bool,
}

impl PendingResult<'_> {
    pub(super) fn publish<'a>(
        mut self,
        job: &JobContext,
        sources: impl IntoIterator<Item = &'a DataRevision>,
    ) -> Result<ProjectSummary, AppError> {
        job.check_cancelled()?;
        let meta = self
            .store
            .try_find(&self.meta.id)?
            .ok_or_else(|| AppError::Message("Generated result is unavailable.".into()))?;
        for source in sources {
            source.verify()?;
        }
        job.check_cancelled()?;
        self.ready = true;
        Ok(ProjectSummary { meta })
    }
}

impl Drop for PendingResult<'_> {
    fn drop(&mut self) {
        if self.ready {
            return;
        }
        let removed = match delete_project(
            self.store,
            ProjectRequest {
                project_id: self.meta.id,
            },
        ) {
            Ok(()) => true,
            Err(error) => {
                eprintln!(
                    "[workspace] failed to delete temporary result {} through the deletion workspace: {error}; removing directly",
                    self.meta.id
                );
                // This newly generated directory is exclusively ours. A failed
                // annotation write may also leave its metadata unreadable.
                crate::store::remove_workspace_directory(
                    &self.store.project_dir(&self.meta.id),
                    "temporary result workspace",
                )
            }
        };
        if removed {
            super::projects::release_temporary_lease(self.store, &self.meta.id);
        } else {
            // Leave the marker unlocked so the next workspace scan can retry.
            self.store.temporary_leases.lock().remove(&self.meta.id);
            eprintln!(
                "[workspace] temporary result {} could not be removed; retaining its lease for cleanup",
                self.meta.id
            );
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Field<'a> {
    Original(&'a ColumnMeta),
    Group(&'a ColumnMeta, GroupGranularity, Option<&'a str>),
    Computed(Option<crate::annotation_columns::AnnotationHistory>),
}

impl Field<'_> {
    pub(super) fn origin(self) -> Option<ColumnOrigin> {
        match self {
            Self::Computed(_) => Some(ColumnOrigin::Computed),
            Self::Original(column) => column.origin.clone(),
            Self::Group(column, granularity, missing) => Some(ColumnOrigin::Group {
                source: column.original_source().to_owned(),
                granularity,
                input: column.origin.clone().map(Box::new),
                missing: missing
                    .or_else(|| column.group_missing_label())
                    .map(str::to_owned),
            }),
        }
    }
}

/// Trailing columns are generated metrics.
pub(super) fn inherit_fields<'a>(
    result: &mut PendingResult<'_>,
    source: &ProjectMeta,
    source_columns: impl IntoIterator<Item = Field<'a>>,
    job: &JobContext,
) -> Result<(), AppError> {
    let annotations = crate::annotation_columns::annotation_sources(source);
    let track_annotations = !annotations.known.is_empty() || !annotations.possible.is_empty();
    let csv = !result.meta.is_json();
    let json_parents = source
        .json_parents
        .as_deref()
        .filter(|p| csv && !p.is_empty());
    job.check_cancelled()?;
    let mut formats = BTreeMap::new();
    let mut remap = HashMap::new();
    let mut columns = std::mem::take(&mut result.meta.columns);
    for (column, field) in columns.iter_mut().zip(source_columns) {
        let original = match field {
            Field::Computed(_) => continue,
            Field::Original(c) | Field::Group(c, ..) => c,
        };
        let id = &original.id;
        column.source_position = original.source_position;
        column.source_occurrence = original.source_occurrence;
        if json_parents.is_some() || track_annotations {
            let transformed =
                matches!(field, Field::Group(_, level, _) if level != GroupGranularity::Exact);
            remap.insert(id, (&column.id, transformed));
        }
        if let Field::Group(_, granularity, _) = field {
            if granularity != GroupGranularity::Exact {
                continue;
            }
        } else {
            // The CSV heading and the original JSON pointer serve different purposes.
            column.alias = if csv && source.is_json() && column.source != original.label {
                Some(column.source.clone())
            } else {
                original.alias.clone()
            };
            column.source.clone_from(&original.source);
            column.label.clone_from(&original.label);
        }
        if let Some(pattern) = source.datetime_formats.as_ref().and_then(|f| f.get(id)) {
            formats.insert(column.id.clone(), pattern.clone());
        }
    }
    let parents = json_parents.map(|parents| JsonParent::project(parents, &remap));
    let project_ids = |ids: Vec<String>| {
        ids.iter()
            .filter_map(|id| match remap.get(id) {
                Some(&(output, false)) => Some(output.clone()),
                _ => None,
            })
            .collect()
    };
    let known = track_annotations.then(|| project_ids(annotations.known));
    let possible = project_ids(annotations.possible);
    update_project_meta(&result.store.project_dir(&result.meta.id), |meta| {
        meta.columns = columns;
        if !formats.is_empty() {
            meta.datetime_formats = Some(formats);
        }
        if let Some(report) = &mut meta.import_report {
            report.derived_annotation_columns = known;
            report.derived_possible_annotation_columns = possible;
        }
        if let Some(parents) = parents {
            meta.json_parents = (!parents.is_empty()).then_some(parents);
        }
    })?;
    Ok(())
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
    use std::fs;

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
                    byte_limit: bytes as u64,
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
        let error = open(expected.len() - 1).err().unwrap();
        assert_eq!(error.to_string(), result_too_large().to_string());
        assert!(store.try_all().unwrap().is_empty());
        assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);

        let project = open(expected.len()).unwrap();
        let path = project.meta.source_path.as_ref().unwrap();
        assert_eq!(fs::read(path).unwrap(), expected);
        assert_eq!(store.staging_root().read_dir().unwrap().count(), 0);
        drop(project);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn pending_result_drop_releases_the_temporary_lease_when_deletion_fails() {
        let root = std::env::temp_dir().join(format!("trivium-pending-drop-{}", Uuid::new_v4()));
        let store = ProjectsStore::new(root.clone()).unwrap();
        let job = JobContext::none();
        let result = open_csv(
            &store,
            "result.csv",
            "Result fixture".into(),
            &job,
            CsvOptions::default(),
            |csv| {
                csv.write_record(["Value"]).context("write header")?;
                csv.write_record(["one"]).context("write row")?;
                Ok(None)
            },
        )
        .unwrap();
        let id = result.meta.id;
        let lease_path = store.temporary_leases_dir().join(id.to_string());
        assert!(lease_path.is_file());
        assert!(store.temporary_leases.lock().contains_key(&id));

        // Force delete_project to fail before the publication rename.
        fs::write(store.trash_root(), b"blocked deletion workspace").unwrap();
        drop(result);

        assert!(!store.project_dir(&id).exists());
        assert!(!lease_path.exists());
        assert!(!store.temporary_leases.lock().contains_key(&id));
        drop(store);
        fs::remove_dir_all(root).unwrap();
    }
}
