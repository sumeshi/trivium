use crate::{
    annotation_columns::AnnotationHistory,
    error::AppError,
    export::headers::GeneratedHeaders,
    formats::{CompiledFormat, FormatInput, FormatRows, PrimitiveSink},
    jobs::JobContext,
    ops::{analysis_data::AnalysisSource, derived_csv::safe_name, query::QuerySpec},
    store::ProjectsStore,
    value_utils::bounded_text::present_text,
};

use super::{
    aggregate::{limit_error, Accumulator, ExtractValue},
    ExtractPayload, ExtractScope,
};
use crate::analysis::AggregationLimits;

const MAX_METADATA_BYTES: usize = 512 * 1024;
const MAX_COLUMNS: usize = 4096;

pub(super) struct ExtractedTable {
    pub history: Option<AnnotationHistory>,
    pub revision: crate::source_identity::DataRevision,
    pub headers: [String; 3],
    pub values: Vec<ExtractValue>,
    pub filename: String,
    pub description: String,
}

struct ScanColumns<'a> {
    cells: &'a [String],
    input: FormatInput,
    extra: Option<&'static str>,
}

pub(super) fn build(
    store: &ProjectsStore,
    payload: ExtractPayload,
    limits: AggregationLimits,
    job: &JobContext,
) -> Result<ExtractedTable, AppError> {
    job.check_cancelled()?;
    if payload.columns.is_empty() || payload.columns.len() > MAX_COLUMNS {
        return Err(AppError::Message(
            "Choose between 1 and 4,096 data columns to extract.".into(),
        ));
    }
    validate_metadata_size(&payload)?;
    let matcher = CompiledFormat::new(&payload.format)?;
    // Verify in display order. The scan below uses only membership.
    let (spec, expected) = match payload.scope {
        ExtractScope::All => (QuerySpec::default(), None),
        ExtractScope::Filtered => (payload.spec, payload.expected_result_token),
    };
    let source = AnalysisSource::open(store, payload.project_id, spec, expected.as_deref(), job)?;
    let mut columns = source.columns(&payload.columns, "extraction columns")?;
    let mut unique = std::collections::HashSet::new();
    if columns.iter().any(|column| !unique.insert(column)) {
        return Err(AppError::Message(
            "Choose each extraction column only once.".into(),
        ));
    }
    if !source.meta.is_json() && source.meta.source_format.as_deref() != Some("csv") {
        return Err(AppError::Message(
            "Extraction requires a supported source format. Reimport this project.".into(),
        ));
    }
    let history = AnnotationHistory::selected(&source.meta, |id| unique.contains(id));
    let input = FormatInput::prepare(&source.meta, &mut columns)?;
    let extra = FormatRows::column(&source.meta);
    let source_rows = source.rows.len();
    let name = source
        .meta
        .source_file_name
        .as_deref()
        .unwrap_or(&source.meta.name);
    let filename = format!(
        "extract-{}-{}.csv",
        payload.format.id,
        safe_name(&source.meta.name)
    );
    let description = format!(
        "{} extracted from {} ({} source rows)",
        payload.format.name, name, source_rows
    );
    let generated = GeneratedHeaders::new(&source.meta);
    let headers = ["Value", "Count", "Rows"].map(|name| generated.metric(name));
    let mut accumulator = Accumulator::new(limits);
    walk(
        &source,
        ScanColumns {
            cells: &columns,
            input,
            extra,
        },
        &matcher,
        &mut accumulator,
        job,
    )?;
    source.verify_revision()?;
    let values = accumulator.finish(job)?;
    Ok(ExtractedTable {
        revision: source.revision,
        history,
        headers,
        values,
        filename,
        description,
    })
}

fn walk(
    source: &AnalysisSource,
    columns: ScanColumns<'_>,
    matcher: &CompiledFormat,
    accumulator: &mut Accumulator,
    job: &JobContext,
) -> Result<(), AppError> {
    let mut projection = columns.cells.to_vec();
    projection.extend(columns.extra.map(str::to_owned));
    let (mut reader, selected) = source.aggregate_reader(&projection, job)?;
    let expected = source.rows.len();
    let mut read_rows = 0;
    job.report_progress(0, Some(expected as u64), Some("Extracting values".into()));
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let formats = FormatRows::bind(&batch.frame, columns.extra)?;
        let series = columns
            .cells
            .iter()
            .map(|column| batch.frame.column(column))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| AppError::Other(error.into()))?;
        for local in 0..batch.frame.height() {
            if local.is_multiple_of(256) {
                job.check_cancelled()?;
            }
            let row = batch.offset + local;
            if !selected.contains(row) {
                continue;
            }
            let source = formats.row(local, row)?;
            let mut sink = Extraction {
                row,
                matcher,
                accumulator,
                job,
            };
            if columns.input.scan_record(source, &mut sink)?.is_none() {
                for (index, series) in series.iter().enumerate() {
                    job.check_cancelled()?;
                    let value = series
                        .get(local)
                        .map_err(|error| AppError::Other(error.into()))?;
                    let text = if let Some(text) = value.extract_str() {
                        std::borrow::Cow::Borrowed(text)
                    } else {
                        let Some(text) = present_text(&value, sink.accumulator.available())
                            .map_err(|_| limit_error())?
                        else {
                            continue;
                        };
                        if let std::borrow::Cow::Owned(value) = &text {
                            sink.check_scratch(value.capacity())?;
                        }
                        text
                    };
                    if !text.is_empty() {
                        columns.input.scan_cell(index, &text, source, &mut sink)?;
                    }
                }
            }
            read_rows += 1;
        }
        job.report_progress(
            read_rows as u64,
            Some(expected as u64),
            Some("Extracting values".into()),
        );
    }
    job.check_cancelled()?;
    if read_rows != expected {
        return Err(AppError::Message(
            "Extraction source rows changed while scanning.".into(),
        ));
    }
    Ok(())
}

fn validate_metadata_size(payload: &ExtractPayload) -> Result<(), AppError> {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            if self.0 > MAX_METADATA_BYTES {
                return Err(std::io::Error::other("extraction request too large"));
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(&mut Counter(0), payload).map_err(|_| {
        AppError::Message(
            "Extraction request exceeds 512 KiB. Reduce its columns or conditions.".into(),
        )
    })
}

struct Extraction<'a> {
    row: usize,
    matcher: &'a CompiledFormat,
    accumulator: &'a mut Accumulator,
    job: &'a JobContext,
}

impl PrimitiveSink for Extraction<'_> {
    fn check(&mut self) -> Result<(), AppError> {
        self.job.check_cancelled()
    }

    fn check_scratch(&mut self, bytes: usize) -> Result<(), AppError> {
        self.accumulator.reserve_scratch(bytes)
    }

    fn visit(&mut self, text: &str) -> Result<bool, AppError> {
        self.job.check_cancelled()?;
        let mut occurrences = self.matcher.occurrences(text);
        while let Some(found) = occurrences.next_with_check(&mut || self.job.check_cancelled())? {
            self.accumulator.observe(self.row, found.value)?;
        }
        Ok(false)
    }
}
