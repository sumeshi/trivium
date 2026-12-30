use serde::Deserialize;
use uuid::Uuid;

use crate::analysis::stats::{ColumnStats, StatsAccumulator};
use crate::analysis::{infer::dtype_kind, AggregationLimits, ColumnKind, AGGREGATION_LIMITS};
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::store::ProjectsStore;
use crate::value_utils::{json_kind, CellColumns};

use super::analysis_data::{analysis_values, AnalysisInput, MatchScope};
use super::query::{QuerySpec, ResultRequest};

#[derive(Debug, Deserialize, ts_rs::TS)]
pub struct ColumnStatsPayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    pub column: String,
    #[serde(default = "default_rare_max", rename = "rareMax")]
    #[ts(as = "Option<f64>", optional)]
    pub rare_max: u64,
    /// Applied QuerySpec. Stats describe the current result, not the whole
    /// project, when a search/filter is active.
    #[serde(flatten)]
    pub spec: QuerySpec,
}

/// Smallest accepted `rareMax`; zero asks for no rare values.
pub const MIN_RARE_MAX: u64 = 0;
pub const DEFAULT_RARE_MAX: u64 = 1;

fn default_rare_max() -> u64 {
    DEFAULT_RARE_MAX
}

/// Column kind, missing count, distinct count, top 20 values, and up to 20 rare values.
pub fn column_stats(
    store: &ProjectsStore,
    payload: ColumnStatsPayload,
) -> Result<ColumnStats, AppError> {
    column_stats_with_job(store, payload, &JobContext::none())
}

pub fn column_stats_with_job(
    store: &ProjectsStore,
    request: impl Into<ResultRequest<ColumnStatsPayload>>,
    job: &JobContext,
) -> Result<ColumnStats, AppError> {
    column_stats_with_limits(store, request, job, AGGREGATION_LIMITS)
}

/// Keep the least frequent values available for local threshold edits in the desktop panel.
pub fn column_stats_for_panel(
    store: &ProjectsStore,
    mut request: ResultRequest<ColumnStatsPayload>,
    job: &JobContext,
) -> Result<ColumnStats, AppError> {
    let requested = request.action.rare_max;
    request.action.rare_max = u64::MAX;
    let mut stats = column_stats_with_job(store, request, job)?;
    stats.limit_rare_prefetch(requested, 1024 * 1024);
    Ok(stats)
}

fn column_stats_with_limits(
    store: &ProjectsStore,
    request: impl Into<ResultRequest<ColumnStatsPayload>>,
    job: &JobContext,
    limits: AggregationLimits,
) -> Result<ColumnStats, AppError> {
    let request = request.into();
    let payload = request.action;
    let input = AnalysisInput::open_table(
        store,
        payload.project_id,
        request.table_formats.as_ref(),
        job,
    )?;
    let meta = input.meta.clone();
    let field = meta.require_column(&payload.column)?;
    let source = input.resolve(
        payload.spec,
        MatchScope::Aggregate(request.expected_result_token.as_deref()),
    )?;
    let (mut reader, selected) =
        source.aggregate_reader(&CellColumns::projection(&source.meta, [field]), job)?;
    let hint = if source.meta.datetime_pattern(&field.id).is_some() {
        Some(ColumnKind::Datetime)
    } else {
        dtype_kind(analysis_values(&reader.empty_frame()?, field)?.dtype())
    };
    let mut stats = StatsAccumulator::with_limits(&field.id, hint, limits);
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let tags = json_kind::Types::bind(&batch.frame, json_kind::typed_width(&source.meta))?;
        let series = analysis_values(&batch.frame, field)?;
        stats.observe_tagged(
            series,
            (0..batch.frame.height()).filter(|row| selected.contains(batch.offset + row)),
            job,
            |row| Ok(tags.row(row)?.get(field)),
        )?;
    }
    let needs_source_kind =
        source.rows.len() < source.meta.total_records && stats.needs_source_kind();
    let mut result = stats.finish(payload.rare_max, job)?;
    if needs_source_kind {
        result.kind = source.source_column_kind(&field.id, job)?.as_str().into();
    }
    source.verify_revision()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::projects::{create_project, CreateProjectPayload};
    use crate::ops::rows::QueryFilters;
    #[test]
    fn exact_stats_fail_as_a_whole_and_narrowing_filters_recovers() {
        let root = std::env::temp_dir().join(format!("trivium-stats-budget-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("values.csv");
        std::fs::write(&path, "value,scope\na,keep\nb,keep\nc,drop\nd,drop\n").unwrap();
        let store = ProjectsStore::new(root.clone()).unwrap();
        let meta = create_project(
            &store,
            CreateProjectPayload {
                import_options: None,
                path: path.to_string_lossy().into(),
                description: None,
                delimiter: None,
                restore_annotations: None,

                preview_token: None,
            },
        )
        .unwrap()
        .meta;
        let value = meta
            .columns
            .iter()
            .find(|column| column.source == "value")
            .unwrap()
            .id
            .clone();
        let scope = meta
            .columns
            .iter()
            .find(|column| column.source == "scope")
            .unwrap()
            .id
            .clone();
        let payload = |search| ColumnStatsPayload {
            project_id: meta.id,
            column: value.clone(),
            rare_max: 1,
            spec: QuerySpec {
                filters: QueryFilters {
                    search,
                    search_columns: Some(vec![scope.clone()]),
                    ..Default::default()
                },
                ..Default::default()
            },
        };
        let limits = AggregationLimits {
            distinct: 2,
            bytes: 4096,
        };
        let error = column_stats_with_limits(&store, payload(None), &JobContext::none(), limits)
            .unwrap_err();
        assert!(error.to_string().contains("Narrow the current filters"));
        let stats = column_stats_with_limits(
            &store,
            payload(Some("keep".into())),
            &JobContext::none(),
            limits,
        )
        .unwrap();
        assert_eq!(stats.unique, 2);
        assert_eq!(stats.top.iter().map(|item| item.count).sum::<u64>(), 2);
        assert_eq!(
            stats
                .top
                .iter()
                .map(|item| item.value.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );
        drop(store);
        std::fs::remove_dir_all(root).unwrap();
    }
}
