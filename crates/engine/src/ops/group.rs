use chrono::{DateTime, SecondsFormat, Utc};
use polars::prelude::Series;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::analysis::group::{GroupNode, GroupTreeBuilder, Observation, MAX_GROUP_LEVELS};
use crate::analysis::group_time::{bucket, GroupGranularity, GroupTimeRange};
use crate::analysis::temporal::datetime_value_nanos;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::ProjectMeta;
use crate::store::ProjectsStore;
use crate::value_utils::analysis_key;

use super::analysis_data::{AnalysisSource, SelectedRows};
use super::query::QuerySpec;

mod output;
pub use output::{open_group_csv, OpenGroupCsvPayload};

#[derive(Debug, Deserialize)]
pub struct GroupTreePayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    #[serde(default)]
    pub search: Option<String>,
    #[serde(default, rename = "searchColumns")]
    pub search_columns: Option<Vec<String>>,
    #[serde(default, rename = "flagFilter")]
    pub flag_filter: Option<String>,
    #[serde(default, rename = "bookmarkedOnly")]
    pub bookmarked_only: Option<bool>,
    #[serde(default)]
    pub condition: Option<crate::condition::Node>,
    #[serde(rename = "groupColumns")]
    pub group_columns: Vec<String>,
    #[serde(default, rename = "groupGranularities")]
    pub group_granularities: Vec<GroupGranularity>,
    #[serde(default, rename = "timeColumn")]
    pub time_column: Option<String>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
#[serde(rename_all = "camelCase")]
pub struct GroupOccurrence {
    pub timestamp: String,
    pub row_index: usize,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct GroupTreeNode {
    pub value: serde_json::Value,
    pub label: String,
    pub count: usize,
    pub children: Vec<GroupTreeNode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub range: Option<GroupTimeRange>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub first: Option<GroupOccurrence>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub last: Option<GroupOccurrence>,
}

#[derive(Debug, Serialize, ts_rs::TS)]
pub struct GroupTreeResponse {
    pub columns: Vec<String>,
    pub nodes: Vec<GroupTreeNode>,
    pub total: usize,
}

/// Builds a hierarchical grouping over rows that match the current filter.
pub fn group_tree(
    store: &ProjectsStore,
    payload: GroupTreePayload,
) -> Result<GroupTreeResponse, AppError> {
    group_tree_with_job(store, payload, &JobContext::none())
}

pub fn group_tree_with_job(
    store: &ProjectsStore,
    payload: GroupTreePayload,
    job: &JobContext,
) -> Result<GroupTreeResponse, AppError> {
    build_tree(store, payload, job, SecondsFormat::AutoSi).map(|(_, tree)| tree)
}

fn build_tree(
    store: &ProjectsStore,
    payload: GroupTreePayload,
    job: &JobContext,
    observation_format: SecondsFormat,
) -> Result<(ProjectMeta, GroupTreeResponse), AppError> {
    let requested: Vec<String> = payload
        .group_columns
        .iter()
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
        .collect();
    if requested.is_empty() {
        return Err(AppError::Message("Group columns must not be empty.".into()));
    }
    if requested.len() > MAX_GROUP_LEVELS {
        return Err(AppError::Message(
            "Grouping supports at most 8 column levels.".into(),
        ));
    }
    if !payload.group_granularities.is_empty()
        && payload.group_granularities.len() != requested.len()
    {
        return Err(AppError::Message(
            "Each group column must have a matching granularity.".into(),
        ));
    }

    let spec = QuerySpec {
        search: payload.search,
        search_columns: payload.search_columns,
        condition: payload.condition,
        flag_filter: payload.flag_filter,
        bookmarked_only: payload.bookmarked_only,
        sort_key: None,
        sort_direction: None,
    };
    let source = AnalysisSource::open(store, payload.project_id, &spec, job)?;
    let resolved = source.columns(&requested, "group columns")?;
    let unique: std::collections::HashSet<_> = resolved.iter().collect();
    if unique.len() != resolved.len() {
        return Err(AppError::Message(
            "Choose each grouping column only once.".into(),
        ));
    }
    let time_column = payload
        .time_column
        .map(|column| {
            source
                .columns(&[column], "time column")
                .map(|mut columns| columns.pop().expect("one resolved time column"))
        })
        .transpose()?;
    let mut projected = resolved.clone();
    projected.extend(time_column.iter().cloned());
    let total = source.target.ids.len();
    let selected = SelectedRows::new(source.target.total_rows, &source.target.ids);
    let mut reader = source.selected_reader(&projected)?;
    let mut tree = GroupTreeBuilder::default();
    let mut labels = Vec::with_capacity(resolved.len());
    let mut values = Vec::with_capacity(resolved.len());
    let mut ranges = Vec::with_capacity(resolved.len());
    let mut scanned = 0;
    job.report_progress(0, Some(total as u64), Some("Grouping rows".into()));
    while let Some(batch) = reader.next_with_job(job) {
        let batch = batch.map_err(AppError::from)?;
        let group_series: Vec<&Series> = resolved
            .iter()
            .map(|name| {
                batch
                    .frame
                    .column(name)
                    .expect("projected column")
                    .as_materialized_series()
            })
            .collect();
        let time_series = time_column
            .as_ref()
            .map(|name| batch.frame.column(name).expect("projected time column"));
        for row_idx in 0..batch.frame.height() {
            if row_idx % 1024 == 0 {
                job.check_cancelled()?;
            }
            let row_index = batch.offset + row_idx;
            if !selected.contains(row_index) {
                continue;
            }
            for (index, series) in group_series.iter().enumerate() {
                let (label, original) = series
                    .get(row_idx)
                    .map(|value| analysis_key(&value))
                    .unwrap_or_default();
                let granularity = payload
                    .group_granularities
                    .get(index)
                    .copied()
                    .unwrap_or_default();
                // Keep missing, empty and whitespace-only values distinct;
                // their exact drill-down remains useful even for a time level.
                let time = if original.is_null() || label.trim().is_empty() {
                    None
                } else {
                    bucket(label.trim(), granularity).map_err(|message| {
                        AppError::Message(format!(
                        "Group level {}: {} (row {}). Choose Exact or filter invalid timestamps.",
                        index + 1, message, row_index + 1,
                    ))
                    })?
                };
                if let Some(time) = time {
                    values.push(Value::String(time.label.clone()));
                    labels.push(time.label);
                    ranges.push(Some(time.range));
                } else {
                    labels.push(label);
                    values.push(original);
                    ranges.push(None);
                }
            }
            let observation = time_series
                .and_then(|series| series.get(row_idx).ok())
                .and_then(|value| datetime_value_nanos(&value))
                .map(|nanos| Observation { nanos, row_index });
            tree.add_row_with_times(&labels, &values, &ranges, observation)
                .map_err(|message| AppError::Message(message.into()))?;
            scanned += 1;
            labels.clear();
            values.clear();
            ranges.clear();
        }
        job.report_progress(
            scanned as u64,
            Some(total as u64),
            Some("Grouping rows".into()),
        );
    }
    job.check_cancelled()?;
    if scanned != total {
        return Err(AppError::Message(
            "Group source rows changed while scanning.".into(),
        ));
    }
    let nodes = tree
        .finish()
        .into_iter()
        .map(|node| to_response(node, observation_format))
        .collect();
    Ok((
        source.meta,
        GroupTreeResponse {
            columns: resolved,
            nodes,
            total,
        },
    ))
}

fn to_response(node: GroupNode, observation_format: SecondsFormat) -> GroupTreeNode {
    GroupTreeNode {
        value: node.value,
        label: node.label,
        count: node.count,
        children: node
            .children
            .into_iter()
            .map(|child| to_response(child, observation_format))
            .collect(),
        range: node.range,
        first: node
            .observed
            .map(|observed| to_occurrence(observed.first, observation_format)),
        last: node
            .observed
            .map(|observed| to_occurrence(observed.last, observation_format)),
    }
}

fn to_occurrence(event: Observation, format: SecondsFormat) -> GroupOccurrence {
    GroupOccurrence {
        timestamp: DateTime::<Utc>::from_timestamp_nanos(event.nanos).to_rfc3339_opts(format, true),
        row_index: event.row_index,
    }
}
