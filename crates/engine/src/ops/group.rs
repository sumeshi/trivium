use std::collections::BTreeMap;

use chrono::{DateTime, SecondsFormat, Utc};
use polars::prelude::Series;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::analysis::group::{GroupNode, GroupTreeBuilder, Observation, MAX_GROUP_LEVELS};
use crate::analysis::group_time::{bucket_with, GroupGranularity, GroupTimeRange};
use crate::analysis::temporal::datetime_value_nanos;
use crate::error::AppError;
use crate::jobs::JobContext;
use crate::models::ProjectMeta;
use crate::store::ProjectsStore;
use crate::value_utils::{analysis_key, json_kind};

use super::analysis_data::{AnalysisSource, SelectedRows};
use super::query::{QueryFilters, QuerySpec, ResultRequest};

mod output;
pub use output::{open_group_csv, OpenGroupCsvPayload};

#[derive(Debug, Deserialize, ts_rs::TS)]
#[ts(optional_fields = nullable)]
pub struct GroupTreePayload {
    #[serde(rename = "projectId")]
    pub project_id: Uuid,
    #[serde(flatten)]
    pub filters: QueryFilters,
    #[serde(rename = "groupColumns")]
    pub group_columns: Vec<String>,
    #[serde(default, rename = "groupGranularities")]
    #[ts(as = "Option<Vec<GroupGranularity>>", optional)]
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
    #[serde(skip)]
    json_types: [u8; MAX_GROUP_LEVELS],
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
    #[serde(rename = "resultToken", skip_serializing_if = "Option::is_none")]
    #[ts(optional)]
    pub result_token: Option<String>,
    #[serde(rename = "datetimeFormats", skip_serializing_if = "BTreeMap::is_empty")]
    #[ts(as = "Option<BTreeMap<String, Option<String>>>", optional)]
    pub datetime_formats: BTreeMap<String, Option<String>>,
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
    build_tree(store, payload.into(), BTreeMap::new(), job, Output::Preview).map(|(_, tree)| tree)
}

enum Output {
    Preview,
    Csv,
}

fn group_type_column(meta: &ProjectMeta, levels: &[GroupGranularity]) -> Option<&'static str> {
    json_kind::column(meta)
        .filter(|_| levels.is_empty() || levels.contains(&GroupGranularity::Exact))
}

fn build_tree(
    store: &ProjectsStore,
    request: ResultRequest<GroupTreePayload>,
    expected_datetime_formats: BTreeMap<String, Option<String>>,
    job: &JobContext,
    output: Output,
) -> Result<(ProjectMeta, GroupTreeResponse), AppError> {
    let payload = request.action;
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
        filters: payload.filters,
        ..Default::default()
    };
    let source = AnalysisSource::open(store, payload.project_id, &spec, job)?;
    source.check_result(request.expected_result_token.as_deref())?;
    super::derived_csv::check_datetime_formats(&source.meta, &expected_datetime_formats)?;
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
    let time_format = time_column
        .as_deref()
        .map(|name| source.meta.datetime_format(name))
        .transpose()?
        .flatten();
    let levels = resolved
        .iter()
        .enumerate()
        .map(|(index, name)| {
            let granularity = payload
                .group_granularities
                .get(index)
                .copied()
                .unwrap_or_default();
            let format = if granularity == GroupGranularity::Exact {
                None
            } else {
                source.meta.datetime_format(name)?
            };
            let missing = source.meta.require_column(name)?.group_missing_label();
            Ok((granularity, format, missing))
        })
        .collect::<Result<Vec<_>, AppError>>()?;
    let datetime_formats = source.meta.datetime_patterns(
        resolved
            .iter()
            .zip(&levels)
            .filter_map(|(name, (level, ..))| (*level != GroupGranularity::Exact).then_some(name))
            .chain(time_column.iter()),
    );
    let mut projected = resolved.clone();
    projected.extend(time_column.iter().cloned());
    let mut typed = Vec::new();
    let type_column = match output {
        Output::Csv => group_type_column(&source.meta, &payload.group_granularities),
        Output::Preview => None,
    };
    if let Some(column) = type_column {
        projected.push(column.to_owned());
        for (index, (id, (level, ..))) in resolved.iter().zip(&levels).enumerate() {
            if *level == GroupGranularity::Exact {
                typed.push((index, source.meta.require_column(id)?));
            }
        }
    }
    let mut json_types = type_column
        .map(|_| vec![json_kind::CSV; resolved.len()])
        .unwrap_or_default();
    let total = source.ids.len();
    let selected = SelectedRows::new(source.meta.total_records, &source.ids);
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
            for (index, (series, (granularity, format, missing))) in
                group_series.iter().zip(&levels).enumerate()
            {
                let value = series.get(row_idx).ok();
                let (label, original) = value.as_ref().map(analysis_key).unwrap_or_default();
                // Keep missing, empty and whitespace-only values distinct;
                // their exact drill-down remains useful even for a time level.
                let time = if original.is_null()
                    || label.trim().is_empty()
                    || *missing == Some(label.as_str())
                {
                    None
                } else {
                    bucket_with(*granularity, || {
                        value
                            .as_ref()
                            .and_then(|value| datetime_value_nanos(value, format.as_ref()))
                    })
                    .map_err(|message| {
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
                .and_then(|value| datetime_value_nanos(&value, time_format.as_ref()))
                .map(|nanos| Observation { nanos, row_index });
            if !typed.is_empty() {
                let types = json_kind::Row::read(&source.meta, &batch.frame, row_idx)?;
                for &(level, field) in &typed {
                    json_types[level] = if values[level].is_null() {
                        json_kind::CSV
                    } else {
                        types.get(field)
                    };
                }
            }
            tree.add_row_with_times(&labels, &values, &ranges, observation, &json_types)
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
    let observation_format = match output {
        Output::Preview => SecondsFormat::AutoSi,
        Output::Csv => SecondsFormat::Nanos,
    };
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
            result_token: source.result_token,
            datetime_formats,
        },
    ))
}

fn to_response(node: GroupNode, observation_format: SecondsFormat) -> GroupTreeNode {
    GroupTreeNode {
        json_types: node.json_types,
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
