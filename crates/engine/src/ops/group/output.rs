use std::{cmp::Ordering, collections::HashSet, io::Write};

use chrono::SecondsFormat;
use serde::Deserialize;

use crate::{
    analysis::group_time::GroupGranularity, error::AppError, jobs::JobContext,
    models::ProjectSummary, project_io::ProjectColumns, store::ProjectsStore,
};

use super::{build_tree, BTreeMap, GroupTreeNode, GroupTreePayload, ResultRequest};
use crate::ops::derived_csv;

const GROUP_CSV_LIMIT: derived_csv::CsvLimit = derived_csv::CsvLimit {
    bytes: 64 * 1024 * 1024,
    message: "Grouped CSV exceeds 64 MiB. Narrow the results or remove grouping levels.",
};

#[derive(Debug, Default, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum SortKey {
    #[default]
    Count,
    Name,
}

#[derive(Debug, Default, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum SortDirection {
    Asc,
    #[default]
    Desc,
}

impl SortDirection {
    fn apply(self, order: Ordering) -> Ordering {
        match self {
            Self::Asc => order,
            Self::Desc => order.reverse(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct OpenGroupCsvPayload {
    #[serde(flatten)]
    groups: ResultRequest<GroupTreePayload>,
    #[serde(default, rename = "expectedDatetimeFormats")]
    expected_datetime_formats: BTreeMap<String, Option<String>>,
    #[serde(default, rename = "groupSortBy")]
    sort_by: SortKey,
    #[serde(default, rename = "groupSortDirection")]
    sort_direction: SortDirection,
}

impl OpenGroupCsvPayload {
    pub fn project_id(&self) -> uuid::Uuid {
        self.groups.action.project_id
    }
}

pub fn open_group_csv(
    store: &ProjectsStore,
    payload: OpenGroupCsvPayload,
    job: &JobContext,
) -> Result<ProjectSummary, AppError> {
    let include_times = payload.groups.action.time_column.is_some();
    let granularities = payload.groups.action.group_granularities.clone();
    // Use a fixed fractional width for the generated timestamp columns.
    let (source, mut result) = build_tree(
        store,
        payload.groups,
        payload.expected_datetime_formats,
        job,
        SecondsFormat::Nanos,
    )?;
    sort_tree(&mut result.nodes, payload.sort_by, payload.sort_direction);
    let columns = ProjectColumns::from_meta(&source);
    let mut headers: Vec<_> = result.columns.iter().map(|id| columns.label(id)).collect();
    append_metric_header(&mut headers, "Count");
    if include_times {
        append_metric_header(&mut headers, "First seen");
        append_metric_header(&mut headers, "Last seen");
    }
    let missing_labels = missing_labels(&result.nodes, result.columns.len());
    let source_name = source.source_file_name.as_deref().unwrap_or(&source.name);
    let filename = format!("groups-{}.csv", derived_csv::safe_name(&source.name));
    let description = format!(
        "Grouped filtered results from {source_name} ({} rows)",
        result.total
    );
    // Quoting an initial U+FEFF keeps the CSV decoder from treating it as a BOM.
    let quote_style = if headers[0].starts_with('\u{feff}') {
        csv::QuoteStyle::Always
    } else {
        csv::QuoteStyle::Necessary
    };
    let grouped = derived_csv::open_csv(
        store,
        &filename,
        description,
        job,
        derived_csv::CsvOptions {
            byte_limit: Some(GROUP_CSV_LIMIT),
            quote_style,
            ..Default::default()
        },
        |csv| {
            csv.write_record(&headers)
                .map_err(|error| AppError::Other(error.into()))?;
            write_leaves(
                csv,
                &result.nodes,
                &missing_labels,
                &mut Vec::with_capacity(result.columns.len()),
                include_times,
                job,
            )
        },
    )?;
    let source_columns = result.columns.iter().enumerate().map(|(index, id)| {
        (granularities.get(index).copied().unwrap_or_default() == GroupGranularity::Exact)
            .then_some(id)
    });
    derived_csv::finish_result(store, &source, grouped, source_columns, None, job)
}

fn append_metric_header(headers: &mut Vec<String>, label: &str) {
    let mut header = label.to_owned();
    let mut suffix = 2;
    while headers
        .iter()
        .any(|existing| existing.eq_ignore_ascii_case(&header))
    {
        header = format!("{label} ({suffix})");
        suffix += 1;
    }
    headers.push(header);
}

fn is_missing(node: &GroupTreeNode) -> bool {
    node.value.is_null() && node.label.is_empty()
}

fn sort_tree(nodes: &mut [GroupTreeNode], key: SortKey, direction: SortDirection) {
    nodes.sort_by(|left, right| {
        // Match the display's UTF-16 label ordering and its missing-value tie break.
        let names = || {
            left.label
                .encode_utf16()
                .cmp(right.label.encode_utf16())
                .then_with(|| is_missing(left).cmp(&is_missing(right)))
        };
        match key {
            SortKey::Count => direction
                .apply(left.count.cmp(&right.count))
                .then_with(names),
            SortKey::Name => direction.apply(names()),
        }
    });
    for node in nodes {
        sort_tree(&mut node.children, key, direction);
    }
}

/// CSV fields have no missing-value type. Use a marker distinct from every
/// actual group label at that level and preserve empty strings as empty fields.
fn missing_labels(nodes: &[GroupTreeNode], levels: usize) -> Vec<String> {
    fn collect<'a>(nodes: &'a [GroupTreeNode], labels: &mut [HashSet<&'a str>]) {
        let Some((level, rest)) = labels.split_first_mut() else {
            return;
        };
        for node in nodes {
            if !is_missing(node) {
                level.insert(node.label.as_str());
            }
            collect(&node.children, rest);
        }
    }
    let mut labels = vec![HashSet::new(); levels];
    collect(nodes, &mut labels);
    labels
        .iter()
        .map(|level| {
            let prefix = "(missing / null)";
            let mut marker = prefix.to_string();
            let mut suffix = 2;
            while level.contains(marker.as_str()) {
                marker = format!("{prefix} {suffix}");
                suffix += 1;
            }
            marker
        })
        .collect()
}

fn write_leaves<'a>(
    csv: &mut csv::Writer<impl Write>,
    nodes: &'a [GroupTreeNode],
    missing_labels: &'a [String],
    path: &mut Vec<&'a str>,
    include_times: bool,
    job: &JobContext,
) -> Result<(), AppError> {
    for node in nodes {
        job.check_cancelled()?;
        path.push(if is_missing(node) {
            &missing_labels[path.len()]
        } else {
            &node.label
        });
        if node.children.is_empty() {
            let count = node.count.to_string();
            let metrics = [
                count.as_str(),
                node.first.as_ref().map_or("", |event| &event.timestamp),
                node.last.as_ref().map_or("", |event| &event.timestamp),
            ];
            let metrics = if include_times {
                &metrics[..]
            } else {
                &metrics[..1]
            };
            csv.write_record(path.iter().copied().chain(metrics.iter().copied()))
                .map_err(|error| AppError::Other(error.into()))?;
        } else {
            write_leaves(
                csv,
                &node.children,
                missing_labels,
                path,
                include_times,
                job,
            )?;
        }
        path.pop();
    }
    Ok(())
}
