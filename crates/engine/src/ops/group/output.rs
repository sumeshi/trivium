use std::{cmp::Ordering, collections::HashSet, io::Write};

use serde::Deserialize;

use crate::{
    analysis::group_time::GroupGranularity,
    error::AppError,
    export::headers::{data_headers, GeneratedHeaders},
    jobs::JobContext,
    models::{CellKind, GroupSortDirection, GroupSortKey, ProjectMeta, ProjectSummary},
    store::ProjectsStore,
    value_utils::json_kind,
};

use super::{build_tree, BTreeMap, GroupTreeNode, GroupTreePayload, ResultRequest};
use crate::ops::derived_csv::{self, Field};

impl GroupSortDirection {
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
    sort_by: GroupSortKey,
    #[serde(default, rename = "groupSortDirection")]
    sort_direction: GroupSortDirection,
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
    let (source, revision, mut result) = build_tree(
        store,
        payload.groups,
        payload.expected_datetime_formats,
        job,
        super::Output::Csv,
    )?;
    sort_tree(&mut result.nodes, payload.sort_by, payload.sort_direction);
    let missing_labels = missing_labels(&result.nodes, result.columns.len());
    let (headers, fields) = group_headers(
        &source,
        &result.columns,
        &granularities,
        &missing_labels,
        include_times,
    )?;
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
    let mut grouped = derived_csv::open_csv(
        store,
        &filename,
        description,
        job,
        derived_csv::CsvOptions {
            fields: &fields,
            quote_style,
            ..Default::default()
        },
        |csv| {
            csv.write_record(&headers)
                .map_err(|error| AppError::Other(error.into()))?;
            let mut types = json_kind::column(&source).map(|_| Vec::new());
            write_leaves(
                csv,
                &result.nodes,
                &mut types,
                &missing_labels,
                &mut Vec::with_capacity(result.columns.len()),
                include_times,
                job,
            )?;
            Ok(types)
        },
    )?;
    derived_csv::inherit_fields(&mut grouped, &source, fields, job)?;
    grouped.publish(job, [&revision])
}

fn group_headers<'a>(
    source: &'a ProjectMeta,
    columns: &[String],
    granularities: &[GroupGranularity],
    missing_labels: &'a [Option<String>],
    include_times: bool,
) -> Result<(Vec<String>, Vec<Field<'a>>), AppError> {
    let mut fields = Vec::with_capacity(columns.len());
    let mut headers = Vec::with_capacity(columns.len() + 3);
    let mut generated = GeneratedHeaders::new(source);
    // Portable rules must not match a synthesized label as an original cell.
    for (index, (column, header)) in data_headers(source, Some(columns))?.into_iter().enumerate() {
        let granularity = granularities.get(index).copied().unwrap_or_default();
        let kind = match granularity {
            GroupGranularity::Exact if missing_labels[index].is_none() => {
                fields.push(Field::Original(column));
                headers.push(header.to_owned());
                continue;
            }
            GroupGranularity::Exact => "group",
            GroupGranularity::Year => "year UTC",
            GroupGranularity::Month => "month UTC",
            GroupGranularity::Day => "day UTC",
            GroupGranularity::Hour => "hour UTC",
            GroupGranularity::Minute => "minute UTC",
        };
        fields.push(Field::Group(
            column,
            granularity,
            missing_labels[index].as_deref(),
        ));
        let name = if column.needs_source_identity()
            && crate::annotation_columns::possible_annotation(header).is_none()
        {
            &column.label
        } else {
            header
        };
        headers.push(generated.grouped(name, kind));
    }
    headers.push(generated.metric("Count"));
    if include_times {
        headers.push(generated.metric("First seen"));
        headers.push(generated.metric("Last seen"));
    }
    Ok((headers, fields))
}

fn is_missing(node: &GroupTreeNode) -> bool {
    node.value_kind == Some(CellKind::Null)
}

fn compare_labels(left: &str, right: &str) -> Ordering {
    const BLOCK: usize = 16;
    let (left_blocks, _) = left.as_bytes().as_chunks::<BLOCK>();
    let (right_blocks, _) = right.as_bytes().as_chunks::<BLOCK>();
    let mut shared = 0;
    for (a, b) in left_blocks.iter().zip(right_blocks) {
        if a != b {
            // A differing ASCII byte sorts before any non-ASCII character in both encodings.
            if a.is_ascii() || b.is_ascii() {
                return a.cmp(b);
            }
            break;
        }
        shared += BLOCK;
    }
    // Equal prefixes share character boundaries, even if a block splits a character.
    let start = left.floor_char_boundary(shared);
    left[start..]
        .encode_utf16()
        .cmp(right[start..].encode_utf16())
}

fn sort_tree(nodes: &mut [GroupTreeNode], key: GroupSortKey, direction: GroupSortDirection) {
    nodes.sort_by(|left, right| {
        // Match the display's UTF-16 label ordering and its missing-value tie break.
        let names = || {
            compare_labels(&left.label, &right.label)
                .then_with(|| is_missing(left).cmp(&is_missing(right)))
                .then_with(|| left.value_kind.cmp(&right.value_kind))
        };
        match key {
            GroupSortKey::Count => direction
                .apply(left.count.cmp(&right.count))
                .then_with(names),
            GroupSortKey::Name => direction.apply(names()),
        }
    });
    for node in nodes {
        sort_tree(&mut node.children, key, direction);
    }
}

/// CSV fields have no missing-value type. Use a marker distinct from every
/// actual group label at that level and preserve empty strings as empty fields.
fn missing_labels(nodes: &[GroupTreeNode], levels: usize) -> Vec<Option<String>> {
    fn collect<'a>(nodes: &'a [GroupTreeNode], labels: &mut [HashSet<Option<&'a str>>]) {
        let Some((level, rest)) = labels.split_first_mut() else {
            return;
        };
        for node in nodes {
            level.insert((!is_missing(node)).then_some(node.label.as_str()));
            collect(&node.children, rest);
        }
    }
    let mut labels = vec![HashSet::new(); levels];
    collect(nodes, &mut labels);
    labels
        .iter()
        .map(|level| {
            if !level.contains(&None) {
                return None;
            }
            let prefix = "(missing / null)";
            let mut marker = prefix.to_string();
            let mut suffix = 2;
            while level.contains(&Some(marker.as_str())) {
                marker = format!("{prefix} {suffix}");
                suffix += 1;
            }
            Some(marker)
        })
        .collect()
}

fn write_leaves<'a>(
    csv: &mut csv::Writer<impl Write>,
    nodes: &'a [GroupTreeNode],
    types: &mut derived_csv::RowTypes,
    missing_labels: &'a [Option<String>],
    path: &mut Vec<(&'a str, u8)>,
    include_times: bool,
    job: &JobContext,
) -> Result<(), AppError> {
    for node in nodes {
        job.check_cancelled()?;
        let label = if is_missing(node) {
            missing_labels[path.len()]
                .as_deref()
                .expect("missing group has a reserved label")
        } else {
            &node.label
        };
        path.push((label, node.tag));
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
            if let Some(rows) = types {
                let mut kinds: Vec<_> = path.iter().map(|(_, tag)| *tag).collect();
                kinds.resize(path.len() + metrics.len(), json_kind::CSV);
                rows.push(kinds);
            }
            csv.write_record(
                path.iter()
                    .map(|(label, _)| *label)
                    .chain(metrics.iter().copied()),
            )
            .map_err(|error| AppError::Other(error.into()))?;
        } else {
            write_leaves(
                csv,
                &node.children,
                types,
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

#[test]
fn shared_prefixes_preserve_utf16_label_order_across_byte_boundaries() {
    for size in 0..=32 {
        let prefix = "x".repeat(size);
        for (a, b) in [("😀", "\u{e000}"), ("😀", "😁"), ("a", "é"), ("x", "xx")] {
            let left = format!("{prefix}{a}abcdefghijklmno");
            let right = format!("{prefix}{b}abcdefghijklmno");
            assert_eq!(
                compare_labels(&left, &right),
                left.encode_utf16().cmp(right.encode_utf16())
            );
        }
    }
}
