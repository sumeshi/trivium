use std::collections::HashMap;

use polars::prelude::Series;

use crate::analysis::{
    datetime::{parse_datetime_nanos, DateTimeFormat},
    infer::{series_kind_for_rows_with_job, ColumnKind},
    temporal::{datetime_value_nanos, datetime_value_present},
};
use crate::models::FlagEntry;

use super::integer::IntegerBins;
use super::tags::{add_series_counts, TagCounts};
use super::values::{format_nanos, int_point};
use super::{Histogram, HistogramBucket, HistogramFlags, HistogramRangeInfo, RowTags};

/// Shared histogram with manual flag counts. Initial timeline focus uses a
/// bounded deterministic sample; timestamps are parsed once and never rounded.
pub fn histogram_series_annotated(
    column: &str,
    series: &Series,
    rows: &[usize],
    buckets: usize,
    range: Option<(&str, &str)>,
    flags: &HashMap<usize, FlagEntry>,
    focus: bool,
) -> Result<Histogram, String> {
    super::validate_bucket_count(buckets)?;
    let job = crate::jobs::JobContext::none();
    let kind = series_kind_for_rows_with_job(series, rows, &job).map_err(|e| e.to_string())?;
    histogram_series_annotated_kind(
        column,
        series,
        rows,
        buckets,
        range,
        |row| flags.get(&row),
        focus,
        kind,
        false,
        None,
        None,
        &job,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn histogram_series_annotated_kind<'a>(
    column: &str,
    series: &Series,
    rows: &[usize],
    buckets: usize,
    range: Option<(&str, &str)>,
    flags: impl Fn(usize) -> Option<&'a FlagEntry>,
    focus: bool,
    kind: ColumnKind,
    tag_breakdown: bool,
    format: Option<&DateTimeFormat>,
    tags: Option<&[u8]>,
    job: &crate::jobs::JobContext,
) -> Result<Histogram, String> {
    let tags = RowTags::new(tags);
    if kind == ColumnKind::Datetime {
        return datetime_histogram(
            column,
            series,
            rows,
            buckets.max(1),
            range,
            flags,
            focus,
            tag_breakdown,
            format,
            job,
        );
    }
    if tag_breakdown {
        return Err("Tag breakdown requires a datetime column.".into());
    }
    if super::uses_decimal_bins(kind, range) {
        return super::float::histogram(
            column,
            series,
            rows,
            buckets.max(1),
            range,
            flags,
            kind,
            tags,
            job,
        );
    }
    let mut result =
        super::histogram_series_ranged_kind(column, series, rows, buckets, range, kind, tags, job)?;
    // The numeric stats view retains its existing bucket calculation. Count
    // flags without retaining a second vector of numeric values.
    for bucket in &mut result.buckets {
        bucket.flags = HistogramFlags::default();
    }
    if let (Some(first), Some(last)) = (result.buckets.first(), result.buckets.last()) {
        if !first.start.is_empty() {
            let min = first.start.clone();
            let max = last.end.clone();
            let bins = IntegerBins::new(
                min.parse::<i128>().map_err(|error| error.to_string())?,
                max.parse::<i128>().map_err(|error| error.to_string())?,
                result.buckets.len(),
            );
            for (position, row) in rows.iter().enumerate() {
                if position % 1024 == 0 {
                    job.check_cancelled().map_err(|e| e.to_string())?;
                }
                let index =
                    int_point(series, *row, tags.get(*row)).and_then(|point| bins.index(point));
                if let Some(index) = index {
                    add_flag(&mut result.buckets[index].flags, flags(*row));
                }
            }
        }
    }
    Ok(result)
}

pub(super) fn add_flag(counts: &mut HistogramFlags, entry: Option<&FlagEntry>) {
    let value = entry
        .map(|entry| crate::flags::normalize_flag_value(&entry.flag))
        .unwrap_or_default();
    match value.as_str() {
        "safe" => counts.safe += 1,
        "suspicious" => counts.suspicious += 1,
        "critical" => counts.critical += 1,
        _ => counts.unflagged += 1,
    }
}

fn output_buckets(buckets: usize, bins: Option<&IntegerBins>) -> Vec<HistogramBucket> {
    (0..buckets)
        .map(|index| HistogramBucket {
            start: bins
                .map(|bins| format_nanos(bins.edge(index)))
                .unwrap_or_default(),
            end: bins
                .map(|bins| format_nanos(bins.edge(index + 1)))
                .unwrap_or_default(),
            count: 0,
            flags: HistogramFlags::default(),
            end_inclusive: bins.is_none_or(|bins| bins.end_inclusive(index)),
        })
        .collect()
}

fn visit_datetime_points(
    series: &Series,
    rows: &[usize],
    format: Option<&DateTimeFormat>,
    job: &crate::jobs::JobContext,
    mut visit: impl FnMut(usize, usize, i64) -> Result<(), String>,
) -> Result<(u64, u64), String> {
    let mut missing = 0;
    let mut invalid = 0;
    for (position, &row) in rows.iter().enumerate() {
        if position.is_multiple_of(1024) {
            job.check_cancelled().map_err(|error| error.to_string())?;
        }
        let cell = series.get(row).ok();
        let Some(nanos) = cell
            .as_ref()
            .and_then(|value| datetime_value_nanos(value, format))
        else {
            if cell.as_ref().is_some_and(datetime_value_present) {
                invalid += 1;
            } else {
                missing += 1;
            }
            continue;
        };
        visit(position, row, nanos)?;
    }
    Ok((missing, invalid))
}

#[allow(clippy::too_many_arguments)]
pub(super) fn datetime_histogram<'a>(
    column: &str,
    series: &Series,
    rows: &[usize],
    buckets: usize,
    range: Option<(&str, &str)>,
    flags: impl Fn(usize) -> Option<&'a FlagEntry>,
    focus: bool,
    tag_breakdown: bool,
    format: Option<&DateTimeFormat>,
    job: &crate::jobs::JobContext,
) -> Result<Histogram, String> {
    let explicit = range
        .map(|(min, max)| {
            let parse = |text: &str| {
                parse_datetime_nanos(text.trim())
                    .map(i128::from)
                    .ok_or_else(|| format!("Invalid range bound: {text}"))
            };
            Ok::<_, String>((parse(min)?, parse(max)?))
        })
        .transpose()?;
    if explicit.is_some_and(|(min, max)| min > max) {
        return Err("Invalid range: min is greater than max.".into());
    }
    let auto_focus = focus && range.is_none();
    let mut sample = Vec::new();
    let mut random = 0x4d595df4d0f33173u64;
    let missing: u64;
    let invalid: u64;
    let mut full_min = i128::MAX;
    let mut full_max = i128::MIN;
    let mut valid_count = 0usize;
    let mut outside = 0u64;
    let mut auto_focused = false;
    let mut tags = tag_breakdown.then(|| TagCounts::new(buckets));
    let bins: Option<IntegerBins>;
    let mut output: Vec<HistogramBucket>;

    if let Some((min, max)) = explicit {
        let explicit_bins = IntegerBins::new(min, max, buckets);
        output = output_buckets(buckets, Some(&explicit_bins));
        let (counted_missing, counted_invalid) =
            visit_datetime_points(series, rows, format, job, |position, row, nanos| {
                let value = i128::from(nanos);
                full_min = full_min.min(value);
                full_max = full_max.max(value);
                valid_count += 1;
                if let Some(index) = explicit_bins.index(value) {
                    let entry = flags(row);
                    output[index].count += 1;
                    add_flag(&mut output[index].flags, entry);
                    if let Some(tags) = &mut tags {
                        tags.record(
                            index,
                            position,
                            entry.map_or(&[], |entry| entry.tags.as_slice()),
                        )?;
                    }
                } else {
                    outside += 1;
                }
                Ok(())
            })?;
        missing = counted_missing;
        invalid = counted_invalid;
        bins = Some(explicit_bins);
    } else {
        let (counted_missing, counted_invalid) =
            visit_datetime_points(series, rows, format, job, |_, _, nanos| {
                let value = i128::from(nanos);
                full_min = full_min.min(value);
                full_max = full_max.max(value);
                valid_count += 1;
                if auto_focus {
                    if sample.len() < 4096 {
                        sample.push(value);
                    } else {
                        random ^= random << 13;
                        random ^= random >> 7;
                        random ^= random << 17;
                        let slot = random as usize % valid_count;
                        if slot < sample.len() {
                            sample[slot] = value;
                        }
                    }
                }
                Ok(())
            })?;
        missing = counted_missing;
        invalid = counted_invalid;
        let suggested = (auto_focus && valid_count > 0)
            .then(|| dense_window(&mut sample, full_min, full_max))
            .flatten();
        auto_focused = suggested.is_some();
        let (min, max) = suggested.unwrap_or((full_min, full_max));
        let integer_bins = (valid_count > 0).then(|| IntegerBins::new(min, max, buckets));
        output = output_buckets(buckets, integer_bins.as_ref());
        if let Some(integer_bins) = integer_bins.as_ref() {
            visit_datetime_points(series, rows, format, job, |position, row, nanos| {
                let value = i128::from(nanos);
                if let Some(index) = integer_bins.index(value) {
                    let entry = flags(row);
                    output[index].count += 1;
                    add_flag(&mut output[index].flags, entry);
                    if let Some(tags) = &mut tags {
                        tags.record(
                            index,
                            position,
                            entry.map_or(&[], |entry| entry.tags.as_slice()),
                        )?;
                    }
                } else {
                    outside += 1;
                }
                Ok(())
            })?;
        }
        bins = integer_bins;
    }

    let full_range = (valid_count > 0).then(|| HistogramRangeInfo {
        min: format_nanos(full_min),
        max: format_nanos(full_max),
    });
    let tags = tags
        .map(|tags| {
            tags.finish(
                |lookup, tag_series| {
                    let Some(bins) = bins.as_ref() else {
                        return Ok(());
                    };
                    visit_datetime_points(series, rows, format, job, |_, row, nanos| {
                        let Some(entry) = flags(row) else {
                            return Ok(());
                        };
                        let Some(bucket) = bins.index(i128::from(nanos)) else {
                            return Ok(());
                        };
                        add_series_counts(lookup, tag_series, bucket, &entry.tags);
                        Ok(())
                    })?;
                    Ok(())
                },
                job,
            )
        })
        .transpose()?;
    Ok(Histogram {
        column: column.into(),
        kind: "datetime".into(),
        buckets: output,
        missing,
        invalid,
        outside,
        full_range,
        auto_focused,
        tags,
    })
}

fn dense_window(sample: &mut [i128], full_min: i128, full_max: i128) -> Option<(i128, i128)> {
    if sample.len() < 20 || full_min == full_max {
        return None;
    }
    sample.sort_unstable();
    let retained = (sample.len() * 95).div_ceil(100);
    let (start, end) = sample
        .windows(retained)
        .map(|window| (window[0], window[retained - 1]))
        .min_by_key(|(start, end)| end - start)?;
    let width = end - start;
    if width * 4 > full_max - full_min {
        return None;
    }
    let padding = (width / 20).max(1);
    let start = (start - padding).max(full_min);
    let end = (end + padding).min(full_max);
    (start > full_min || end < full_max).then_some((start, end))
}
