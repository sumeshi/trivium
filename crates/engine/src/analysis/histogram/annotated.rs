use std::collections::HashMap;

use polars::prelude::Series;

use crate::analysis::{
    datetime::{parse_datetime_nanos, DateTimeFormat},
    infer::{series_kind_for_rows_with_job, ColumnKind},
    temporal::{datetime_value_nanos, datetime_value_present},
};
use crate::models::FlagEntry;

use super::integer::IntegerBins;
use super::tags::TagCounts;
use super::values::{format_nanos, int_point};
use super::{Histogram, HistogramBucket, HistogramFlags, HistogramRangeInfo, RowTags};

/// Shared histogram with manual flag counts. Initial timeline focus uses a
/// bounded deterministic sample and preserves nanosecond precision.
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

#[derive(Clone, Copy)]
enum Timestamp {
    Missing,
    Invalid,
    Value(i64),
}

// Reuse parsed timestamps across automatic bounds and counting without
// retaining an unbounded point vector for large selections.
const CACHED_TIMESTAMPS: usize = 8 * 1024 * 1024 / size_of::<Timestamp>();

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
    let read = |row| {
        let cell = series.get(row).ok();
        match cell
            .as_ref()
            .and_then(|value| datetime_value_nanos(value, format))
        {
            Some(nanos) => Timestamp::Value(nanos),
            None if cell.as_ref().is_some_and(datetime_value_present) => Timestamp::Invalid,
            None => Timestamp::Missing,
        }
    };
    let mut full_min = i128::MAX;
    let mut full_max = i128::MIN;
    let mut cached = Vec::new();
    let mut suggested = None;
    let mut bounds = explicit;
    if explicit.is_none() {
        cached.reserve_exact(rows.len().min(CACHED_TIMESTAMPS));
        let mut sample = Vec::new();
        let mut random = 0x4d595df4d0f33173u64;
        let mut valid = 0;
        for (position, &row) in rows.iter().enumerate() {
            super::check_point(job, position)?;
            let point = read(row);
            if position < CACHED_TIMESTAMPS {
                cached.push(point);
            }
            let Timestamp::Value(nanos) = point else {
                continue;
            };
            let value = i128::from(nanos);
            full_min = full_min.min(value);
            full_max = full_max.max(value);
            valid += 1;
            if !focus {
                continue;
            }
            if sample.len() < 4096 {
                sample.push(value);
            } else {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                let slot = random as usize % valid;
                if slot < sample.len() {
                    sample[slot] = value;
                }
            }
        }
        if valid > 0 {
            suggested = dense_window(&mut sample, full_min, full_max);
            bounds = suggested.or(Some((full_min, full_max)));
        }
    }

    let point_at =
        |position: usize, row| cached.get(position).copied().unwrap_or_else(|| read(row));
    let bins = bounds.map(|(min, max)| IntegerBins::new(min, max, buckets));
    let mut output = output_buckets(buckets, bins.as_ref());
    let mut tags = tag_breakdown.then(|| TagCounts::new(buckets));
    let (mut missing, mut invalid, mut outside) = (0, 0, 0);
    for (position, &row) in rows.iter().enumerate() {
        super::check_point(job, position)?;
        let value = match point_at(position, row) {
            Timestamp::Missing => {
                missing += 1;
                continue;
            }
            Timestamp::Invalid => {
                invalid += 1;
                continue;
            }
            Timestamp::Value(nanos) => i128::from(nanos),
        };
        if explicit.is_some() {
            full_min = full_min.min(value);
            full_max = full_max.max(value);
        }
        let Some(index) = bins.as_ref().and_then(|bins| bins.index(value)) else {
            outside += 1;
            continue;
        };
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
    }
    let full_range = (full_min <= full_max).then(|| HistogramRangeInfo {
        min: format_nanos(full_min),
        max: format_nanos(full_max),
    });
    let tags = tags
        .map(|tags| {
            tags.finish(
                rows,
                &flags,
                |position, row| {
                    let Timestamp::Value(nanos) = point_at(position, row) else {
                        return None;
                    };
                    bins.as_ref()?.index(i128::from(nanos))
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
        auto_focused: suggested.is_some(),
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

#[cfg(test)]
mod tests {
    use super::*;
    use polars::prelude::{DataType, NamedFrom, TimeUnit};

    #[test]
    fn focused_tags_count_both_sides_of_the_timestamp_cache_and_exclude_outliers() {
        let mut times = vec![Some(100_i64); CACHED_TIMESTAMPS + 1];
        times.extend([Some(10_000), None]);
        let series = Series::new("ts".into(), times)
            .cast(&DataType::Datetime(TimeUnit::Nanoseconds, None))
            .unwrap();
        let rows: Vec<_> = (0..series.len()).rev().collect();
        let entry = FlagEntry {
            flag: "safe".into(),
            tags: vec!["inside".into()],
            memo: None,
            bookmarked: false,
        };
        let excluded = FlagEntry {
            tags: vec!["excluded".into()],
            ..entry.clone()
        };
        let result = datetime_histogram(
            "ts",
            &series,
            &rows,
            2,
            None,
            |row| match row {
                0 | CACHED_TIMESTAMPS => Some(&entry),
                _ if row > CACHED_TIMESTAMPS => Some(&excluded),
                _ => None,
            },
            true,
            true,
            None,
            &crate::jobs::JobContext::none(),
        )
        .unwrap();
        assert!(result.auto_focused);
        assert_eq!((result.outside, result.missing, result.invalid), (1, 1, 0));
        assert_eq!(result.buckets[0].flags.safe, 2);
        let tags = result.tags.unwrap();
        assert_eq!(tags.series.len(), 1);
        assert_eq!(tags.series[0].tag, "inside");
        assert_eq!(tags.series[0].counts, [2, 0]);
    }
}
