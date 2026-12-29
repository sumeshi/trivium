use std::collections::HashMap;

use polars::prelude::Series;

use crate::analysis::{
    datetime::parse_datetime_nanos,
    temporal::{datetime_value_nanos, datetime_value_present},
};
use crate::{jobs::JobContext, models::FlagEntry};

use super::{
    integer::IntegerBins, tags::TagCounts, AnalysisColumn, AppError, Histogram, HistogramRangeInfo,
    HistogramSpec,
};

fn format_nanos(value: i128) -> String {
    let Ok(nanos) = i64::try_from(value) else {
        return value.to_string();
    };
    let seconds = nanos.div_euclid(1_000_000_000);
    let subsecond = nanos.rem_euclid(1_000_000_000) as u32;
    chrono::DateTime::from_timestamp(seconds, subsecond)
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%S%.f").to_string())
        .unwrap_or_else(|| value.to_string())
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

pub(super) fn histogram(
    spec: HistogramSpec<'_>,
    input: &AnalysisColumn<'_>,
    flags: &HashMap<usize, FlagEntry>,
    job: &JobContext,
) -> Result<Histogram, AppError> {
    let explicit = spec
        .range
        .map(|(min, max)| {
            let parse = |text: &str| {
                parse_datetime_nanos(text.trim())
                    .map(i128::from)
                    .ok_or_else(|| format!("Invalid range bound: {text}"))
            };
            Ok::<_, String>((parse(min)?, parse(max)?))
        })
        .transpose()
        .map_err(AppError::InvalidInput)?;
    if explicit.is_some_and(|(min, max)| min > max) {
        return Err(AppError::InvalidInput(
            "Invalid range: min is greater than max.".into(),
        ));
    }
    let read = |series: &Series, row| {
        let cell = series.get(row).ok();
        match cell
            .as_ref()
            .and_then(|value| datetime_value_nanos(value, input.datetime_format.as_ref()))
        {
            Some(nanos) => Timestamp::Value(nanos),
            None if cell.as_ref().is_some_and(datetime_value_present) => Timestamp::Invalid,
            None => Timestamp::Missing,
        }
    };
    let mut full_min = i128::MAX;
    let mut full_max = i128::MIN;
    // Automatic bounds and late top tags can both require another pass.
    let cache = input.len() <= CACHED_TIMESTAMPS && (explicit.is_none() || spec.tag_breakdown);
    let mut cached = Vec::with_capacity(if cache { input.len() } else { 0 });
    let mut points =
        |visit: &mut dyn FnMut(usize, Timestamp) -> Result<(), String>| -> Result<(), AppError> {
            if cached.is_empty() {
                input.visit(job, |cell| {
                    let point = read(cell.series, cell.row);
                    if cache {
                        cached.push(point);
                    }
                    visit(cell.source, point)
                })
            } else {
                debug_assert_eq!(cached.len(), input.len());
                for (position, (row, &point)) in input.source_rows().zip(&cached).enumerate() {
                    if position.is_multiple_of(1024) {
                        job.check_cancelled()?;
                    }
                    visit(row, point).map_err(AppError::InvalidInput)?;
                }
                job.check_cancelled()
            }
        };

    let mut suggested = None;
    let mut bounds = explicit;
    if explicit.is_none() {
        let mut sample = Vec::new();
        let mut random = 0x4d595df4d0f33173u64;
        let mut valid = 0;
        points(&mut |_, point| {
            let Timestamp::Value(nanos) = point else {
                return Ok(());
            };
            let value = i128::from(nanos);
            full_min = full_min.min(value);
            full_max = full_max.max(value);
            valid += 1;
            if !spec.focus {
                return Ok(());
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
            Ok(())
        })?;
        if valid > 0 {
            suggested = dense_window(&mut sample, full_min, full_max);
            bounds = suggested.or(Some((full_min, full_max)));
        }
    }

    let bins = bounds.map(|(min, max)| IntegerBins::new(min, max, spec.buckets));
    let mut output = bins.as_ref().map_or_else(
        || super::empty_buckets(spec.buckets),
        |bins| bins.buckets(format_nanos),
    );
    let mut tags = spec.tag_breakdown.then(|| TagCounts::new(spec.buckets));
    let (mut missing, mut invalid, mut outside) = (0, 0, 0);
    let mut position = 0;
    points(&mut |row, point| {
        position += 1;
        let value = match point {
            Timestamp::Missing => {
                missing += 1;
                return Ok(());
            }
            Timestamp::Invalid => {
                invalid += 1;
                return Ok(());
            }
            Timestamp::Value(nanos) => i128::from(nanos),
        };
        if explicit.is_some() {
            full_min = full_min.min(value);
            full_max = full_max.max(value);
        }
        let Some(index) = bins.as_ref().and_then(|bins| bins.index(value)) else {
            outside += 1;
            return Ok(());
        };
        let entry = flags.get(&row);
        output[index].record(entry);
        if let Some(tags) = &mut tags {
            tags.record(
                index,
                position,
                entry.map_or(&[], |entry| entry.tags.as_slice()),
            )?;
        }
        Ok(())
    })?;
    let full_range = (full_min <= full_max).then(|| HistogramRangeInfo {
        min: format_nanos(full_min),
        max: format_nanos(full_max),
    });
    let tags = tags
        .map(|tags| {
            tags.finish(
                |record| {
                    points(&mut |row, point| {
                        if let (Timestamp::Value(nanos), Some(entry)) = (point, flags.get(&row)) {
                            if let Some(index) =
                                bins.as_ref().and_then(|bins| bins.index(i128::from(nanos)))
                            {
                                record(index, &entry.tags);
                            }
                        }
                        Ok(())
                    })
                },
                job,
            )
        })
        .transpose()?;
    Ok(Histogram {
        column: spec.column.into(),
        kind: spec.kind.as_str().into(),
        buckets: output,
        missing,
        invalid,
        outside,
        full_range,
        auto_focused: suggested.is_some(),
        tags,
        annotation_snapshot: None,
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
        let flags = HashMap::from([
            (0, entry.clone()),
            (CACHED_TIMESTAMPS, entry),
            (CACHED_TIMESTAMPS + 1, excluded),
        ]);
        for (selection, included) in [(&rows[..CACHED_TIMESTAMPS], 1), (&rows[..], 2)] {
            let result = HistogramSpec {
                column: "ts",
                kind: crate::analysis::ColumnKind::Datetime,
                buckets: 2,
                range: None,
                focus: true,
                tag_breakdown: true,
            }
            .build(
                &AnalysisColumn::series(&series, selection),
                &flags,
                &JobContext::none(),
            )
            .unwrap();
            assert!(result.auto_focused);
            assert_eq!((result.outside, result.missing, result.invalid), (1, 1, 0));
            assert_eq!(result.buckets[0].flags.safe, included);
            let tags = result.tags.unwrap();
            assert_eq!(tags.series.len(), 1);
            assert_eq!(tags.series[0].tag, "inside");
            assert_eq!(tags.series[0].counts, [included, 0]);
        }
    }
}
