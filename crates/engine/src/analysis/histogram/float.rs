//! Decimal axis spacing and exact membership in the displayed boundaries.
use std::mem::size_of;

use polars::prelude::Series;

use crate::{
    analysis::infer::ColumnKind,
    jobs::JobContext,
    models::{CellKind, FlagEntry},
    number::ExactNumber,
    value_utils::{bounded_text::present_text, json_kind},
};

use super::{
    annotated::add_flag, AnalysisColumn, AppError, Histogram, HistogramBucket, HistogramFlags,
};

mod decimal;
use decimal::DecimalAxis;

const MAX_BOUNDARY_BYTES: usize = 32 * 1024 * 1024;

fn budget_error() -> String {
    "Numeric histogram exceeds its 32 MiB exact boundary budget. Narrow the input values or use fewer buckets.".into()
}

struct Point {
    label: String,
    exact: ExactNumber,
}

impl Point {
    fn parse(text: &str, available: usize) -> Result<Option<Self>, String> {
        let text = text.trim();
        // Reserve before ExactNumber constructs its significant digits. Four
        // text copies cover the key, label and repeated start/end output labels.
        if estimate_bytes(text.len()) > available {
            return Err(budget_error());
        }
        let Some(exact) = ExactNumber::parse(text) else {
            return Ok(None);
        };
        Ok(Some(Self {
            label: text.into(),
            exact,
        }))
    }

    fn bytes(&self) -> usize {
        estimate_bytes(self.label.len())
    }
}

fn estimate_bytes(text: usize) -> usize {
    text.saturating_mul(4)
        .saturating_add(size_of::<Point>() + 64)
}

enum Sample {
    Missing,
    Invalid,
    Value(Point),
}

fn point_at(series: &Series, row: usize, available: usize, tag: u8) -> Result<Sample, String> {
    let Ok(value) = series.get(row) else {
        return Ok(Sample::Missing);
    };
    let Some(text) = present_text(&value, available / 4).map_err(|_| budget_error())? else {
        return Ok(Sample::Missing);
    };
    if text.trim().is_empty() {
        return Ok(Sample::Missing);
    }
    if tag != json_kind::CSV {
        let cell = json_kind::cell_kind(tag, &value).map_err(|error| error.to_string())?;
        if !matches!(cell, CellKind::Int | CellKind::Float) {
            return Ok(Sample::Invalid);
        }
    }
    Ok(Point::parse(&text, available)?.map_or(Sample::Invalid, Sample::Value))
}

fn extents(
    input: &AnalysisColumn<'_>,
    job: &JobContext,
) -> Result<Option<(Point, Point)>, AppError> {
    let mut bounds: Option<(Point, Point)> = None;
    input.visit(job, |cell| {
        let retained = bounds
            .as_ref()
            .map_or(0, |(min, max)| min.bytes() + max.bytes());
        let Sample::Value(point) = point_at(
            cell.series,
            cell.row,
            MAX_BOUNDARY_BYTES.saturating_sub(retained),
            cell.tag,
        )?
        else {
            return Ok(());
        };
        match &mut bounds {
            None => {
                let other = Point::parse(&point.label, MAX_BOUNDARY_BYTES - point.bytes())?
                    .expect("a previously parsed finite number");
                bounds = Some((point, other));
            }
            Some((min, _)) if point.exact.cmp(&min.exact).is_lt() => *min = point,
            Some((_, max)) if point.exact.cmp(&max.exact).is_gt() => *max = point,
            _ => {}
        }
        Ok(())
    })?;
    Ok(bounds)
}

struct ExactBins {
    edges: Vec<Point>,
    constant: bool,
    retained: usize,
}

impl ExactBins {
    fn new(min: Point, max: Point, buckets: usize, job: &JobContext) -> Result<Self, String> {
        if min.exact.cmp(&max.exact).is_gt() {
            return Err("Invalid range: min is greater than max.".into());
        }
        // The DTO and count buffers coexist with the edge vector. Point::bytes
        // separately reserves each label/key and their final output copies.
        let fixed = (buckets + 1)
            .saturating_mul(size_of::<Point>())
            .saturating_add(buckets.saturating_mul(size_of::<HistogramBucket>()));
        let bounds_bytes = min.bytes() + max.bytes();
        if fixed.saturating_add(bounds_bytes) > MAX_BOUNDARY_BYTES {
            return Err(budget_error());
        }
        let constant = min.exact.cmp(&max.exact).is_eq();
        let decimal_axis = (!constant && buckets > 1)
            .then(|| DecimalAxis::new(&min.exact, &max.exact))
            .transpose()?;
        let mut edges = Vec::with_capacity(buckets + 1);
        let mut retained = fixed;
        for index in 0..=buckets {
            job.check_cancelled().map_err(|error| error.to_string())?;
            let available = MAX_BOUNDARY_BYTES.saturating_sub(retained + bounds_bytes);
            let point = if index == 0 {
                Point::parse(&min.label, available)?
            } else if index == buckets {
                Point::parse(&max.label, available)?
            } else if let Some(decimal) = &decimal_axis {
                let label = decimal.edge(index, buckets, available)?;
                Point::parse(&label, available.saturating_sub(label.capacity() + 32))?
            } else {
                Point::parse(&min.label, available)?
            }
            .ok_or_else(|| {
                "Invalid range: a histogram boundary could not be represented.".to_string()
            })?;
            retained += point.bytes();
            edges.push(point);
        }
        Ok(Self {
            edges,
            constant,
            retained,
        })
    }

    fn index(&self, point: &Point) -> Option<usize> {
        if point.exact.cmp(&self.edges[0].exact).is_lt()
            || point.exact.cmp(&self.edges.last()?.exact).is_gt()
        {
            return None;
        }
        if self.constant {
            return Some(0);
        }
        // Duplicate edges denote empty intervals, exactly as their labels do.
        Some(
            self.edges
                .partition_point(|edge| !edge.exact.cmp(&point.exact).is_gt())
                .saturating_sub(1)
                .min(self.edges.len() - 2),
        )
    }

    fn empty_buckets(&self) -> Vec<HistogramBucket> {
        (0..self.edges.len() - 1)
            .map(|index| HistogramBucket {
                start: self.edges[index].label.clone(),
                end: self.edges[index + 1].label.clone(),
                count: 0,
                flags: HistogramFlags::default(),
                end_inclusive: if self.constant {
                    index == 0
                } else {
                    index + 2 == self.edges.len()
                },
            })
            .collect()
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn histogram<'a>(
    column: &str,
    input: &AnalysisColumn<'_>,
    buckets: usize,
    range: Option<(&str, &str)>,
    flags: impl Fn(usize) -> Option<&'a FlagEntry>,
    kind: ColumnKind,
    job: &JobContext,
) -> Result<Histogram, AppError> {
    let bounds = match range {
        Some((min, max)) => {
            let min = Point::parse(min, MAX_BOUNDARY_BYTES)
                .map_err(AppError::InvalidInput)?
                .ok_or_else(|| AppError::InvalidInput(format!("Invalid range bound: {min}")))?;
            let max = Point::parse(max, MAX_BOUNDARY_BYTES - min.bytes())
                .map_err(AppError::InvalidInput)?
                .ok_or_else(|| AppError::InvalidInput(format!("Invalid range bound: {max}")))?;
            Some((min, max))
        }
        None => extents(input, job)?,
    };
    let mut result = Histogram {
        column: column.into(),
        kind: kind.as_str().to_string(),
        buckets: Vec::new(),
        missing: 0,
        invalid: 0,
        outside: 0,
        full_range: None,
        auto_focused: false,
        tags: None,
        annotation_snapshot: None,
    };
    let bins = bounds
        .map(|(min, max)| ExactBins::new(min, max, buckets, job))
        .transpose()
        .map_err(AppError::InvalidInput)?;
    result.buckets = bins
        .as_ref()
        .map_or_else(|| super::empty_buckets(buckets), ExactBins::empty_buckets);
    let available =
        MAX_BOUNDARY_BYTES.saturating_sub(bins.as_ref().map_or(0, |bins| bins.retained));
    // Auto range needs a first pass for two exact extrema. Count in this pass,
    // retaining no full-column vector of parsed numbers or copied source text.
    input.visit(job, |cell| {
        let point = match point_at(cell.series, cell.row, available, cell.tag)? {
            Sample::Missing => {
                result.missing += 1;
                return Ok(());
            }
            Sample::Invalid => {
                result.invalid += 1;
                return Ok(());
            }
            Sample::Value(point) => point,
        };
        if let Some(index) = bins.as_ref().and_then(|bins| bins.index(&point)) {
            let bucket = &mut result.buckets[index];
            bucket.count += 1;
            add_flag(&mut bucket.flags, flags(cell.source));
        } else {
            result.outside += 1;
        }
        Ok(())
    })?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_source_keys_and_repeated_boundary_labels_reject_before_exceeding_the_budget() {
        let text = format!("0.{}1", "0".repeat(MAX_BOUNDARY_BYTES / 4));
        assert!(Point::parse(&text, MAX_BOUNDARY_BYTES).is_err());
        let text = format!("0.{}1", "0".repeat(4096));
        let point = || Point::parse(&text, MAX_BOUNDARY_BYTES).unwrap().unwrap();
        let job = JobContext::none();
        assert!(ExactBins::new(point(), point(), 4096, &job).is_err());
    }

    #[test]
    fn edge_generation_observes_job_cancellation() {
        let guard = crate::jobs::queue_job(crate::jobs::JobKind::Analysis, None).unwrap();
        crate::jobs::request_cancel(guard.id());
        let job = JobContext::with_job(guard, None);
        let min = Point::parse("0", MAX_BOUNDARY_BYTES).unwrap().unwrap();
        let max = Point::parse("1", MAX_BOUNDARY_BYTES).unwrap().unwrap();
        let error = ExactBins::new(min, max, 4096, &job)
            .err()
            .expect("cancelled edge generation");
        assert_eq!(error, "Cancelled.");
    }
}
