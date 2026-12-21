use polars::prelude::*;

use crate::{
    condition::{eval::PreparedCondition, GroupKind, PreparedNode},
    error::AppError,
    jobs::JobContext,
};

use super::{formats::SourceInputs, EVAL_BATCH_ROWS};

/// A single exact comparison binds one column. Only matching text needs
/// a type check, and nulls become false before negating the predicate.
pub(super) fn evaluate_exact(
    node: &PreparedNode,
    required: &[(&str, &Series)],
    df: &DataFrame,
    inputs: &SourceInputs,
    row_offset: usize,
    eligible: Option<&[bool]>,
    job: &JobContext,
) -> Result<Option<Vec<bool>>, AppError> {
    let ([(_name, series)], Some(exact)) = (required, node.exact_text_comparison()) else {
        return Ok(None);
    };
    let Ok(strings) = series.str() else {
        return Ok(None);
    };
    job.check_cancelled()?;
    let mut mask: Vec<bool> = if let Some(value) = exact.condition.single_value() {
        strings
            .equal(value)
            .iter()
            .map(Option::unwrap_or_default)
            .collect()
    } else {
        let mut mask = Vec::with_capacity(df.height());
        for (index, cell) in strings.iter().enumerate() {
            if index.is_multiple_of(EVAL_BATCH_ROWS) {
                job.check_cancelled()?;
            }
            mask.push(
                eligible.is_none_or(|rows| rows[index]) && exact.condition.matches_exact(cell),
            );
        }
        mask
    };
    if let Some(kinds) = exact.kinds {
        let mut inputs = inputs.bind(df)?;
        for (index, matched) in mask.iter_mut().enumerate() {
            if index.is_multiple_of(EVAL_BATCH_ROWS) {
                job.check_cancelled()?;
            }
            if *matched && eligible.is_none_or(|rows| rows[index]) {
                let source = inputs.row(index, row_offset + index)?;
                let kind = source
                    .kinds
                    .first()
                    .ok_or_else(|| AppError::Message("Missing column type information.".into()))?;
                *matched = kinds.matches_exact(Some(kind));
            }
        }
    }
    if exact.inverted {
        for matched in &mut mask {
            *matched = !*matched;
        }
    }
    if let Some(eligible) = eligible {
        for (matched, eligible) in mask.iter_mut().zip(eligible) {
            *matched &= *eligible;
        }
    }
    #[cfg(feature = "test-support")]
    crate::value_utils::record_stringified_column_count(
        _name,
        (series.len() - series.null_count()) as u64,
    );
    job.check_cancelled()?;
    Ok(Some(mask))
}

/// Reuse the same string scan for a literal and a flat AND/OR of literals.
/// Other predicates and mixed/nested groups stay with the general evaluator.
pub(super) fn evaluate(
    node: &PreparedNode,
    required: &[(&str, &Series)],
    unscoped: &[(&str, &Series)],
    rows: usize,
    eligible: Option<&[bool]>,
    job: &JobContext,
) -> Result<Option<Vec<bool>>, AppError> {
    let Some((kind, terms)) = node.contains_text_group() else {
        return Ok(None);
    };
    if !required
        .iter()
        .chain(unscoped)
        .all(|(_, series)| series.dtype() == &DataType::String)
    {
        return Ok(None);
    }
    let run = |term: &PreparedNode, active: Option<&[bool]>| {
        let (column, condition, inverted) = term.contains_text_comparison().expect("literal group");
        let source = if column.is_empty() {
            unscoped
        } else {
            std::slice::from_ref(
                required
                    .iter()
                    .find(|(name, _)| *name == column)
                    .or_else(|| {
                        required
                            .iter()
                            .find(|(name, _)| name.eq_ignore_ascii_case(column))
                    })
                    .expect("validated query column"),
            )
        };
        scan(condition, source, rows, active, job).map(|mask| (mask, inverted))
    };
    if terms.len() == 1 {
        let (mut mask, inverted) = run(&terms[0], eligible)?;
        if inverted {
            for (index, matched) in mask.iter_mut().enumerate() {
                *matched = eligible.is_none_or(|eligible| eligible[index]) && !*matched;
            }
        }
        job.check_cancelled()?;
        return Ok(Some(mask));
    }

    let mut result = if kind == GroupKind::And {
        eligible.map_or_else(|| vec![true; rows], <[bool]>::to_vec)
    } else {
        vec![false; rows]
    };
    let mut remaining = vec![false; rows];
    for term in terms {
        job.check_cancelled()?;
        let active = if kind == GroupKind::And {
            &result
        } else {
            for (index, active) in remaining.iter_mut().enumerate() {
                *active = !result[index] && eligible.is_none_or(|eligible| eligible[index]);
            }
            &remaining
        };
        if !active.iter().any(|active| *active) {
            break;
        }
        let (mask, inverted) = run(term, Some(active))?;
        for (index, child) in mask.into_iter().enumerate() {
            result[index] = if kind == GroupKind::And {
                result[index] && (child ^ inverted)
            } else {
                result[index] || (remaining[index] && (child ^ inverted))
            };
        }
    }
    job.check_cancelled()?;
    Ok(Some(result))
}

fn scan(
    condition: &PreparedCondition,
    source: &[(&str, &Series)],
    rows: usize,
    eligible: Option<&[bool]>,
    job: &JobContext,
) -> Result<Vec<bool>, AppError> {
    job.check_cancelled()?;
    let mut mask = vec![false; rows];
    // Candidate IDs live only for this decoded batch. Full scans keep the
    // sequential string iterator; selective scans do not revisit other rows.
    let selected = eligible
        .filter(|mask| mask.iter().any(|eligible| !*eligible))
        .map(|mask| {
            mask.iter()
                .enumerate()
                .filter_map(|(row, eligible)| eligible.then_some(row))
                .collect::<Vec<_>>()
        });
    let mut remaining = selected.as_ref().map_or(rows, Vec::len);
    if remaining == 0 {
        return Ok(mask);
    }
    for (_name, series) in source {
        let strings = series.str().expect("validated string column");
        let _count = if let Some(selected) = &selected {
            scan_column(
                condition,
                selected.iter().map(|row| (*row, strings.get(*row))),
                &mut mask,
                &mut remaining,
                job,
            )?
        } else {
            scan_column(
                condition,
                strings.iter().enumerate(),
                &mut mask,
                &mut remaining,
                job,
            )?
        };
        #[cfg(feature = "test-support")]
        crate::value_utils::record_stringified_column_count(_name, _count);
        if remaining == 0 {
            break;
        }
    }
    job.check_cancelled()?;
    Ok(mask)
}

fn scan_column<'a>(
    condition: &PreparedCondition,
    cells: impl Iterator<Item = (usize, Option<&'a str>)>,
    mask: &mut [bool],
    remaining: &mut usize,
    job: &JobContext,
) -> Result<u64, AppError> {
    let mut count = 0;
    for (scanned, (index, cell)) in cells.enumerate() {
        if scanned.is_multiple_of(EVAL_BATCH_ROWS) {
            job.check_cancelled()?;
        }
        if mask[index] {
            continue;
        }
        if let Some(cell) = cell {
            count += 1;
            job.check_cancelled()?;
            if condition.contains_text(Some(cell)) {
                mask[index] = true;
                *remaining -= 1;
            }
        }
    }
    Ok(count)
}
