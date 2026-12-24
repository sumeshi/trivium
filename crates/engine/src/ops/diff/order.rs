use std::{borrow::Cow, cmp::Ordering, mem::size_of};

use super::PendingEntry;
use crate::{
    error::AppError,
    jobs::JobContext,
    models::CellKind,
    number::ExactNumber,
    ops::query::{apply_order, cancellable_order},
};
use serde_json::Value;

struct TypedKey<'a> {
    rank: u8,
    kind: CellKind,
    value: TypedValue<'a>,
}

enum TypedValue<'a> {
    Empty,
    Bool(bool),
    Number {
        exact: ExactNumber,
        raw: Cow<'a, str>,
    },
    Text(Cow<'a, str>),
}

fn raw_text<'a>(value: &'a Value) -> Cow<'a, str> {
    match value {
        Value::String(text) => Cow::Borrowed(text.as_str()),
        Value::Null => Cow::Borrowed(""),
        Value::Number(number) => Cow::Borrowed(number.as_str()),
        _ => Cow::Owned(value.to_string()),
    }
}

impl<'a> TypedKey<'a> {
    /// A semantic comparison key: kind groups first, then the value itself.
    /// Raw storage frames are only a final deterministic tie-break.
    fn new(value: &'a Value, kind: CellKind) -> Self {
        let value = match kind {
            CellKind::Missing | CellKind::Null => TypedValue::Empty,
            CellKind::Bool => match value {
                Value::Bool(flag) => TypedValue::Bool(*flag),
                _ => {
                    let raw = raw_text(value);
                    match raw.as_ref() {
                        "true" => TypedValue::Bool(true),
                        "false" => TypedValue::Bool(false),
                        _ => TypedValue::Text(raw),
                    }
                }
            },
            CellKind::Int | CellKind::Float => {
                let raw = raw_text(value);
                match ExactNumber::parse(&raw) {
                    Some(exact) => TypedValue::Number { exact, raw },
                    None => TypedValue::Text(raw),
                }
            }
            CellKind::String | CellKind::Array | CellKind::Object => {
                TypedValue::Text(raw_text(value))
            }
        };
        Self {
            rank: kind_rank(kind),
            kind,
            value,
        }
    }
}

fn kind_rank(kind: CellKind) -> u8 {
    match kind {
        CellKind::Missing => 0,
        CellKind::Null => 1,
        CellKind::Bool => 2,
        CellKind::Int | CellKind::Float => 3,
        CellKind::String => 4,
        CellKind::Array => 5,
        CellKind::Object => 6,
    }
}

fn numeric_kind_rank(kind: CellKind) -> u8 {
    match kind {
        CellKind::Int => 0,
        CellKind::Float => 1,
        _ => 2,
    }
}

fn typed_value_rank(value: &TypedValue<'_>) -> u8 {
    match value {
        TypedValue::Empty => 0,
        TypedValue::Bool(_) => 1,
        TypedValue::Number { .. } => 2,
        TypedValue::Text(_) => 3,
    }
}

fn compare_typed(left: &TypedKey<'_>, right: &TypedKey<'_>) -> Ordering {
    left.rank
        .cmp(&right.rank)
        .then_with(|| match (&left.value, &right.value) {
            (TypedValue::Empty, TypedValue::Empty) => Ordering::Equal,
            (TypedValue::Bool(left), TypedValue::Bool(right)) => left.cmp(right),
            (
                TypedValue::Number {
                    exact: left_exact,
                    raw: left_raw,
                },
                TypedValue::Number {
                    exact: right_exact,
                    raw: right_raw,
                },
            ) => left_exact
                .cmp(right_exact)
                .then_with(|| numeric_kind_rank(left.kind).cmp(&numeric_kind_rank(right.kind)))
                .then_with(|| left_raw.cmp(right_raw)),
            (TypedValue::Text(left), TypedValue::Text(right)) => left.cmp(right),
            (left, right) => typed_value_rank(left).cmp(&typed_value_rank(right)),
        })
}

fn compare_typed_keys(left: &[TypedKey<'_>], right: &[TypedKey<'_>]) -> Ordering {
    for (left, right) in left.iter().zip(right) {
        let order = compare_typed(left, right);
        if order != Ordering::Equal {
            return order;
        }
    }
    Ordering::Equal
}

pub(super) fn sort_pending_entries(
    entries: &mut [PendingEntry],
    remaining_bytes: usize,
    job: &JobContext,
) -> Result<(), AppError> {
    if entries.is_empty() {
        job.check_cancelled()?;
        return Ok(());
    }
    let width = entries[0].values.len();
    // Account for the order buffer and every materialized comparison key
    // before allocating them. The raw key budget already owns the input
    // values, so the sort scratch must fit the remaining aggregation budget.
    let order_bytes = entries
        .len()
        .saturating_mul(size_of::<usize>())
        .saturating_mul(2);
    let mut key_bytes = order_bytes;
    for (index, entry) in entries.iter().enumerate() {
        if index % 1024 == 0 {
            job.check_cancelled()?;
        }
        for (value, kind) in &entry.values {
            key_bytes = key_bytes.saturating_add(estimated_key_bytes(value, *kind));
        }
    }
    if key_bytes > remaining_bytes {
        return Err(super::budget_error());
    }
    let mut keys = Vec::with_capacity(entries.len().saturating_mul(width));
    for (index, entry) in entries.iter().enumerate() {
        if index % 1024 == 0 {
            job.check_cancelled()?;
        }
        keys.extend(
            entry
                .values
                .iter()
                .map(|(value, kind)| TypedKey::new(value, *kind)),
        );
    }
    let order = {
        let compare = |left: usize, right: usize| {
            let left_entry = &entries[left];
            let right_entry = &entries[right];
            status_rank(left_entry.status)
                .cmp(&status_rank(right_entry.status))
                .then_with(|| {
                    let left_start = left * width;
                    let right_start = right * width;
                    compare_typed_keys(
                        &keys[left_start..left_start + width],
                        &keys[right_start..right_start + width],
                    )
                })
                .then_with(|| left_entry.raw.cmp(&right_entry.raw))
        };
        cancellable_order(entries.len(), compare, || job.check_cancelled())?
    };
    drop(keys);
    job.check_cancelled()?;
    apply_order(entries, order);
    Ok(())
}

fn estimated_key_bytes(value: &Value, kind: CellKind) -> usize {
    let raw = match value {
        Value::String(text) => text.len(),
        Value::Null => 0,
        Value::Bool(_) => 5,
        Value::Number(number) => number.as_str().len(),
        Value::Array(_) | Value::Object(_) => value.to_string().len(),
    };
    // TypedKey itself, a potentially owned raw text copy, and the parsed
    // exact-number digits are all live at the same time.
    let copies = if matches!(kind, CellKind::Int | CellKind::Float) {
        3
    } else if matches!(value, Value::String(_)) {
        1
    } else {
        2
    };
    size_of::<TypedKey<'static>>()
        .saturating_add(raw.saturating_mul(copies))
        .saturating_add(64)
}

fn status_rank(status: &str) -> usize {
    match status {
        "only_a" => 0,
        "only_b" => 1,
        "changed" => 2,
        _ => 3,
    }
}
