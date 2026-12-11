//! Native temporal values carry their unit; source strings never imply epochs.
use polars::prelude::{AnyValue, TimeUnit};

use crate::value_utils::anyvalue_text;

use super::datetime::{parse_datetime_with_precision, DateTimeFormat};

pub(crate) fn datetime_text_with_precision(
    text: &str,
    format: Option<&DateTimeFormat>,
) -> Option<(i64, u8)> {
    match format {
        Some(format) => format.parse(text),
        None => parse_datetime_with_precision(text.trim()),
    }
}

pub(crate) fn datetime_value_nanos(
    value: &AnyValue<'_>,
    format: Option<&DateTimeFormat>,
) -> Option<i64> {
    match value {
        AnyValue::Null => None,
        AnyValue::Time(_) if format.is_none() => None,
        AnyValue::Datetime(value, unit, _) | AnyValue::DatetimeOwned(value, unit, _)
            if format.is_none() =>
        {
            value.checked_mul(match unit {
                TimeUnit::Nanoseconds => 1,
                TimeUnit::Microseconds => 1_000,
                TimeUnit::Milliseconds => 1_000_000,
            })
        }
        AnyValue::Date(days) if format.is_none() => {
            i64::from(*days).checked_mul(86_400_000_000_000)
        }
        _ => anyvalue_text(value)
            .and_then(|text| datetime_text_with_precision(&text, format))
            .map(|(nanos, _)| nanos),
    }
}

pub(super) fn datetime_value_present(value: &AnyValue<'_>) -> bool {
    match value {
        // Out-of-range native values cannot necessarily be formatted by Polars.
        AnyValue::Date(_)
        | AnyValue::Datetime(_, _, _)
        | AnyValue::DatetimeOwned(_, _, _)
        | AnyValue::Time(_) => true,
        _ => anyvalue_text(value).is_some_and(|text| !text.trim().is_empty()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use polars::prelude::TimeZone;
    use std::sync::Arc;

    #[test]
    fn owned_and_borrowed_datetimes_scale_units_without_overflow() {
        for (unit, scale) in [
            (TimeUnit::Nanoseconds, 1),
            (TimeUnit::Microseconds, 1_000),
            (TimeUnit::Milliseconds, 1_000_000),
        ] {
            for timestamp in [i64::MIN, -1, 0, 1, i64::MAX] {
                let expected = timestamp.checked_mul(scale);
                assert_eq!(
                    datetime_value_nanos(
                        &AnyValue::Datetime(timestamp, unit, Some(&TimeZone::UTC)),
                        None,
                    ),
                    expected,
                );
                assert_eq!(
                    datetime_value_nanos(
                        &AnyValue::DatetimeOwned(timestamp, unit, Some(Arc::new(TimeZone::UTC))),
                        None,
                    ),
                    expected,
                );
            }
        }
    }
}
