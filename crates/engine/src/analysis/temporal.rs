//! Native temporal values carry their unit; source strings never imply epochs.
use polars::prelude::{AnyValue, TimeUnit};

use crate::value_utils::anyvalue_text;

use super::datetime::parse_datetime_nanos;

pub(crate) fn datetime_value_nanos(value: &AnyValue<'_>) -> Option<i64> {
    match value {
        AnyValue::Null | AnyValue::Time(_) => None,
        AnyValue::Datetime(value, unit, _) | AnyValue::DatetimeOwned(value, unit, _) => value
            .checked_mul(match unit {
                TimeUnit::Nanoseconds => 1,
                TimeUnit::Microseconds => 1_000,
                TimeUnit::Milliseconds => 1_000_000,
            }),
        AnyValue::Date(days) => i64::from(*days).checked_mul(86_400_000_000_000),
        _ => anyvalue_text(value).and_then(|text| parse_datetime_nanos(text.trim())),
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
                    datetime_value_nanos(&AnyValue::Datetime(
                        timestamp,
                        unit,
                        Some(&TimeZone::UTC),
                    )),
                    expected,
                );
                assert_eq!(
                    datetime_value_nanos(&AnyValue::DatetimeOwned(
                        timestamp,
                        unit,
                        Some(Arc::new(TimeZone::UTC)),
                    )),
                    expected,
                );
            }
        }
    }
}
