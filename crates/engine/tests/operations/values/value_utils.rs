use polars::prelude::{AnyValue, NamedFrom, Series, TimeUnit};
use trivium_engine::value_utils::anyvalue_to_search_string;

#[test]
fn anyvalue_to_search_string_converts_scalar_variants() {
    for (value, expected) in [
        (AnyValue::Boolean(true), "true"),
        (AnyValue::Boolean(false), "false"),
        (AnyValue::Int8(-8), "-8"),
        (AnyValue::Int16(-16), "-16"),
        (AnyValue::Int32(-32), "-32"),
        (AnyValue::Int64(1_234_567_890_123), "1234567890123"),
        (AnyValue::UInt8(8), "8"),
        (AnyValue::UInt16(16), "16"),
        (AnyValue::UInt32(32), "32"),
        (AnyValue::UInt64(42), "42"),
        (AnyValue::Float32(1.5), "1.5"),
        (AnyValue::Float64(2.25), "2.25"),
        (AnyValue::String("hello"), "hello"),
        (AnyValue::StringOwned("owned".into()), "owned"),
    ] {
        assert_eq!(
            anyvalue_to_search_string(&value).as_deref(),
            Some(expected),
            "{value:?}"
        );
    }
    assert_eq!(anyvalue_to_search_string(&AnyValue::Null), None);
}

#[test]
fn anyvalue_to_search_string_preserves_temporal_precision() {
    for (value, expected) in [
        (AnyValue::Date(0), "1970-01-01"),
        (AnyValue::Time(0), "00:00:00"),
        (
            AnyValue::Datetime(0, TimeUnit::Milliseconds, None),
            "1970-01-01 00:00:00",
        ),
        (
            AnyValue::Datetime(1_700_000_000_123_456, TimeUnit::Microseconds, None),
            "2023-11-14 22:13:20.123456",
        ),
        (
            AnyValue::Datetime(1_700_000_000_123_456_789, TimeUnit::Nanoseconds, None),
            "2023-11-14 22:13:20.123456789",
        ),
    ] {
        assert_eq!(
            anyvalue_to_search_string(&value).as_deref(),
            Some(expected),
            "{value:?}"
        );
    }
}

#[test]
fn anyvalue_to_search_string_joins_list_values_with_commas() {
    for (values, expected) in [
        (Series::new("values".into(), &[1i32, 2, 3]), Some("1,2,3")),
        (
            Series::new("values".into(), &[Some(1i32), None, Some(3i32)]),
            Some("1,3"),
        ),
        (Series::new("values".into(), &[] as &[i32]), None),
    ] {
        assert_eq!(
            anyvalue_to_search_string(&AnyValue::List(values)).as_deref(),
            expected
        );
    }
}
