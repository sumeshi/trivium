//! Unambiguous source spellings share one exact, nanosecond comparison key.
use std::sync::LazyLock;

use chrono::{Datelike, FixedOffset, Month, NaiveDate, SecondsFormat, Weekday};
use regex::{Captures, Regex};

const MAX_TIMESTAMP_BYTES: usize = 160;

static YEAR_FIRST: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
    r"\A(?P<year>[0-9]{4})(?P<sep1>[-/.])(?P<month>[0-9]{1,2})(?P<sep2>[-/.])(?P<day>[0-9]{1,2})",
    r"(?:(?:[Tt]|\s+)(?P<hour>[0-9]{1,2}):(?P<minute>[0-9]{1,2})",
    r"(?::(?P<second>[0-9]{1,2})(?:[.,](?P<fraction>[0-9]{1,9}))?)?",
    r"(?:\s*(?P<zone>[Zz]|(?i:UTC|GMT)|[+-][0-9]{2}:?[0-9]{2}))?)?\z"
)).unwrap()
});

const CLOCK: &str = concat!(
    r"(?P<hour>[0-9]{1,2}):(?P<minute>[0-9]{1,2}):(?P<second>[0-9]{1,2})",
    r"(?:[.,](?P<fraction>[0-9]{1,9}))?"
);

fn named_month_date(prefix: &str) -> Regex {
    Regex::new(
        &[
            r"\A",
            prefix,
            r"(?P<year>[0-9]{4})(?:\s+",
            CLOCK,
            r"(?:\s+(?P<zone>[Zz]|(?i:UTC|GMT)|[+-][0-9]{2}:?[0-9]{2}))?)?\z",
        ]
        .concat(),
    )
    .unwrap()
}

static DAY_FIRST: LazyLock<Regex> = LazyLock::new(|| {
    named_month_date(concat!(
        r"(?:(?P<weekday>(?i:Mon|Tue|Wed|Thu|Fri|Sat|Sun)),\s+)?",
        r"(?P<day>[0-9]{1,2})\s+(?P<month>[A-Za-z]{3,9})\s+"
    ))
});

static DASHED_DAY_FIRST: LazyLock<Regex> =
    LazyLock::new(|| named_month_date(r"(?P<day>[0-9]{1,2})-(?P<month>[A-Za-z]{3,9})-"));

static MONTH_FIRST: LazyLock<Regex> =
    LazyLock::new(|| named_month_date(r"(?P<month>[A-Za-z]{3,9})\s+(?P<day>[0-9]{1,2}),?\s+"));

static ASCTIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        &[
            r"\A(?P<weekday>[A-Za-z]{3})\s+(?P<month>[A-Za-z]{3})\s+(?P<day>[0-9]{1,2})\s+",
            CLOCK,
            r"\s+(?P<year>[0-9]{4})\z",
        ]
        .concat(),
    )
    .unwrap()
});

static ACCESS_LOG: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        &[
            r"\A(?P<day>[0-9]{1,2})/(?P<month>[A-Za-z]{3})/(?P<year>[0-9]{4}):",
            CLOCK,
            r"(?:\s+(?P<zone>[+-][0-9]{2}:?[0-9]{2}))?\z",
        ]
        .concat(),
    )
    .unwrap()
});

static AUDIT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\Aaudit\(([0-9]+\.[0-9]{3}):[0-9]+\):?\z").unwrap());

mod custom;
mod detection;
mod unix;
pub(crate) use custom::DateTimeFormat;
pub(crate) use detection::DateTimeColumn;
use unix::UnixUnit;

pub(crate) fn parse_datetime_nanos(text: &str) -> Option<i64> {
    parse_datetime_with_precision(text).map(|(nanos, _)| nanos)
}

pub(crate) fn format_datetime_with_precision(nanos: i64, precision: u8) -> String {
    let instant = chrono::DateTime::from_timestamp_nanos(nanos);
    if precision == 0 {
        return instant.to_rfc3339_opts(SecondsFormat::Secs, true);
    }
    let mut iso = instant.to_rfc3339_opts(SecondsFormat::Nanos, true);
    if precision < 9 {
        iso.truncate(iso.len() - 1 - usize::from(9 - precision));
        iso.push('Z');
    }
    iso
}

/// Preserve the spelling's fractional precision alongside its comparison key.
pub(crate) fn parse_datetime_with_precision(text: &str) -> Option<(i64, u8)> {
    // Do not spend format probing or allocation on a large arbitrary log cell.
    if text.len() > MAX_TIMESTAMP_BYTES {
        return None;
    }
    let text = text.trim();
    let (text, bracketed) = match text.strip_prefix('[') {
        Some(inner) => (inner.strip_suffix(']')?, true),
        None => (text, false),
    };
    let bytes = text.as_bytes();
    let year_first = bytes.len() >= 8
        && bytes[..4].iter().all(u8::is_ascii_digit)
        && matches!(bytes[4], b'-' | b'/' | b'.');
    if year_first {
        if let Some((value, precision)) = parse_iso_datetime(text) {
            if value.timestamp_subsec_nanos() < 1_000_000_000 {
                return value.timestamp_nanos_opt().map(|nanos| (nanos, precision));
            }
            return None;
        }
        let captures = YEAR_FIRST.captures(text)?;
        if (bracketed && captures.name("hour").is_none())
            || captures.name("sep1")?.as_str() != captures.name("sep2")?.as_str()
        {
            return None;
        }
        return captured_datetime(&captures);
    }
    // The shortest remaining form is "1 May 2000".
    if text.len() < 10 {
        return None;
    }
    if !bracketed && text.starts_with("audit(") {
        return UnixUnit::Seconds.parse(AUDIT.captures(text)?.get(1)?.as_str());
    }
    // Avoid probing date formats for arbitrary log cells.
    let day_digits = bytes
        .iter()
        .take(2)
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    let pattern = if day_digits > 0 {
        match text[day_digits..].chars().next()? {
            '/' => {
                let captures = ACCESS_LOG.captures(text)?;
                // HAProxy omits the offset inside its bracketed accept date.
                if !bracketed && captures.name("zone").is_none() {
                    return None;
                }
                return captured_datetime(&captures);
            }
            '-' if !bracketed => &DASHED_DAY_FIRST,
            c if !bracketed && c.is_whitespace() => &DAY_FIRST,
            _ => return None,
        }
    } else if bytes[3].is_ascii_whitespace() && text.get(..3)?.parse::<Weekday>().is_ok() {
        &ASCTIME
    } else if bracketed {
        return None;
    } else if bytes[3] == b',' {
        &DAY_FIRST
    } else {
        text.get(..3)?.parse::<Month>().ok()?;
        &MONTH_FIRST
    };
    captured_datetime(&pattern.captures(text)?)
}

fn parse_iso_datetime(text: &str) -> Option<(chrono::DateTime<FixedOffset>, u8)> {
    // Chrono truncates excess fractional digits. Check precision before parsing.
    let (precision, zone_start) = match text.as_bytes().get(19..) {
        Some([b'.', fraction @ ..]) => {
            let digits = fraction.iter().take_while(|b| b.is_ascii_digit()).count();
            if !(1..=9).contains(&digits) {
                return None;
            }
            (digits as u8, 20 + digits)
        }
        _ => (0, 19),
    };
    // Apply the same UTC default as the flexible parser without allocating.
    let mut utc = [b'Z'; 30];
    let input = if text.len() == zone_start {
        utc[..zone_start].copy_from_slice(text.as_bytes());
        std::str::from_utf8(&utc[..=zone_start]).ok()?
    } else {
        text
    };
    Some((chrono::DateTime::parse_from_rfc3339(input).ok()?, precision))
}

fn number(captures: &Captures<'_>, name: &str) -> Option<u32> {
    captures.name(name)?.as_str().parse().ok()
}

fn captured_datetime(captures: &Captures<'_>) -> Option<(i64, u8)> {
    captured_datetime_in_window(captures, None)
}

fn captured_datetime_in_window(
    captures: &Captures<'_>,
    start: Option<(i32, u32)>,
) -> Option<(i64, u8)> {
    let month = captures.name("month")?.as_str();
    let month = match month.parse::<u32>() {
        Ok(number) => number,
        Err(_) => month.parse::<Month>().ok()?.number_from_month(),
    };
    let year = if let Some((year, start_month)) = start {
        year + i32::from(month < start_month)
    } else {
        let raw = captures.name("year")?.as_str();
        let mut year = raw.parse::<i32>().ok()?;
        if raw.len() == 2 {
            // Match Chrono's fixed %y window, independent of when the project is opened.
            year += if year < 70 { 2000 } else { 1900 };
        }
        year
    };
    let date = NaiveDate::from_ymd_opt(year, month, number(captures, "day")?)?;
    if let Some(day) = captures.name("weekday") {
        if day.as_str().parse::<Weekday>().ok()? != date.weekday() {
            return None;
        }
    }
    let mut hour = number(captures, "hour").unwrap_or(0);
    if let Some(period) = captures.name("period") {
        if !(1..=12).contains(&hour) {
            return None;
        }
        hour = hour % 12
            + if period.as_str().eq_ignore_ascii_case("PM") {
                12
            } else {
                0
            };
    }
    let minute = number(captures, "minute").unwrap_or(0);
    let second = number(captures, "second").unwrap_or(0);
    // Leap-second interpretation requires an explicit policy; never flatten
    // one into the following minute or silently discard fractional precision.
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let fraction = captures
        .name("fraction")
        .map(|value| value.as_str())
        .unwrap_or("");
    let nanos = if fraction.is_empty() {
        0
    } else {
        fraction
            .parse::<u32>()
            .ok()?
            .checked_mul(10u32.pow(9 - fraction.len() as u32))?
    };
    let naive = date.and_hms_nano_opt(hour, minute, second, nanos)?;
    let zone = captures
        .name("zone")
        .map(|value| value.as_str())
        .unwrap_or("Z");
    let seconds = if zone.starts_with('+') || zone.starts_with('-') {
        let compact = zone.replace(':', "");
        let hour = compact[1..3].parse::<i32>().ok()?;
        let minute = compact[3..5].parse::<i32>().ok()?;
        if hour > 23 || minute > 59 {
            return None;
        }
        (hour * 3600 + minute * 60) * if compact.starts_with('-') { -1 } else { 1 }
    } else {
        0
    };
    let offset = FixedOffset::east_opt(seconds)?;
    naive
        .and_local_timezone(offset)
        .single()?
        .timestamp_nanos_opt()
        .map(|nanos| (nanos, fraction.len() as u8))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Fixture {
        input: String,
        iso: Option<String>,
    }

    #[test]
    fn source_fraction_precision_survives_zero_and_trailing_zero_seconds() {
        let whole = parse_datetime_nanos("2026-11-14T03:04:05Z").unwrap();
        for precision in 1..=9 {
            let zero = "0".repeat(precision);
            assert_eq!(
                format_datetime_with_precision(whole, precision as u8),
                format!("2026-11-14T03:04:05.{zero}Z")
            );
            for source in [
                format!("2026-11-14 03:04:05.{zero}"),
                format!("2026-11-14T12:04:05.{zero}+09:00"),
                format!("2026/11/14 03:04:05,{zero} UTC"),
                format!("Sat, 14 Nov 2026 03:04:05.{zero} GMT"),
                format!("November 14, 2026 03:04:05.{zero}"),
                format!("[14/Nov/2026:12:04:05.{zero} +0900]"),
            ] {
                assert_eq!(
                    parse_datetime_with_precision(&source),
                    Some((whole, precision as u8)),
                    "{source}"
                );
            }
        }
        assert_eq!(
            parse_datetime_with_precision("2026-11-14T03:04:05.1200000Z"),
            Some((whole + 120_000_000, 7))
        );
        for source in ["2026-11-14T03:04:05Z", "2026-11-14T03:04:05"] {
            assert_eq!(parse_datetime_with_precision(source), Some((whole, 0)));
        }
        assert_eq!(
            parse_datetime_with_precision("2026-11-14T03:04:05.1234567890"),
            None
        );
        assert_eq!(
            format_datetime_with_precision(whole, 0),
            "2026-11-14T03:04:05Z"
        );
        assert_eq!(
            format_datetime_with_precision(-880_000_000, 7),
            "1969-12-31T23:59:59.1200000Z"
        );
    }

    #[test]
    fn shared_source_datetime_fixtures_match_exact_instants_or_reject_without_guessing() {
        let fixtures: Vec<Fixture> = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/datetime_formats.json"
        ))
        .unwrap();
        for fixture in fixtures {
            let expected = fixture.iso.as_deref().map(|text| {
                chrono::DateTime::parse_from_rfc3339(text)
                    .unwrap()
                    .timestamp_nanos_opt()
                    .unwrap()
            });
            assert_eq!(
                parse_datetime_nanos(&fixture.input),
                expected,
                "{}",
                fixture.input
            );
        }
    }

    #[test]
    fn large_and_obviously_nondatetime_cells_do_not_probe_formats() {
        assert!(parse_datetime_nanos(&"2026-11-14 ".repeat(10_000)).is_none());
        for source in [
            "powershell.exe",
            "1234567890123456",
            "C:\\Windows\\Temp",
            "00123",
            "1.5",
        ] {
            assert!(parse_datetime_nanos(source).is_none(), "{source}");
        }
    }
}
