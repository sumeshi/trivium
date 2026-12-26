use std::{collections::HashSet, fmt::Write, sync::LazyLock};

use regex::Regex;

use super::{captured_datetime, captured_datetime_in_window, UnixUnit, CLOCK, MAX_TIMESTAMP_BYTES};
use crate::error::AppError;

#[derive(Debug, Clone)]
pub(crate) enum DateTimeFormat {
    Pattern(Regex),
    Unix(UnixUnit),
    Syslog { year: i32, month: u32 },
}

static SYSLOG: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        &[
            r"\A(?P<month>[A-Za-z]{3}) +(?P<day>[0-9]{1,2}) +",
            CLOCK,
            r"\z",
        ]
        .concat(),
    )
    .unwrap()
});

enum Matcher {
    Fixed,
    OneOrTwo,
    Text(&'static str),
}

impl DateTimeFormat {
    pub(crate) fn compile(pattern: &str) -> Result<Self, AppError> {
        use Matcher::*;

        let invalid = || AppError::InvalidInput("Enter a valid date/time format.".into());
        if pattern.is_empty() || pattern.len() > MAX_TIMESTAMP_BYTES || pattern.trim() != pattern {
            return Err(invalid());
        }
        if let Some(unit) = UnixUnit::from_pattern(pattern) {
            return Ok(Self::Unix(unit));
        }
        if let Some(start) = pattern.strip_prefix("syslog:") {
            let invalid_month = || AppError::InvalidInput("Enter a start month as YYYY-MM.".into());
            let (year, month) = start.split_once('-').ok_or_else(invalid_month)?;
            if year.len() != 4 || month.len() != 2 || !month.bytes().all(|c| c.is_ascii_digit()) {
                return Err(invalid_month());
            }
            let year = year.parse().map_err(|_| invalid_month())?;
            let month = month.parse().map_err(|_| invalid_month())?;
            if !((1677, 1)..=(2262, 4)).contains(&(year, month)) || !(1..=12).contains(&month) {
                return Err(invalid_month());
            }
            return Ok(Self::Syslog { year, month });
        }
        let mut regex = String::from(r"\A");
        let mut fields = HashSet::new();
        let mut variable_digits = false;
        let mut twelve_hour = false;
        let mut quoted = false;
        let mut rest = pattern;
        while let Some(ch) = rest.chars().next() {
            if let Some(next) = rest.strip_prefix("''") {
                variable_digits = false;
                regex.push('\'');
                rest = next;
                continue;
            }
            if ch == '\'' {
                quoted = !quoted;
                rest = &rest[1..];
                continue;
            }
            if quoted || !ch.is_ascii_alphabetic() || ch == 'T' {
                variable_digits &= ch.is_ascii_digit();
                let (literal, next) = rest.split_at(ch.len_utf8());
                regex.push_str(&regex::escape(literal));
                rest = next;
                continue;
            }
            let width = rest.bytes().take_while(|byte| *byte == ch as u8).count();
            let (field, matcher) = match (ch, width) {
                ('y', 2 | 4) => ("year", Fixed),
                ('M', 1) => ("month", OneOrTwo),
                ('M', 2) => ("month", Fixed),
                ('M', 3) => ("month", Text(r"[A-Za-z]{3}")),
                // May is the only three-letter full English month name.
                ('M', 4) => ("month", Text(r"[A-Za-z]{4,9}|(?i:May)")),
                ('d', 1) => ("day", OneOrTwo),
                ('d', 2) => ("day", Fixed),
                ('E', 3) => ("weekday", Text(r"[A-Za-z]{3}")),
                ('E', 4) => (
                    "weekday",
                    Text(r"(?i:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)"),
                ),
                ('H' | 'h', 1) => ("hour", OneOrTwo),
                ('H' | 'h', 2) => ("hour", Fixed),
                ('a', 1) => ("period", Text(r"(?i:AM|PM)")),
                ('m', 1) => ("minute", OneOrTwo),
                ('m', 2) => ("minute", Fixed),
                ('s', 1) => ("second", OneOrTwo),
                ('s', 2) => ("second", Fixed),
                ('S', 1..=9) => ("fraction", Fixed),
                ('Z', 1) => ("zone", Text(r"(?i:Z|UTC|GMT)|[+-][0-9]{2}:?[0-9]{2}")),
                _ => {
                    return Err(AppError::InvalidInput(format!(
                        "Unknown format token: {}.",
                        &rest[..width]
                    )))
                }
            };
            if !fields.insert(field) {
                return Err(AppError::InvalidInput(format!(
                    "The format repeats the {field} field."
                )));
            }
            twelve_hour |= ch == 'h';
            write!(regex, "(?P<{field}>").unwrap();
            match matcher {
                Fixed => write!(regex, "[0-9]{{{width}}}").unwrap(),
                OneOrTwo => {
                    // In "Md", 111 could mean January 11 or November 1.
                    if variable_digits {
                        return Err(AppError::InvalidInput(
                            "Separate variable-width numbers or use two-digit fields.".into(),
                        ));
                    }
                    variable_digits = true;
                    regex.push_str("[0-9]{1,2}");
                }
                Text(text) => {
                    variable_digits = false;
                    regex.push_str(text);
                }
            }
            regex.push(')');
            rest = &rest[width..];
        }
        if quoted {
            return Err(AppError::InvalidInput(
                "Close the quoted literal with a single quote.".into(),
            ));
        }
        if !["year", "month", "day"]
            .iter()
            .all(|field| fields.contains(field))
        {
            return Err(AppError::InvalidInput(
                "Include a year, month and day.".into(),
            ));
        }
        if twelve_hour != fields.contains("period") {
            return Err(AppError::InvalidInput(
                "Use h or hh with a (AM/PM), or H or HH for 24-hour time.".into(),
            ));
        }
        if fields.contains("hour") != fields.contains("minute")
            || (fields.contains("second") && !fields.contains("hour"))
            || (fields.contains("fraction") && !fields.contains("second"))
        {
            return Err(AppError::InvalidInput(
                "Include hours and minutes together, and seconds for fractional seconds.".into(),
            ));
        }
        regex.push_str(r"\z");
        Regex::new(&regex).map(Self::Pattern).map_err(|_| invalid())
    }

    pub(crate) fn parse(&self, source: &str) -> Option<(i64, u8)> {
        if source.len() > MAX_TIMESTAMP_BYTES {
            return None;
        }
        let text = source.trim();
        match self {
            Self::Pattern(regex) => captured_datetime(&regex.captures(text)?),
            Self::Unix(unit) => unit.parse(text),
            Self::Syslog { year, month } => {
                captured_datetime_in_window(&SYSLOG.captures(text)?, Some((*year, *month)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{format_datetime_with_precision, parse_datetime_with_precision};
    use super::*;

    #[test]
    fn unix_units_preserve_signed_nanoseconds_and_reject_lossy_values() {
        for (pattern, text, expected) in [
            ("unix", "-0.000000001", Some((-1, 9))),
            ("unix", "-9223372036.854775808", Some((i64::MIN, 9))),
            ("unix", "9223372036.854775808", None),
            ("unix", "1.0000000001", None),
            ("unix", "1e9", None),
            ("unix_ms", "-123", Some((-123_000_000, 3))),
            ("unix_ms", "123.4", None),
            ("unix_us", "123", Some((123_000, 6))),
            ("unix_ns", "9223372036854775807", Some((i64::MAX, 9))),
            ("unix_ns", "-9223372036854775809", None),
        ] {
            assert_eq!(
                DateTimeFormat::compile(pattern).unwrap().parse(text),
                expected,
                "{pattern}: {text}"
            );
        }
    }

    #[test]
    fn yearless_syslog_uses_the_supplied_window_for_leap_days() {
        let leap = "Feb 29 00:00:00";
        assert_eq!(parse_datetime_with_precision(leap), None);
        assert_eq!(
            DateTimeFormat::compile("syslog:2023-12")
                .unwrap()
                .parse(leap),
            parse_datetime_with_precision("2024-02-29")
        );
        assert_eq!(
            DateTimeFormat::compile("syslog:2024-03")
                .unwrap()
                .parse(leap),
            None
        );
        for pattern in [
            "syslog:",
            "syslog:2026-1",
            "syslog:2026-13",
            "syslog:2262-05",
        ] {
            assert!(DateTimeFormat::compile(pattern).is_err(), "{pattern}");
        }
    }

    #[test]
    fn custom_digits_period_and_weekday_use_the_source_calendar() {
        for (pattern, source, expected) in [
            ("M/d/yy H:m:s", "1/2/00 3:4:5", "2000-01-02T03:04:05Z"),
            ("yyMMddHHmmss", "691231235959", "2069-12-31T23:59:59Z"),
            ("yyMMdd", "700101", "1970-01-01"),
            ("yy-M-dd", "99-2-01", "1999-02-01"),
            (
                "EEE, M/d/yy h:m:s a Z",
                "Fri, 12/4/26 12:3:4 AM +0900",
                "2026-12-03T15:03:04Z",
            ),
            (
                "EEEE d MMM yy hh:mm a Z",
                "Friday 4 Dec 26 12:03 pm UTC",
                "2026-12-04T12:03:00Z",
            ),
            (
                "d MMM yy h:mm a Z",
                "4 DEC 26 1:30 PM GMT",
                "2026-12-04T13:30:00Z",
            ),
        ] {
            let parsed = DateTimeFormat::compile(pattern)
                .unwrap()
                .parse(source)
                .unwrap();
            assert_eq!(
                Some(parsed),
                parse_datetime_with_precision(expected),
                "{source}"
            );
        }
        for (pattern, source) in [
            ("yy-MM-dd", "2026-01-01"),
            ("yyyy-MM-dd", "0026-01-01"),
            ("MM/dd/yy HH:mm:ss", "1/02/26 03:04:05"),
            ("M/d/yy HH:mm:ss", "1/2/26 3:04:05"),
            ("M/d/yy h:mm a", "1/2/26 0:04 AM"),
            ("M/d/yy hh:mm a", "1/2/26 13:04 PM"),
            ("EEE d MMM yy", "Thu 4 Dec 26"),
            ("EEEE d MMM yy", "Fri 4 Dec 26"),
        ] {
            assert_eq!(
                DateTimeFormat::compile(pattern).unwrap().parse(source),
                None,
                "{source}"
            );
        }
        for pattern in [
            "yyMd",
            "yyMMdd Hssm",
            "yy-MM-dd h:mm",
            "yy-MM-dd H:mm a",
            "yy-MM-dd HH h:mm a",
            "yy-MM-dd yyyy",
        ] {
            assert!(DateTimeFormat::compile(pattern).is_err(), "{pattern}");
        }
    }

    #[test]
    fn custom_formats_validate_calendar_zone_and_precision() {
        let rfc = DateTimeFormat::compile("yyyy-MM-ddTHH:mm:ssZ").unwrap();
        assert_eq!(
            rfc.parse("2026-12-04T10:03:28Z"),
            parse_datetime_with_precision("2026-12-04T10:03:28Z")
        );
        let pattern = DateTimeFormat::compile("dd/MM/yyyy 'at' HH:mm:ss.SSSSSSSSS Z").unwrap();
        let (nanos, precision) = pattern
            .parse("04/12/2026 at 19:03:28.123456780 +0900")
            .unwrap();
        assert_eq!(
            format_datetime_with_precision(nanos, precision),
            "2026-12-04T10:03:28.123456780Z"
        );
        for text in [
            "31/11/2026 at 19:03:28.123456780 +0900",
            "04/12/2026 at 19:03:28.12345678 +0900",
            "04/12/2026 at 19:03:28.123456780 +0960",
            "04/12/2026 at 19:03:60.123456780 +0900",
            "04/12/2026 at 19:03:28.123456780",
        ] {
            assert_eq!(pattern.parse(text), None, "{text}");
        }
        assert_eq!(
            DateTimeFormat::compile("yyyyMMdd")
                .unwrap()
                .parse("20261204"),
            parse_datetime_with_precision("2026-12-04")
        );
        for pattern in [
            "",
            "yyy-MM-dd",
            "yyyy-MM-yyyy",
            "yyyy-MM-ddTHH",
            "yyyy-MM-dd.S",
            "yyyy-MM-dd'hello",
        ] {
            assert!(DateTimeFormat::compile(pattern).is_err(), "{pattern}");
        }
    }

    #[test]
    fn custom_english_months_and_days_respect_token_widths() {
        let short = DateTimeFormat::compile("[dd/MMM/yyyy:HH:mm:ss Z]").unwrap();
        assert_eq!(
            short.parse("[04/dEc/2026:19:03:28 +0900]"),
            parse_datetime_with_precision("2026-12-04T10:03:28Z")
        );
        for source in [
            "[4/Dec/2026:19:03:28 +0900]",
            "[04/December/2026:19:03:28 +0900]",
            "[04/XYZ/2026:19:03:28 +0900]",
            "[04/12/2026:19:03:28 +0900]",
        ] {
            assert_eq!(short.parse(source), None, "{source}");
        }
        let full = DateTimeFormat::compile("MMMM d, yyyy").unwrap();
        for (input, iso) in [
            ("dECEMBER 4, 2026", "2026-12-04"),
            ("May 14, 2026", "2026-05-14"),
            ("June 04, 2026", "2026-06-04"),
        ] {
            assert_eq!(
                full.parse(input),
                parse_datetime_with_precision(iso),
                "{input}"
            );
        }
        for input in [
            "Dec 4, 2026",
            "Sept 4, 2026",
            "June 004, 2026",
            "June 31, 2026",
        ] {
            assert_eq!(full.parse(input), None, "{input}");
        }
        for pattern in [
            "yyyy-MM-MMM-d",
            "yyyy-MMMM-MMM-d",
            "yyyy-MMM-d-dd",
            "yyyy-MMMMM-dd",
        ] {
            assert!(DateTimeFormat::compile(pattern).is_err(), "{pattern}");
        }
    }
}
