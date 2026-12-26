use super::{DateTimeFormat, UnixUnit, MAX_TIMESTAMP_BYTES};

/// An import can select a format only if it fits every nonblank value.
pub(crate) enum DateTimeColumn {
    Pending(Option<UnixUnit>),
    Unix(UnixUnit),
    Calendar(Vec<(String, DateTimeFormat)>),
}

impl DateTimeColumn {
    pub(crate) fn new(source: &str) -> Option<Self> {
        let leaf = if source.starts_with('/') {
            source.rsplit('/').next()?
        } else {
            source
        };
        if leaf.len() > 32 {
            return None;
        }
        let hint = match leaf.to_ascii_lowercase().as_str() {
            "time" | "timestamp" | "@timestamp" | "_time" | "ts" | "eventtime" | "event_time"
            | "start_time" | "end_time" | "datetime" | "date and time" | "date_time" => None,
            "time_ms" | "timestamp_ms" => Some(UnixUnit::Milliseconds),
            "time_us" | "time_usec" | "timestamp_us" | "__realtime_timestamp" => {
                Some(UnixUnit::Microseconds)
            }
            "time_ns" | "timestamp_ns" => Some(UnixUnit::Nanoseconds),
            _ => return None,
        };
        Some(Self::Pending(hint))
    }

    pub(crate) fn accepts(&mut self, raw: &str) -> bool {
        let text = raw.trim();
        if text.is_empty() {
            return true;
        }
        if raw.len() > MAX_TIMESTAMP_BYTES {
            return false;
        }
        if let Self::Pending(hint) = self {
            if let Some(unit) = UnixUnit::detect(text) {
                if hint.is_some_and(|expected| unit != expected) {
                    return false;
                }
                *self = Self::Unix(unit);
                return true;
            }
            if hint.is_some() {
                return false;
            }
            let Some(formats) = calendar_candidates(text) else {
                return false;
            };
            *self = Self::Calendar(formats);
        }
        match self {
            Self::Unix(unit) => UnixUnit::detect(text) == Some(*unit),
            Self::Calendar(formats) => {
                formats.retain(|(_, format)| format.parse(text).is_some());
                !formats.is_empty()
            }
            Self::Pending(_) => unreachable!(),
        }
    }

    pub(crate) fn pattern(&self) -> Option<&str> {
        match self {
            Self::Unix(unit) => Some(unit.pattern()),
            Self::Calendar(formats) if formats.len() == 1 => Some(&formats[0].0),
            _ => None,
        }
    }
}

// Use the same parser as a manual choice. An entirely ambiguous column
// (for example 03/04 and 04/03) keeps both candidates and gets no override.
fn calendar_candidates(text: &str) -> Option<Vec<(String, DateTimeFormat)>> {
    let (date, clock) = text.split_once(' ')?;
    let (first, rest) = date.split_once('/')?;
    let (second, year) = rest.split_once('/')?;
    if !(1..=2).contains(&first.len()) || !(1..=2).contains(&second.len()) {
        return None;
    }
    let year = match year.len() {
        2 => "yy",
        4 => "yyyy",
        _ => return None,
    };
    let (clock, period) = clock
        .split_once(' ')
        .map_or((clock, ""), |(time, _)| (time, " a"));
    let hour = if period.is_empty() { "H" } else { "h" };
    let fraction = match clock.split_once('.') {
        None => String::new(),
        Some((_, digits)) if (1..=9).contains(&digits.len()) => {
            format!(".{}", "S".repeat(digits.len()))
        }
        _ => return None,
    };
    ["M/d", "d/M"]
        .map(|order| {
            let pattern = format!("{order}/{year} {hour}:mm:ss{fraction}{period}");
            let format = DateTimeFormat::compile(&pattern).ok()?;
            Some((pattern, format))
        })
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn day_and_month_order_requires_consistent_evidence_across_the_column() {
        let mut column = DateTimeColumn::new("/event/time").unwrap();
        assert!(column.accepts("03/04/2026 18:30:12.012345"));
        assert!(column.accepts("  "));
        assert_eq!(column.pattern(), None);
        assert!(column.accepts("14/04/2026 18:30:12.012345"));
        assert_eq!(column.pattern(), Some("d/M/yyyy H:mm:ss.SSSSSS"));
        assert!(!column.accepts("04/14/2026 18:30:12.012345"));
        assert_eq!(column.pattern(), None);
    }
}
