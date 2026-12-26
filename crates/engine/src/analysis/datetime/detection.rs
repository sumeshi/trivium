use super::{DateTimeFormat, MAX_TIMESTAMP_BYTES};

/// An import can select a format only if it fits every nonblank value.
pub(crate) struct DateTimeColumn {
    formats: Vec<(String, DateTimeFormat)>,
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
        match leaf.to_ascii_lowercase().as_str() {
            "time" | "timestamp" | "@timestamp" | "_time" | "ts" | "eventtime" | "event_time"
            | "start_time" | "end_time" | "datetime" | "date and time" | "date_time" => {
                Some(Self {
                    formats: Vec::new(),
                })
            }
            _ => None,
        }
    }

    pub(crate) fn accepts(&mut self, raw: &str) -> bool {
        let text = raw.trim();
        if text.is_empty() {
            return true;
        }
        if raw.len() > MAX_TIMESTAMP_BYTES {
            return false;
        }
        if self.formats.is_empty() {
            let Some(formats) = calendar_candidates(text) else {
                return false;
            };
            self.formats = formats;
        }
        self.formats
            .retain(|(_, format)| format.parse(text).is_some());
        !self.formats.is_empty()
    }

    pub(crate) fn pattern(&self) -> Option<&str> {
        match self.formats.as_slice() {
            [(pattern, _)] => Some(pattern),
            _ => None,
        }
    }
}

// Use the same parser as a manual choice. An entirely ambiguous column
// (for example 03/04 and 04/03) keeps both candidates and gets no override.
fn calendar_candidates(text: &str) -> Option<Vec<(String, DateTimeFormat)>> {
    let (date, clock) = text.split_once(' ')?;
    let (first, rest) = date.split_once('/')?;
    let (second, last) = rest.split_once('/')?;
    if !(1..=2).contains(&first.len()) || !(1..=2).contains(&second.len()) {
        return None;
    }
    let orders: &[&str] = match last.len() {
        2 => &["M/d/yy", "d/M/yy", "yy/M/d"],
        4 => &["M/d/yyyy", "d/M/yyyy"],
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
    orders
        .iter()
        .map(|order| {
            let pattern = format!("{order} {hour}:mm:ss{fraction}{period}");
            let format = DateTimeFormat::compile(&pattern).ok()?;
            Some((pattern, format))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_two_digit_year_can_also_come_first() {
        let mut column = DateTimeColumn::new("time").unwrap();
        assert!(column.accepts("25/04/02 03:21:05"));
        assert!(column.accepts("25/04/03 03:21:05"));
        assert_eq!(column.pattern(), None);
    }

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
