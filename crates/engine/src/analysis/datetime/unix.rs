#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnixUnit {
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds,
}

impl UnixUnit {
    const UNITS: [Self; 4] = [
        Self::Seconds,
        Self::Milliseconds,
        Self::Microseconds,
        Self::Nanoseconds,
    ];

    pub(crate) fn from_pattern(pattern: &str) -> Option<Self> {
        Self::UNITS
            .into_iter()
            .find(|unit| unit.pattern() == pattern)
    }

    pub(crate) fn pattern(self) -> &'static str {
        match self {
            Self::Seconds => "unix",
            Self::Milliseconds => "unix_ms",
            Self::Microseconds => "unix_us",
            Self::Nanoseconds => "unix_ns",
        }
    }

    pub(super) fn detect(text: &str) -> Option<Self> {
        if !matches!(text.as_bytes().first(), Some(b'1'..=b'9')) || text.len() > 20 {
            return None;
        }
        let unit = match text.split('.').next()?.len() {
            10 => Self::Seconds,
            13 => Self::Milliseconds,
            16 => Self::Microseconds,
            19 => Self::Nanoseconds,
            _ => return None,
        };
        unit.parse(text).map(|_| unit)
    }

    pub(crate) fn parse(self, text: &str) -> Option<(i64, u8)> {
        let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
        let (whole, fraction) = match unsigned.split_once('.') {
            Some((whole, digits)) if self == Self::Seconds && (1..=9).contains(&digits.len()) => {
                (whole, digits)
            }
            Some(_) => return None,
            None => (unsigned, ""),
        };
        if whole.is_empty()
            || whole.len() > 19
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|c| c.is_ascii_digit())
        {
            return None;
        }
        // Scale decimal seconds before applying the sign, including for -0.001.
        let digits = match self {
            Self::Seconds => 0,
            Self::Milliseconds => 3,
            Self::Microseconds => 6,
            Self::Nanoseconds => 9,
        };
        let mut nanos = whole.parse::<i128>().ok()? * 10i128.pow(9 - digits);
        if !fraction.is_empty() {
            nanos += fraction.parse::<i128>().ok()? * 10i128.pow(9 - fraction.len() as u32);
        }
        if text.starts_with('-') {
            nanos = -nanos;
        }
        Some((nanos.try_into().ok()?, digits as u8 + fraction.len() as u8))
    }
}
