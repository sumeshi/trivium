#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnixUnit {
    Seconds,
    Milliseconds,
    Microseconds,
    Nanoseconds,
}

impl UnixUnit {
    pub(super) fn from_pattern(pattern: &str) -> Option<Self> {
        match pattern {
            "unix" => Some(Self::Seconds),
            "unix_ms" => Some(Self::Milliseconds),
            "unix_us" => Some(Self::Microseconds),
            "unix_ns" => Some(Self::Nanoseconds),
            _ => None,
        }
    }

    pub(super) fn parse(self, text: &str) -> Option<(i64, u8)> {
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
