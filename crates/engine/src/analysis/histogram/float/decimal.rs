//! Equal-width decimal interpolation without binary floating-point rounding.
use crate::number::ExactNumber;

use super::budget_error;

// Retain every digit of terminating divisions for any supported bucket count
// and up to 24 additional places for recurring decimals.
const FRACTION_DIGITS: usize = 24;

struct Coefficient<'a> {
    digits: &'a [u8],
    zeroes: usize,
    sign: i32,
}

impl Coefficient<'_> {
    fn digit_at(&self, place: usize) -> i32 {
        if place < self.zeroes {
            return 0;
        }
        let offset = place - self.zeroes;
        self.digits
            .len()
            .checked_sub(offset + 1)
            .map_or(0, |index| i32::from(self.digits[index] - b'0') * self.sign)
    }
}

pub(super) struct DecimalAxis<'a> {
    min: Coefficient<'a>,
    max: Coefficient<'a>,
    exponent: i128,
    digits: usize,
}

impl<'a> DecimalAxis<'a> {
    pub(super) fn new(min: &'a ExactNumber, max: &'a ExactNumber) -> Result<Self, String> {
        let (min_negative, min_digits, min_exponent) =
            min.decimal_parts().ok_or_else(budget_error)?;
        let (max_negative, max_digits, max_exponent) =
            max.decimal_parts().ok_or_else(budget_error)?;
        let exponent = match (min_digits == b"0", max_digits == b"0") {
            (true, _) => max_exponent,
            (_, true) => min_exponent,
            _ => min_exponent.min(max_exponent),
        };
        let align = |negative, digits, scale: i128| -> Option<Coefficient<'a>> {
            let zeroes = if digits == b"0" {
                0
            } else {
                usize::try_from(scale.checked_sub(exponent)?).ok()?
            };
            Some(Coefficient {
                digits,
                zeroes,
                sign: if negative { -1 } else { 1 },
            })
        };
        let min = align(min_negative, min_digits, min_exponent).ok_or_else(budget_error)?;
        let max = align(max_negative, max_digits, max_exponent).ok_or_else(budget_error)?;
        let digits = (min.digits.len().saturating_add(min.zeroes))
            .max(max.digits.len().saturating_add(max.zeroes));
        Ok(Self {
            min,
            max,
            exponent: exponent
                .checked_sub(FRACTION_DIGITS as i128)
                .ok_or_else(budget_error)?,
            digits,
        })
    }

    pub(super) fn edge(
        &self,
        index: usize,
        buckets: usize,
        available: usize,
    ) -> Result<String, String> {
        let digits = self
            .digits
            .saturating_add(FRACTION_DIGITS + buckets.ilog10() as usize + 1);
        // The scratch digits and output string coexist. Check before filling
        // any zeroes introduced by aligning the endpoints' exponents.
        if digits.saturating_mul(2).saturating_add(128) > available {
            return Err(budget_error());
        }
        // The stored digits are least-significant first. Compute the signed
        // weighted numerator, reserving the low places for decimal division.
        let mut result = vec![0; digits];
        let mut carry = 0;
        let min_weight = (buckets - index) as i32;
        let max_weight = index as i32;
        for (place, digit) in result[FRACTION_DIGITS..].iter_mut().enumerate() {
            let value = self.min.digit_at(place) * min_weight
                + self.max.digit_at(place) * max_weight
                + carry;
            *digit = value.rem_euclid(10) as u8;
            carry = value.div_euclid(10);
        }
        let negative = carry < 0;
        if negative {
            // Convert the negative ten's-complement numerator to its magnitude.
            let mut carry = 1;
            for digit in &mut result {
                let value = 9 - *digit + carry;
                *digit = value % 10;
                carry = value / 10;
            }
        }
        let mut remainder = 0;
        for digit in result.iter_mut().rev() {
            let value = remainder * 10 + usize::from(*digit);
            *digit = (value / buckets) as u8;
            remainder = value % buckets;
        }
        decimal_label(&result, self.exponent, negative).ok_or_else(budget_error)
    }
}

fn decimal_label(digits: &[u8], exponent: i128, negative: bool) -> Option<String> {
    let Some(first) = digits.iter().position(|digit| *digit != 0) else {
        return Some("0".to_owned());
    };
    let last = digits.iter().rposition(|digit| *digit != 0)?;
    let digits = &digits[first..=last];
    let exponent = exponent.checked_add(first as i128)?;
    let point = exponent.checked_add(digits.len() as i128)?;
    let mut label = String::with_capacity(digits.len() + 48);
    if negative {
        label.push('-');
    }
    // Use a regular decimal when its written scale is reasonably short. For
    // subnormal values retain a compact exponent instead of printing zeroes.
    let plain = (-6..=32).contains(&point);
    if plain && point <= 0 {
        label.push_str("0.");
        label.extend(std::iter::repeat_n('0', (-point) as usize));
    }
    for (index, digit) in digits.iter().rev().enumerate() {
        if plain && point > 0 && index as i128 == point {
            label.push('.');
        }
        label.push(char::from(b'0' + digit));
    }
    if plain {
        label.extend(std::iter::repeat_n('0', exponent.max(0) as usize));
    } else {
        use std::fmt::Write;
        write!(label, "e{exponent}").expect("writing to a String");
    }
    Some(label)
}
