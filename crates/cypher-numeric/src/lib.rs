use std::cmp::Ordering;

const I128_EXCLUSIVE_UPPER: f64 = (1_u128 << (i128::BITS - 1)) as f64;
const I128_INCLUSIVE_LOWER: f64 = -I128_EXCLUSIVE_UPPER;

/// An integer compared with a float's exact binary value, without rounding
/// the integer to a float. NaN has no partial ordering and is never equal.
#[derive(Clone, Copy, Debug)]
pub struct ExactInteger(pub i128);

impl PartialEq<f64> for ExactInteger {
    #[inline]
    fn eq(&self, other: &f64) -> bool {
        self.partial_cmp(other) == Some(Ordering::Equal)
    }
}

impl PartialOrd<f64> for ExactInteger {
    #[inline]
    fn partial_cmp(&self, other: &f64) -> Option<Ordering> {
        if other.is_nan() {
            return None;
        }
        if *other < I128_INCLUSIVE_LOWER {
            return Some(Ordering::Greater);
        }
        if *other >= I128_EXCLUSIVE_UPPER {
            return Some(Ordering::Less);
        }
        let truncated = *other as i128;
        Some(match self.0.cmp(&truncated) {
            Ordering::Equal if other.fract() > 0.0 => Ordering::Less,
            Ordering::Equal if other.fract() < 0.0 => Ordering::Greater,
            ordering => ordering,
        })
    }
}

impl ExactInteger {
    /// Numeric order extended to NaN for deterministic sorting: negative
    /// NaNs precede every integer, and positive NaNs follow every integer.
    #[inline]
    pub fn total_cmp(&self, other: &f64) -> Ordering {
        self.partial_cmp(other).unwrap_or_else(|| {
            if other.is_sign_negative() {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        })
    }
}

/// A float spelled the way Cypher spells one, which is Java's
/// `Double.toString`: plain decimal with at least one fractional digit for
/// magnitudes in `[1e-3, 1e7)`, otherwise `d.dddE±n`, both using the shortest
/// digits that round-trip. So `1.0`, `0.1` and `-0.0`, but `1.0E8` and
/// `1.0E21` where Rust would print `100000000` and `1e21`.
pub fn cypher_float_string(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    let magnitude = value.abs();
    if magnitude == 0.0 || (1e-3..1e7).contains(&magnitude) {
        // Rust's `Debug` is shortest round-trip and keeps a `.0`, and inside
        // this range it never switches to an exponent.
        return format!("{value:?}");
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific.split_once('e').expect("`{:e}` always writes an exponent");
    if mantissa.contains('.') {
        format!("{mantissa}E{exponent}")
    } else {
        format!("{mantissa}.0E{exponent}")
    }
}
