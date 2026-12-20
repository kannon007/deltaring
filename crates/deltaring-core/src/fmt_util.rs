//! Shared deterministic civil-calendar (`Howard Hinnant`) and `Decimal128` formatting helpers.
//!
//! Strictly pure, `#![forbid(unsafe_code)]`, zero wall-clock reads, zero locale dependence.

/// Returns `true` if `year` is a proleptic Gregorian leap year (`year = 0` is `1 BC`).
#[inline]
pub const fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

/// Converts a proleptic Gregorian astronomical civil date (`year = 0` is `1 BC`) into
/// signed days since `1970-01-01` using Howard Hinnant's exact civil-to-days algorithm.
#[inline]
pub fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i32> {
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => if is_leap_year(year) { 29 } else { 28 },
        _ => return None,
    };
    if day < 1 || day > max_day {
        return None;
    }
    let y = if month <= 2 { year.checked_sub(1)? } else { year };
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let (m, d) = (i64::from(month), i64::from(day));
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era.checked_mul(146_097)?.checked_add(doe)?.checked_sub(719_468)?;
    i32::try_from(days).ok()
}

/// Converts signed days since `1970-01-01` back to proleptic Gregorian `(year, month, day)`.
#[inline]
pub const fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (y + if m <= 2 { 1 } else { 0 }, m, d)
}

/// Formats an Arrow `Decimal128` unscaled value with `scale` into an exact decimal string.
pub fn format_decimal128(val: i128, scale: i8) -> String {
    let sign = if val < 0 { "-" } else { "" };
    let abs = val.unsigned_abs();
    if scale <= 0 {
        let zeros = i16::from(scale).unsigned_abs() as usize;
        return format!("{sign}{abs}{}", "0".repeat(zeros));
    }
    let sc = scale as usize;
    let s = abs.to_string();
    if s.len() <= sc {
        format!("{sign}0.{}{s}", "0".repeat(sc - s.len()))
    } else {
        let split = s.len() - sc;
        format!("{sign}{}.{}", &s[..split], &s[split..])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_and_days_roundtrip_epoch_negative_and_leap_years() {
        assert_eq!(days_from_civil(1970, 1, 1), Some(0));
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(days_from_civil(1969, 12, 31), Some(-1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(days_from_civil(2000, 2, 29), Some(11_016));
        assert_eq!(civil_from_days(11_016), (2000, 2, 29));
        assert_eq!(days_from_civil(2024, 2, 29), Some(19_782));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(days_from_civil(1900, 2, 29), None);
        assert_eq!(days_from_civil(2023, 2, 29), None);
        assert_eq!(days_from_civil(2023, 0, 1), None);
        assert_eq!(days_from_civil(2023, 13, 1), None);
        assert_eq!(days_from_civil(2023, 4, 31), None);

        // Astronomical BC years (year = 0 is 1 BC, leap year in proleptic Gregorian)
        let d_bc = days_from_civil(0, 2, 29).expect("year 0 leap day");
        assert_eq!(civil_from_days(i64::from(d_bc)), (0, 2, 29));
        let d_neg = days_from_civil(-45, 3, 15).expect("46 BC");
        assert_eq!(civil_from_days(i64::from(d_neg)), (-45, 3, 15));
    }

    #[test]
    fn format_decimal128_handles_positive_zero_negative_scales_and_min() {
        assert_eq!(format_decimal128(12345, 2), "123.45");
        assert_eq!(format_decimal128(-12345, 2), "-123.45");
        assert_eq!(format_decimal128(5, 3), "0.005");
        assert_eq!(format_decimal128(-5, 3), "-0.005");
        assert_eq!(format_decimal128(0, 2), "0.00");
        assert_eq!(format_decimal128(42, 0), "42");
        assert_eq!(format_decimal128(-42, 0), "-42");
        assert_eq!(format_decimal128(5, -2), "500");
        assert_eq!(format_decimal128(-5, -2), "-500");
        assert_eq!(format_decimal128(i128::MIN, 0), i128::MIN.to_string());
    }
}
