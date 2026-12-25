//! Fast Zero-Allocation Fixed-Offset ASCII Parsers for MySQL Text Wire Cells (`mysql::parse_ascii`).
//!
//! 100% edge-case equivalent to `str::split` / `str::parse` for negative, leap-year, fractional,
//! overflow, whitespace, and malformed inputs, while eliminating UTF-8 validation and iterator
//! overhead on the snapshot hot path.

#![forbid(unsafe_code)]

use super::types::days_from_civil_mysql;

const POW10_I64: [i64; 7] = [1, 10, 100, 1_000, 10_000, 100_000, 1_000_000];

#[inline]
fn trim_ascii_bytes(mut b: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = b.split_first() {
        if first.is_ascii_whitespace() { b = rest; } else { break; }
    }
    while let Some((&last, rest)) = b.split_last() {
        if last.is_ascii_whitespace() { b = rest; } else { break; }
    }
    b
}

#[inline]
fn has_non_ascii_edge(b: &[u8]) -> bool {
    b.first().is_some_and(|&x| x >= 0x80) || b.last().is_some_and(|&x| x >= 0x80)
}

#[inline]
fn parse_2d(a: u8, b: u8) -> Option<u32> {
    let d0 = a.wrapping_sub(b'0');
    let d1 = b.wrapping_sub(b'0');
    (d0 <= 9 && d1 <= 9).then(|| u32::from(d0) * 10 + u32::from(d1))
}

#[inline]
fn parse_4d(b: &[u8]) -> Option<i64> {
    let d0 = b[0].wrapping_sub(b'0');
    let d1 = b[1].wrapping_sub(b'0');
    let d2 = b[2].wrapping_sub(b'0');
    let d3 = b[3].wrapping_sub(b'0');
    (d0 <= 9 && d1 <= 9 && d2 <= 9 && d3 <= 9)
        .then(|| i64::from(d0) * 1000 + i64::from(d1) * 100 + i64::from(d2) * 10 + i64::from(d3))
}

#[inline]
fn parse_frac_us(frac: &[u8]) -> Option<i64> {
    let n = frac.len();
    if n == 0 || n > 6 { return None; }
    let mut v = 0i64;
    for &c in frac {
        let d = c.wrapping_sub(b'0');
        if d > 9 { return None; }
        v = v * 10 + i64::from(d);
    }
    Some(v * POW10_I64[6 - n])
}

#[inline]
fn parse_u64_untrimmed(b: &[u8]) -> Option<u64> {
    let (&first, rest) = b.split_first()?;
    let digits = if first == b'+' { rest } else { b };
    if digits.is_empty() { return None; }
    if digits.len() <= 19 {
        let mut acc = 0u64;
        for &c in digits {
            let d = c.wrapping_sub(b'0');
            if d > 9 { return None; }
            acc = acc * 10 + u64::from(d);
        }
        return Some(acc);
    }
    let mut acc = 0u64;
    for &c in digits {
        let d = c.wrapping_sub(b'0');
        if d > 9 { return None; }
        acc = acc.checked_mul(10)?.checked_add(u64::from(d))?;
    }
    Some(acc)
}

#[inline]
fn parse_i64_untrimmed(b: &[u8]) -> Option<i64> {
    let (&first, rest) = b.split_first()?;
    let (neg, digits) = match first {
        b'-' => (true, rest),
        b'+' => (false, rest),
        _ => (false, b),
    };
    if digits.is_empty() { return None; }
    if digits.len() <= 18 {
        let mut acc = 0u64;
        for &c in digits {
            let d = c.wrapping_sub(b'0');
            if d > 9 { return None; }
            acc = acc * 10 + u64::from(d);
        }
        return Some(if neg { -(acc as i64) } else { acc as i64 });
    }
    let mut acc = 0u64;
    for &c in digits {
        let d = c.wrapping_sub(b'0');
        if d > 9 { return None; }
        acc = acc.checked_mul(10)?.checked_add(u64::from(d))?;
    }
    if neg {
        let max_neg = (i64::MAX as u64) + 1;
        if acc == max_neg { Some(i64::MIN) } else if acc < max_neg { Some(-(acc as i64)) } else { None }
    } else {
        i64::try_from(acc).ok()
    }
}

#[inline]
pub(crate) fn parse_ascii_i64(raw: &[u8]) -> Option<i64> {
    let b = trim_ascii_bytes(raw);
    if has_non_ascii_edge(b) { return std::str::from_utf8(b).ok()?.trim().parse::<i64>().ok(); }
    parse_i64_untrimmed(b)
}

#[inline]
pub(crate) fn parse_ascii_i32(raw: &[u8]) -> Option<i32> {
    parse_ascii_i64(raw).and_then(|v| i32::try_from(v).ok())
}

#[inline]
pub(crate) fn parse_ascii_i16(raw: &[u8]) -> Option<i16> {
    parse_ascii_i64(raw).and_then(|v| i16::try_from(v).ok())
}

#[inline]
pub(crate) fn parse_ascii_i8(raw: &[u8]) -> Option<i8> {
    parse_ascii_i64(raw).and_then(|v| i8::try_from(v).ok())
}

#[inline]
pub(crate) fn parse_ascii_u64(raw: &[u8]) -> Option<u64> {
    let b = trim_ascii_bytes(raw);
    if has_non_ascii_edge(b) { return std::str::from_utf8(b).ok()?.trim().parse::<u64>().ok(); }
    parse_u64_untrimmed(b)
}

#[inline]
pub(crate) fn parse_ascii_u32(raw: &[u8]) -> Option<u32> {
    parse_ascii_u64(raw).and_then(|v| u32::try_from(v).ok())
}

#[inline]
pub(crate) fn parse_ascii_u16(raw: &[u8]) -> Option<u16> {
    parse_ascii_u64(raw).and_then(|v| u16::try_from(v).ok())
}

#[inline]
pub(crate) fn parse_ascii_u8(raw: &[u8]) -> Option<u8> {
    parse_ascii_u64(raw).and_then(|v| u8::try_from(v).ok())
}

#[inline]
fn parse_date_trimmed(b: &[u8]) -> Option<i32> {
    if b.len() == 10 && b[4] == b'-' && b[7] == b'-' {
        let y = parse_4d(&b[0..4])?;
        let m = parse_2d(b[5], b[6])?;
        let d = parse_2d(b[8], b[9])?;
        return days_from_civil_mysql(y, m, d);
    }
    let d1 = b.iter().position(|&c| c == b'-')?;
    let r1 = &b[d1 + 1..];
    let d2 = r1.iter().position(|&c| c == b'-')?;
    let r2 = &r1[d2 + 1..];
    if r2.contains(&b'-') { return None; }
    let y = parse_i64_untrimmed(&b[..d1])?;
    let m = u32::try_from(parse_u64_untrimmed(&r1[..d2])?).ok()?;
    let d = u32::try_from(parse_u64_untrimmed(r2)?).ok()?;
    days_from_civil_mysql(y, m, d)
}

#[inline]
pub(crate) fn parse_mysql_date_bytes(raw: &[u8]) -> Option<i32> {
    let b = trim_ascii_bytes(raw);
    if has_non_ascii_edge(b) {
        return std::str::from_utf8(b).ok().and_then(|s| parse_date_trimmed(s.trim().as_bytes()));
    }
    parse_date_trimmed(b)
}

#[inline]
fn parse_time_us_trimmed(b: &[u8]) -> Option<i64> {
    let (&first, rest) = b.split_first()?;
    let (neg, body) = match first {
        b'-' => (true, rest),
        b'+' => (false, rest),
        _ => (false, b),
    };
    if body.len() >= 8 && body[2] == b':' && body[5] == b':' {
        if body.len() == 8 {
            let (h, m, s) = (parse_2d(body[0], body[1])?, parse_2d(body[3], body[4])?, parse_2d(body[6], body[7])?);
            if m > 59 || s > 59 { return None; }
            let mag = (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(s)) * 1_000_000;
            return Some(if neg { -mag } else { mag });
        }
        if body[8] == b'.' && body.len() <= 15 {
            let (h, m, s) = (parse_2d(body[0], body[1])?, parse_2d(body[3], body[4])?, parse_2d(body[6], body[7])?);
            if m > 59 || s > 59 { return None; }
            let fus = parse_frac_us(&body[9..])?;
            let mag = (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(s)) * 1_000_000 + fus;
            return Some(if neg { -mag } else { mag });
        }
    }
    let (hms, frac) = match body.iter().position(|&c| c == b'.') {
        Some(dot) => (&body[..dot], Some(&body[dot + 1..])),
        None => (body, None),
    };
    let c1 = hms.iter().position(|&c| c == b':')?;
    let r1 = &hms[c1 + 1..];
    let c2 = r1.iter().position(|&c| c == b':')?;
    let r2 = &r1[c2 + 1..];
    if r2.contains(&b':') { return None; }
    let h = u32::try_from(parse_u64_untrimmed(&hms[..c1])?).ok()?;
    let m = u32::try_from(parse_u64_untrimmed(&r1[..c2])?).ok()?;
    let sec = u32::try_from(parse_u64_untrimmed(r2)?).ok()?;
    if h > 838 || m > 59 || sec > 59 { return None; }
    let fus = match frac { Some(f) => parse_frac_us(f)?, None => 0 };
    let mag = (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(sec)) * 1_000_000 + fus;
    Some(if neg { -mag } else { mag })
}

#[inline]
pub(crate) fn parse_mysql_time_us_bytes(raw: &[u8]) -> Option<i64> {
    let b = trim_ascii_bytes(raw);
    if has_non_ascii_edge(b) {
        return std::str::from_utf8(b).ok().and_then(|s| parse_time_us_trimmed(s.trim().as_bytes()));
    }
    parse_time_us_trimmed(b)
}

#[inline]
fn parse_timestamp_us_trimmed(b: &[u8]) -> Option<i64> {
    if b.len() >= 19 && b[4] == b'-' && b[7] == b'-' && (b[10] == b' ' || b[10] == b'T') && b[13] == b':' && b[16] == b':' {
        let body = b.strip_suffix(b"Z").unwrap_or(b);
        let fus = if body.len() == 19 {
            0i64
        } else if body.len() >= 21 && body.len() <= 26 && body[19] == b'.' {
            parse_frac_us(&body[20..])?
        } else {
            return parse_timestamp_us_fallback(b);
        };
        let (y, mo, d) = (parse_4d(&body[0..4])?, parse_2d(body[5], body[6])?, parse_2d(body[8], body[9])?);
        let (hh, mm, ss) = (parse_2d(body[11], body[12])?, parse_2d(body[14], body[15])?, parse_2d(body[17], body[18])?);
        if hh > 23 || mm > 59 || ss > 59 { return None; }
        let days = days_from_civil_mysql(y, mo, d)?;
        let us = (i64::from(hh) * 3600 + i64::from(mm) * 60 + i64::from(ss)) * 1_000_000 + fus;
        return i64::try_from(i128::from(days) * 86_400_000_000i128 + i128::from(us)).ok();
    }
    parse_timestamp_us_fallback(b)
}

fn parse_timestamp_us_fallback(b: &[u8]) -> Option<i64> {
    let sep = b.iter().position(|&c| c == b' ')
        .or_else(|| b.iter().position(|&c| c == b'T'))?;
    let (dp, mut tp) = (&b[..sep], &b[sep + 1..]);
    tp = tp.strip_suffix(b"Z").unwrap_or(tp);
    if tp.first() == Some(&b'-') { return None; }
    let days = parse_mysql_date_bytes(dp)?;
    let us = parse_mysql_time_us_bytes(tp)?;
    if !(0..86_400_000_000).contains(&us) { return None; }
    i64::try_from(i128::from(days) * 86_400_000_000i128 + i128::from(us)).ok()
}

#[inline]
pub(crate) fn parse_mysql_timestamp_us_bytes(raw: &[u8]) -> Option<i64> {
    let b = trim_ascii_bytes(raw);
    if has_non_ascii_edge(b) {
        return std::str::from_utf8(b).ok().and_then(|s| parse_timestamp_us_trimmed(s.trim().as_bytes()));
    }
    parse_timestamp_us_trimmed(b)
}

#[inline]
pub(crate) fn parse_mysql_decimal128_bytes(raw: &[u8], precision: u8, scale: i8) -> Option<i128> {
    if !(1..=38).contains(&precision) || scale < 0 || (scale as u8) > precision { return None; }
    let trimmed = trim_ascii_bytes(raw);
    if has_non_ascii_edge(trimmed) {
        return std::str::from_utf8(trimmed)
            .ok()
            .and_then(|s| parse_decimal128_trimmed(s.trim().as_bytes(), precision, scale));
    }
    parse_decimal128_trimmed(trimmed, precision, scale)
}

fn parse_decimal128_trimmed(trimmed: &[u8], precision: u8, scale: i8) -> Option<i128> {
    let (&first, rest) = trimmed.split_first()?;
    let (neg, body) = match first {
        b'-' => (true, rest),
        b'+' => (false, rest),
        _ => (false, trimmed),
    };
    let (ip, fp) = match body.iter().position(|&c| c == b'.') {
        Some(dot) => (&body[..dot], &body[dot + 1..]),
        None => (body, &[][..]),
    };
    if ip.is_empty() && fp.is_empty() { return None; }
    let sc = scale as usize;
    let mut mag = 0u128;
    for &c in ip {
        let d = c.wrapping_sub(b'0');
        if d > 9 { return None; }
        mag = mag.checked_mul(10)?.checked_add(u128::from(d))?;
    }
    for (idx, &c) in fp.iter().enumerate() {
        let d = c.wrapping_sub(b'0');
        if d > 9 { return None; }
        if idx < sc {
            mag = mag.checked_mul(10)?.checked_add(u128::from(d))?;
        } else if d != 0 {
            return None;
        }
    }
    for _ in fp.len()..sc { mag = mag.checked_mul(10)?; }
    if mag >= 10u128.pow(u32::from(precision)) { return None; }
    let signed = i128::try_from(mag).ok()?;
    Some(if neg && signed != 0 { -signed } else { signed })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal128_non_ascii_dirty_cells_return_none_without_recursion() {
        assert_eq!(parse_mysql_decimal128_bytes("€12.34".as_bytes(), 10, 2), None);
        assert_eq!(parse_mysql_decimal128_bytes("12.34元".as_bytes(), 10, 2), None);
        assert_eq!(parse_mysql_decimal128_bytes("中文".as_bytes(), 10, 2), None);
        assert_eq!(parse_mysql_decimal128_bytes("\u{00A0}12.34\u{00A0}".as_bytes(), 10, 2), Some(1234));
    }

    fn ref_parse_date(s: &str) -> Option<i32> {
        let mut p = s.trim().split('-');
        let (y, m, d) = (p.next()?.parse::<i64>().ok()?, p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?);
        if p.next().is_some() { return None; }
        days_from_civil_mysql(y, m, d)
    }

    fn ref_parse_time(s: &str) -> Option<i64> {
        let t = s.trim();
        let (neg, body) = match t.strip_prefix('-') {
            Some(r) => (true, r),
            None => (false, t.strip_prefix('+').unwrap_or(t)),
        };
        let (hms, frac) = body.split_once('.').map_or((body, None), |(l, r)| (l, Some(r)));
        let mut p = hms.split(':');
        let (h, m, sec) = (p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?);
        if p.next().is_some() || h > 838 || m > 59 || sec > 59 { return None; }
        let fus = match frac {
            None => 0i64,
            Some(f) if !f.is_empty() && f.len() <= 6 && f.bytes().all(|b| b.is_ascii_digit()) => {
                let mut v = f.parse::<i64>().ok()?;
                for _ in f.len()..6 { v *= 10; }
                v
            }
            Some(_) => return None,
        };
        let mag = (i64::from(h) * 3600 + i64::from(m) * 60 + i64::from(sec)) * 1_000_000 + fus;
        Some(if neg { -mag } else { mag })
    }

    fn ref_parse_ts(s: &str) -> Option<i64> {
        let t = s.trim();
        let (dp, tp) = t.split_once(' ').or_else(|| t.split_once('T'))?;
        let tp = tp.strip_suffix('Z').unwrap_or(tp);
        if tp.starts_with('-') { return None; }
        let days = ref_parse_date(dp)?;
        let us = ref_parse_time(tp)?;
        if !(0..86_400_000_000).contains(&us) { return None; }
        i64::try_from(i128::from(days) * 86_400_000_000i128 + i128::from(us)).ok()
    }

    #[test]
    fn fast_ascii_date_time_timestamp_and_ints_match_reference_on_all_edges() {
        for s in ["1970-01-01", "2000-02-29", "1900-02-29", "0000-00-00", "2026-12-31",
                  " 2024-02-29 ", "2024-1-5", "10000-01-01", "-2024-01-01", "2024-01-01-01",
                  "2024-13-01", "2024-04-31", "", "bad", "\u{00a0}2024-02-29\u{00a0}"] {
            assert_eq!(parse_mysql_date_bytes(s.as_bytes()), ref_parse_date(s), "date '{s}'");
        }
        for s in ["00:00:00", "23:59:59.999999", "12:34:56.7", "-838:59:59.999999", "+838:59:59",
                  "839:00:00", "-00:00:00", "1:2:3", "00:60:00", "00:00:60", "12:00:00.",
                  "12:00:00.1234567", "12:00:00:00", "", " -01:02:03.04 ", "bad"] {
            assert_eq!(parse_mysql_time_us_bytes(s.as_bytes()), ref_parse_time(s), "time '{s}'");
        }
        for s in ["1970-01-01 00:00:00", "1969-12-31 23:59:59.999999", "2026-02-28T12:34:56.5Z",
                  "2000-02-29 23:59:59.000001", "0000-00-00 00:00:00", "2024-01-01 24:00:00",
                  "2024-01-01 -00:00:00", "2024-01-01 00:00:00.1234567", "2024-1-2 3:4:5",
                  " 2024-02-29T00:00:00Z ", "bad"] {
            assert_eq!(parse_mysql_timestamp_us_bytes(s.as_bytes()), ref_parse_ts(s), "ts '{s}'");
        }
        for s in ["0", "-0", "+0", "127", "-128", "255", "-32768", "65535", "2147483647", "-2147483648",
                  "4294967295", "9223372036854775807", "-9223372036854775808", "18446744073709551615",
                  "18446744073709551616", "9223372036854775808", "-9223372036854775809",
                  " 42 ", "\u{00a0}42", "", "+", "-", "12x"] {
            assert_eq!(parse_ascii_i8(s.as_bytes()), s.trim().parse::<i8>().ok(), "i8 '{s}'");
            assert_eq!(parse_ascii_i16(s.as_bytes()), s.trim().parse::<i16>().ok(), "i16 '{s}'");
            assert_eq!(parse_ascii_i32(s.as_bytes()), s.trim().parse::<i32>().ok(), "i32 '{s}'");
            assert_eq!(parse_ascii_i64(s.as_bytes()), s.trim().parse::<i64>().ok(), "i64 '{s}'");
            assert_eq!(parse_ascii_u8(s.as_bytes()), s.trim().parse::<u8>().ok(), "u8 '{s}'");
            assert_eq!(parse_ascii_u16(s.as_bytes()), s.trim().parse::<u16>().ok(), "u16 '{s}'");
            assert_eq!(parse_ascii_u32(s.as_bytes()), s.trim().parse::<u32>().ok(), "u32 '{s}'");
            assert_eq!(parse_ascii_u64(s.as_bytes()), s.trim().parse::<u64>().ok(), "u64 '{s}'");
        }
    }
}
