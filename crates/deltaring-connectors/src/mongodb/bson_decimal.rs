//! Full IEEE 754-2008 BID (Binary Integer Decimal) `Decimal128` Codec (`mongodb::bson_decimal`).
//!
//! Handles BOTH `comb < 24` (canonical 113-bit significands up to `10^34 - 1`) AND
//! `comb in 24..=29` (14-bit exponent at bits `60..=47` with implicit `100` non-canonical
//! significand clamped to `0` per IEEE 754-2008 §3.5.2), non-canonical significands `> 10^34 - 1`
//! clamped to `0`, negative zero, scientific/plain formatting, and `±Infinity` / `NaN`.

use deltaring_connector::ConnectorError;

/// Maximum canonical 34-digit Decimal128 significand (`10^34 - 1`).
pub const DECIMAL128_MAX_SIGNIFICAND: u128 = 9_999_999_999_999_999_999_999_999_999_999_999;
pub const DECIMAL128_EXP_BIAS: i32 = 6176;
pub const DECIMAL128_MIN_EXP: i32 = -6176;
pub const DECIMAL128_MAX_EXP: i32 = 6111;

const SIGN_MASK: u64 = 1u64 << 63;
const INF_HIGH: u64 = 0x7800_0000_0000_0000;
const NAN_HIGH: u64 = 0x7C00_0000_0000_0000;
const SIG_HIGH_MASK: u64 = 0x0001_FFFF_FFFF_FFFF;

/// Decodes 16 little-endian bytes of IEEE 754-2008 BID `Decimal128` into MongoDB Canonical
/// Extended JSON v2 `$numberDecimal` string form.
pub fn decode_decimal128_bid(bytes: [u8; 16]) -> String {
    let low = u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]);
    let high = u64::from_le_bytes([
        bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
    ]);
    let negative = (high & SIGN_MASK) != 0;
    let comb = ((high >> 58) & 0x1F) as u8;

    if comb == 31 {
        return "NaN".to_string();
    }
    if comb == 30 {
        return if negative { "-Infinity" } else { "Infinity" }.to_string();
    }

    let (exp, sig) = if comb >= 24 {
        // IEEE 754-2008 §3.5.2: G0..G1 == 11 and G2..G3 != 11 (`comb in 24..=29`).
        // 14-bit biased exponent occupies bits 60..=47 of `high`; implicit leading `100`
        // yields significand >= 2^113 > 10^34 - 1, which is non-canonical -> 0.
        let biased_exp = ((high >> 47) & 0x3FFF) as i32;
        (biased_exp - DECIMAL128_EXP_BIAS, 0u128)
    } else {
        // Standard BID (`comb < 24`): 14-bit biased exponent at bits 62..=49 of `high`,
        // 113-bit significand in `(high[48..=0] << 64) | low`.
        let biased_exp = ((high >> 49) & 0x3FFF) as i32;
        let raw_sig = (u128::from(high & SIG_HIGH_MASK) << 64) | u128::from(low);
        let clamped = if raw_sig > DECIMAL128_MAX_SIGNIFICAND { 0 } else { raw_sig };
        (biased_exp - DECIMAL128_EXP_BIAS, clamped)
    };

    format_decimal128_canonical(negative, sig, exp)
}

fn format_decimal128_canonical(negative: bool, sig: u128, exp: i32) -> String {
    let digits = sig.to_string();
    let ndigits = digits.len() as i32;
    let sci_exp = exp + (ndigits - 1);
    let prefix = if negative { "-" } else { "" };

    if exp <= 0 && sci_exp >= -6 {
        if exp == 0 {
            return format!("{prefix}{digits}");
        }
        let int_digits = ndigits + exp;
        if int_digits > 0 {
            let split = int_digits as usize;
            format!("{prefix}{}.{}", &digits[..split], &digits[split..])
        } else {
            let zeros = (-int_digits) as usize;
            format!("{prefix}0.{}{digits}", "0".repeat(zeros))
        }
    } else {
        let exp_sign = if sci_exp >= 0 { "+" } else { "" };
        if ndigits > 1 {
            format!("{prefix}{}.{}E{exp_sign}{sci_exp}", &digits[..1], &digits[1..])
        } else {
            format!("{prefix}{digits}E{exp_sign}{sci_exp}")
        }
    }
}

/// Encodes a canonical decimal string (including `±Infinity`, `NaN`, scientific notation, and
/// trailing fractional zeros) into 16 little-endian bytes of IEEE 754-2008 BID `Decimal128`.
pub fn encode_decimal128_bid(input: &str) -> Result<[u8; 16], ConnectorError> {
    if input.is_empty() {
        return Err(ConnectorError::Protocol("empty $numberDecimal string".into()));
    }
    let (negative, rest) = if let Some(r) = input.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = input.strip_prefix('+') {
        (false, r)
    } else {
        (false, input)
    };
    if rest.is_empty() {
        return Err(ConnectorError::Protocol(format!("invalid $numberDecimal '{input}'")));
    }

    if rest.eq_ignore_ascii_case("nan")
        || rest.eq_ignore_ascii_case("snan")
        || rest.eq_ignore_ascii_case("qnan")
    {
        return Ok(pack_bid(0, NAN_HIGH | if negative { SIGN_MASK } else { 0 }));
    }
    if rest.eq_ignore_ascii_case("infinity") || rest.eq_ignore_ascii_case("inf") {
        return Ok(pack_bid(0, INF_HIGH | if negative { SIGN_MASK } else { 0 }));
    }

    let (mantissa, raw_exp) = match rest.find(['e', 'E']) {
        Some(pos) => {
            let exp_s = &rest[pos + 1..];
            if exp_s.is_empty() {
                return Err(ConnectorError::Protocol(format!("missing exponent in $numberDecimal '{input}'")));
            }
            let parsed_exp: i64 = exp_s
                .parse()
                .map_err(|_| ConnectorError::Protocol(format!("invalid exponent in $numberDecimal '{input}'")))?;
            (&rest[..pos], parsed_exp)
        }
        None => (rest, 0i64),
    };

    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') {
                return Err(ConnectorError::Protocol(format!("multiple decimal points in $numberDecimal '{input}'")));
            }
            (i, f)
        }
        None => (mantissa, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(ConnectorError::Protocol(format!("invalid digits in $numberDecimal '{input}'")));
    }

    let mut digits = String::with_capacity(int_part.len() + frac_part.len());
    digits.push_str(int_part);
    digits.push_str(frac_part);
    let trimmed = digits.trim_start_matches('0');
    let mut exp = raw_exp
        .checked_sub(frac_part.len() as i64)
        .ok_or_else(|| ConnectorError::Protocol(format!("exponent underflow in $numberDecimal '{input}'")))?;

    let sig: u128 = if trimmed.is_empty() {
        if !(i64::from(DECIMAL128_MIN_EXP)..=i64::from(DECIMAL128_MAX_EXP)).contains(&exp) {
            return Err(ConnectorError::Protocol(format!("zero $numberDecimal exponent out of range: '{input}'")));
        }
        0
    } else {
        let mut sig_str = trimmed.to_string();
        while sig_str.len() > 34 && sig_str.ends_with('0') {
            sig_str.pop();
            exp += 1;
        }
        if sig_str.len() > 34 {
            return Err(ConnectorError::Protocol(format!("$numberDecimal exceeds 34 significant digits: '{input}'")));
        }
        while exp > i64::from(DECIMAL128_MAX_EXP) && sig_str.len() < 34 {
            sig_str.push('0');
            exp -= 1;
        }
        while exp < i64::from(DECIMAL128_MIN_EXP) && sig_str.ends_with('0') {
            sig_str.pop();
            exp += 1;
        }
        if !(i64::from(DECIMAL128_MIN_EXP)..=i64::from(DECIMAL128_MAX_EXP)).contains(&exp) {
            return Err(ConnectorError::Protocol(format!("$numberDecimal exponent out of range: '{input}'")));
        }
        sig_str
            .parse::<u128>()
            .map_err(|_| ConnectorError::Protocol(format!("$numberDecimal parse overflow: '{input}'")))?
    };

    let biased_exp = (exp as i32 + DECIMAL128_EXP_BIAS) as u64;
    let low = sig as u64;
    let sig_hi = (sig >> 64) as u64;
    let high = (if negative { SIGN_MASK } else { 0 }) | (biased_exp << 49) | sig_hi;
    Ok(pack_bid(low, high))
}

fn pack_bid(low: u64, high: u64) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[0..8].copy_from_slice(&low.to_le_bytes());
    out[8..16].copy_from_slice(&high.to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bid_decimal128_roundtrip_and_noncanonical_edge_vectors() {
        for s in [
            "0", "-0", "0.00", "-0.00", "1", "-123.45", "0.000001", "1E-7", "1.23E+4",
            "9999999999999999999999999999999999", "-9999999999999999999999999999999999",
            "9.999999999999999999999999999999999E+6144",
            "1E-6176", "Infinity", "-Infinity", "NaN",
        ] {
            let enc = encode_decimal128_bid(s).expect(s);
            let dec = decode_decimal128_bid(enc);
            assert_eq!(dec, s, "roundtrip mismatch for {s}");
        }
        // `comb in 24..=29` (non-canonical implicit `100` significand) preserves exponent & sign with sig=0!
        let biased_exp = (DECIMAL128_EXP_BIAS - 2) as u64; // exp = -2
        let high_comb24 = (0b11u64 << 61) | (biased_exp << 47) | 0x1234;
        assert_eq!(decode_decimal128_bid(pack_bid(0xFFFF_FFFF_FFFF_FFFF, high_comb24)), "0.00");
        assert_eq!(decode_decimal128_bid(pack_bid(0, high_comb24 | SIGN_MASK)), "-0.00");
        // `comb < 24` with raw significand > 10^34 - 1 clamps to 0 while keeping exponent!
        let over_max = DECIMAL128_MAX_SIGNIFICAND + 1;
        let high_over = ((DECIMAL128_EXP_BIAS as u64) << 49) | ((over_max >> 64) as u64);
        assert_eq!(decode_decimal128_bid(pack_bid(over_max as u64, high_over)), "0");
    }
}
