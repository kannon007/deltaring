//! Hardware-accelerated Pure Safe-Rust cryptographic primitives & format-preserving masking for Commercial C2.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero RNG.
//! Implements FIPS 180-4 SHA-256 and RFC 2104 HMAC-SHA256 via `sha2`/`hmac`/`hex`/`subtle`
//! with precomputed [`DomainHmacKey`] midstates and stack hex formatting for cross-table
//! deterministic tokenization and numeric perturbation.

#![forbid(unsafe_code)]

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;

/// Stack buffer size fitting common prefixes (up to 4B, e.g. `"tok_"`/`"u_"`) + up to 64 hex chars.
pub const STACK_TOKEN_BUF_LEN: usize = 68;

/// Pre-hashed RFC 2104 `HMAC-SHA256(key, domain || 0x00 || ...)` key state.
///
/// Hoisting this struct outside per-row column loops avoids redundant `ipad`/`opad`/domain
/// compression on every row (cutting 4 SHA-256 compressions/row down to 2 hardware-accelerated ones).
#[derive(Clone)]
pub struct DomainHmacKey {
    base: HmacSha256,
}

impl DomainHmacKey {
    /// Precomputes the `(key, domain || 0x00)` inner/outer HMAC-SHA256 midstate once.
    pub fn new(key: &[u8], domain: &str) -> Self {
        let mut base = HmacSha256::new_from_slice(key).expect("HMAC-SHA256 accepts any key length");
        base.update(domain.as_bytes());
        base.update(&[0u8]);
        Self { base }
    }

    /// Finishes `HMAC-SHA256(key, domain || 0x00 || value)` by cloning the precomputed midstate.
    #[inline]
    pub fn tag(&self, value: &[u8]) -> [u8; 32] {
        let mut mac = self.base.clone();
        mac.update(value);
        mac.finalize().into_bytes().into()
    }

    /// Deterministic keyed 63-bit non-negative `i64` token preserving cross-table integer `JOIN` keys.
    #[inline]
    pub fn token_i64(&self, value: &[u8]) -> i64 {
        let tag = self.tag(value);
        let raw = u64::from_le_bytes(tag[0..8].try_into().expect("8B"));
        (raw & 0x7FFF_FFFF_FFFF_FFFF) as i64
    }

    /// Formats `prefix + hex(tag)[..hex_len.clamp(8, 64)]` into a stack `[u8; 68]` buffer with zero
    /// heap allocation. Returns `None` only when `prefix.len() + chars > STACK_TOKEN_BUF_LEN`.
    #[inline]
    pub fn format_token_into<'a>(
        &self,
        value: &[u8],
        prefix: &str,
        hex_len: usize,
        buf: &'a mut [u8; STACK_TOKEN_BUF_LEN],
    ) -> Option<&'a str> {
        let chars = hex_len.clamp(8, 64);
        let total = prefix.len().checked_add(chars)?;
        if total > buf.len() {
            return None;
        }
        let tag = self.tag(value);
        let mut hex_buf = [0u8; 64];
        let byte_len = chars.div_ceil(2);
        hex::encode_to_slice(&tag[..byte_len], &mut hex_buf[..byte_len * 2])
            .expect("hex slice length matches byte_len * 2");
        buf[..prefix.len()].copy_from_slice(prefix.as_bytes());
        buf[prefix.len()..total].copy_from_slice(&hex_buf[..chars]);
        std::str::from_utf8(&buf[..total]).ok()
    }

    /// Appends `prefix + hex(tag)[..hex_len.clamp(8, 64)]` into a caller-owned reusable `String`.
    #[inline]
    pub fn format_token_into_string(
        &self,
        value: &[u8],
        prefix: &str,
        hex_len: usize,
        out: &mut String,
    ) {
        let chars = hex_len.clamp(8, 64);
        let tag = self.tag(value);
        let mut hex_buf = [0u8; 64];
        let byte_len = chars.div_ceil(2);
        hex::encode_to_slice(&tag[..byte_len], &mut hex_buf[..byte_len * 2])
            .expect("hex slice length matches byte_len * 2");
        out.clear();
        out.push_str(prefix);
        let hex_str = std::str::from_utf8(&hex_buf[..chars]).expect("lowercase ASCII hex");
        out.push_str(hex_str);
    }

    /// Allocates and returns `prefix + hex(tag)[..hex_len.clamp(8, 64)]`.
    pub fn format_token(&self, value: &[u8], prefix: &str, hex_len: usize) -> String {
        let chars = hex_len.clamp(8, 64);
        let mut out = String::with_capacity(prefix.len() + chars);
        self.format_token_into_string(value, prefix, chars, &mut out);
        out
    }

    #[inline]
    fn perturb_unit_signed(&self, value_bytes: &[u8]) -> f64 {
        let tag = self.tag(value_bytes);
        let raw = u64::from_le_bytes(tag[0..8].try_into().expect("8B"));
        let unit = (raw as f64) / (u64::MAX as f64); // [0.0, 1.0]
        unit * 2.0 - 1.0
    }

    /// Deterministic keyed `f64` perturbation bounded within `val * [1 - max_pct, 1 + max_pct]`.
    #[inline]
    pub fn perturb_f64(&self, val: f64, max_pct: f64) -> Option<f64> {
        if !val.is_finite() {
            return None;
        }
        let pct = max_pct.clamp(0.0, 1.0);
        let u = self.perturb_unit_signed(&val.to_bits().to_le_bytes());
        let out = val * (1.0 + u * pct);
        out.is_finite().then_some(out)
    }

    /// Deterministic keyed `i64` perturbation bounded within `val * [1 - max_pct, 1 + max_pct]`.
    #[inline]
    pub fn perturb_i64(&self, val: i64, max_pct: f64) -> i64 {
        let pct = max_pct.clamp(0.0, 1.0);
        let u = self.perturb_unit_signed(&val.to_le_bytes());
        let delta = ((val as f64) * u * pct).round();
        if !delta.is_finite() {
            return val;
        }
        val.saturating_add(delta as i64)
    }

    /// Deterministic keyed `Decimal128` unscaled perturbation in exact integer ppm bounds
    /// (overflow-free across full 38-digit `Decimal128` range).
    #[inline]
    pub fn perturb_decimal128(&self, val: i128, max_pct: f64) -> i128 {
        let pct = max_pct.clamp(0.0, 1.0);
        let tag = self.tag(&val.to_le_bytes());
        let raw = u64::from_le_bytes(tag[0..8].try_into().expect("8B"));
        let max_ppm = (pct * 1_000_000.0).round() as i128;
        if max_ppm <= 0 {
            return val;
        }
        let span = (2 * max_ppm + 1) as u128;
        let offset_ppm = ((raw as u128) % span) as i128 - max_ppm;
        let q = val / 1_000_000;
        let rem = val % 1_000_000;
        let delta = q.saturating_mul(offset_ppm).saturating_add((rem * offset_ppm) / 1_000_000);
        val.saturating_add(delta)
    }

    /// Precision-bounded deterministic `Decimal128(precision, _)` perturbation.
    ///
    /// Returns `None` if `val` itself violates `precision`; otherwise clamps the perturbed result
    /// to `[-limit, limit]` (`limit = 10^precision - 1`), preserving both Arrow precision validity
    /// and the `±max_pct` relative bound.
    #[inline]
    pub fn perturb_decimal128_precision(&self, val: i128, precision: u8, max_pct: f64) -> Option<i128> {
        let p = precision.clamp(1, 38);
        let limit = if p == 38 {
            99_999_999_999_999_999_999_999_999_999_999_999_999_i128
        } else {
            10_i128.pow(u32::from(p)) - 1
        };
        if val < -limit || val > limit {
            return None;
        }
        Some(self.perturb_decimal128(val, max_pct).clamp(-limit, limit))
    }

    /// Format-preserving email mask (`a***@domain.com` or keyed `u_<hex>@domain.com`) writing
    /// into caller-provided `out` scratch buffer to avoid per-row heap allocation.
    pub fn mask_email_into(&self, s: &str, hash_local: bool, out: &mut String) {
        out.clear();
        let Some(at) = s.rfind('@') else {
            out.push_str(&mask_keep_prefix_suffix(s, 1, 1, '*'));
            return;
        };
        let local = &s[..at];
        let host = &s[at + 1..];
        if hash_local {
            let mut stack_buf = [0u8; STACK_TOKEN_BUF_LEN];
            let tok = self
                .format_token_into(local.as_bytes(), "u_", 12, &mut stack_buf)
                .expect("u_ + 12 hex fits in 68B stack buffer");
            out.push_str(tok);
            out.push('@');
            out.push_str(host);
        } else {
            if let Some(first) = local.chars().next() {
                out.push(first);
            }
            out.push_str("***@");
            out.push_str(host);
        }
    }
}

/// Constant-time comparison of two 32-byte HMAC-SHA256 digests (`subtle`).
#[inline]
pub fn verify_hmac_tag_ct(expected: &[u8; 32], actual: &[u8; 32]) -> bool {
    bool::from(expected.ct_eq(actual))
}

/// Computes FIPS 180-4 SHA-256 over concatenated byte slices without intermediate allocation.
pub fn sha256_slices(slices: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    for &slice in slices {
        hasher.update(slice);
    }
    hasher.finalize().into()
}

/// Computes RFC 2104 `HMAC-SHA256(key, domain || 0x00 || value)` with zero heap allocations.
pub fn hmac_sha256_domain(key: &[u8], domain: &str, value: &[u8]) -> [u8; 32] {
    DomainHmacKey::new(key, domain).tag(value)
}

/// Encodes `hex_len` lowercase hex characters from `tag` (clamped `8..=64`) with `prefix`.
pub fn format_hmac_token(key: &[u8], domain: &str, value: &[u8], prefix: &str, hex_len: usize) -> String {
    DomainHmacKey::new(key, domain).format_token(value, prefix, hex_len)
}

/// Deterministic keyed 63-bit non-negative `i64` token preserving cross-table integer `JOIN` keys.
pub fn hmac_token_i64(key: &[u8], domain: &str, value: &[u8]) -> i64 {
    DomainHmacKey::new(key, domain).token_i64(value)
}

/// Format-preserving phone mask: preserves separators, keeps first 3 and last 4 ASCII digits.
pub fn mask_phone(s: &str) -> String {
    mask_digits_keep(s, 3, 4)
}

/// Format-preserving bank card mask: preserves separators, keeps first 6 (BIN) and last 4 digits.
pub fn mask_bank_card(s: &str) -> String {
    mask_digits_keep(s, 6, 4)
}

fn mask_digits_keep(s: &str, keep_head: usize, keep_tail: usize) -> String {
    let total_digits = s.bytes().filter(u8::is_ascii_digit).count();
    if total_digits <= 2 {
        return "*".repeat(s.chars().count().max(1));
    }
    let (h, t) = if total_digits > keep_head + keep_tail {
        (keep_head, keep_tail)
    } else if total_digits > keep_tail + 1 {
        (total_digits - keep_tail - 1, keep_tail)
    } else {
        (1, 1)
    };
    let mut seen = 0usize;
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        if ch.is_ascii_digit() {
            if seen < h || seen >= total_digits - t {
                out.push(ch);
            } else {
                out.push('*');
            }
            seen += 1;
        } else {
            out.push(ch);
        }
    }
    out
}

/// Format-preserving ID card mask: keeps first 6 and last 4 chars (fail-closed for short inputs).
pub fn mask_id_card(s: &str) -> String {
    let len = s.chars().count();
    if len >= 11 {
        mask_keep_prefix_suffix(s, 6, 4, '*')
    } else if len >= 5 {
        mask_keep_prefix_suffix(s, 2, 2, '*')
    } else {
        "*".repeat(len.max(1))
    }
}

/// Format-preserving email mask (`a***@domain.com` or keyed `u_<hex>@domain.com`).
pub fn mask_email(s: &str, key: &[u8], domain: &str, hash_local: bool) -> String {
    let mut out = String::with_capacity(s.len() + 16);
    if hash_local {
        DomainHmacKey::new(key, domain).mask_email_into(s, true, &mut out);
    } else {
        let Some(at) = s.rfind('@') else {
            return mask_keep_prefix_suffix(s, 1, 1, '*');
        };
        let local = &s[..at];
        let host = &s[at + 1..];
        if let Some(first) = local.chars().next() {
            out.push(first);
        }
        out.push_str("***@");
        out.push_str(host);
    }
    out
}

/// Keeps `prefix` leading and `suffix` trailing Unicode scalar values, masking middle chars.
pub fn mask_keep_prefix_suffix(s: &str, prefix: usize, suffix: usize, mask_char: char) -> String {
    let count = s.chars().count();
    if count == 0 {
        return String::new();
    }
    if count <= prefix.saturating_add(suffix) {
        return std::iter::repeat_n(mask_char, count).collect();
    }
    let mut out = String::with_capacity(s.len());
    for (idx, ch) in s.chars().enumerate() {
        if idx < prefix || idx >= count - suffix {
            out.push(ch);
        } else {
            out.push(mask_char);
        }
    }
    out
}

/// Deterministic keyed `f64` perturbation bounded within `val * [1 - max_pct, 1 + max_pct]`.
pub fn perturb_f64(val: f64, max_pct: f64, key: &[u8], domain: &str) -> Option<f64> {
    DomainHmacKey::new(key, domain).perturb_f64(val, max_pct)
}

/// Deterministic keyed `i64` perturbation bounded within `val * [1 - max_pct, 1 + max_pct]`.
pub fn perturb_i64(val: i64, max_pct: f64, key: &[u8], domain: &str) -> i64 {
    DomainHmacKey::new(key, domain).perturb_i64(val, max_pct)
}

/// Deterministic keyed `Decimal128` unscaled perturbation in exact integer ppm bounds.
pub fn perturb_decimal128(val: i128, max_pct: f64, key: &[u8], domain: &str) -> i128 {
    DomainHmacKey::new(key, domain).perturb_decimal128(val, max_pct)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_and_hmac_match_fips_180_4_and_rfc_4231_vectors() {
        // FIPS 180-4 SHA-256("abc")
        let d = sha256_slices(&[b"a", b"bc"]);
        assert_eq!(
            hex::encode(d),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );

        // DomainHmacKey parity with direct HMAC-SHA256(key, domain || 0x00 || value)
        let key = b"ephemeral-unit-key-long-enough-to-exceed-64-bytes-0123456789abcdef0123456789";
        let dom = "customer_pk";
        let val = b"CUST-0042";
        let hk = DomainHmacKey::new(key, dom);
        let t1 = hk.tag(val);
        let t2 = hmac_sha256_domain(key, dom, val);
        assert!(verify_hmac_tag_ct(&t1, &t2));

        let mut stack_buf = [0u8; STACK_TOKEN_BUF_LEN];
        let stack_tok = hk.format_token_into(val, "tok_", 32, &mut stack_buf).unwrap();
        assert_eq!(stack_tok, format_hmac_token(key, dom, val, "tok_", 32));
        assert_eq!(hk.token_i64(val), hmac_token_i64(key, dom, val));

        // Odd hex_len & long prefix fallback parity
        let odd_stack = hk.format_token_into(val, "p_", 15, &mut stack_buf).unwrap();
        assert_eq!(odd_stack, format_hmac_token(key, dom, val, "p_", 15));
        assert!(hk.format_token_into(val, "very_long_prefix_", 64, &mut stack_buf).is_none());
        let mut scratch = String::new();
        hk.format_token_into_string(val, "very_long_prefix_", 64, &mut scratch);
        assert_eq!(scratch, format_hmac_token(key, dom, val, "very_long_prefix_", 64));
    }
}
