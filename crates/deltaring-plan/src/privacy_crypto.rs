//! Pure Safe-Rust cryptographic primitives & format-preserving masking for Commercial C2.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero RNG, and
//! zero external crypto crate dependencies. Implements FIPS 180-4 SHA-256 and RFC 2104
//! HMAC-SHA256 for cross-table deterministic tokenization and deterministic numeric perturbation.

#![forbid(unsafe_code)]

const SHA256_H0: [u32; 8] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
    0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn sha256_compress(state: &mut [u32; 8], block: &[u8; 64]) {
    let mut w = [0u32; 64];
    for (i, chunk) in block.chunks_exact(4).enumerate() {
        w[i] = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
    }
    for i in 16..64 {
        let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
        let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
    }
    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;
    for i in 0..64 {
        let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
        let ch = (e & f) ^ ((!e) & g);
        let temp1 = h.wrapping_add(s1).wrapping_add(ch).wrapping_add(SHA256_K[i]).wrapping_add(w[i]);
        let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
        let maj = (a & b) ^ (a & c) ^ (b & c);
        let temp2 = s0.wrapping_add(maj);
        h = g;
        g = f;
        f = e;
        e = d.wrapping_add(temp1);
        d = c;
        c = b;
        b = a;
        a = temp1.wrapping_add(temp2);
    }
    for (dst, add) in state.iter_mut().zip([a, b, c, d, e, f, g, h]) {
        *dst = dst.wrapping_add(add);
    }
}

/// Computes FIPS 180-4 SHA-256 over concatenated byte slices without intermediate allocation.
pub fn sha256_slices(slices: &[&[u8]]) -> [u8; 32] {
    let mut state = SHA256_H0;
    let mut buf = [0u8; 64];
    let mut buf_len = 0usize;
    let mut total_bits = 0u64;

    for &slice in slices {
        total_bits = total_bits.wrapping_add((slice.len() as u64).wrapping_mul(8));
        let mut rest = slice;
        if buf_len > 0 {
            let take = (64 - buf_len).min(rest.len());
            buf[buf_len..buf_len + take].copy_from_slice(&rest[..take]);
            buf_len += take;
            rest = &rest[take..];
            if buf_len == 64 {
                sha256_compress(&mut state, &buf);
                buf_len = 0;
            }
        }
        while rest.len() >= 64 {
            let block: &[u8; 64] = rest[..64].try_into().expect("64B");
            sha256_compress(&mut state, block);
            rest = &rest[64..];
        }
        if !rest.is_empty() {
            buf[..rest.len()].copy_from_slice(rest);
            buf_len = rest.len();
        }
    }

    buf[buf_len] = 0x80;
    buf_len += 1;
    if buf_len > 56 {
        buf[buf_len..64].fill(0);
        sha256_compress(&mut state, &buf);
        buf_len = 0;
    }
    buf[buf_len..56].fill(0);
    buf[56..64].copy_from_slice(&total_bits.to_be_bytes());
    sha256_compress(&mut state, &buf);

    let mut out = [0u8; 32];
    for (i, word) in state.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Computes RFC 2104 `HMAC-SHA256(key, domain || 0x00 || value)` with zero heap allocations.
pub fn hmac_sha256_domain(key: &[u8], domain: &str, value: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let digest = sha256_slices(&[key]);
        k_block[..32].copy_from_slice(&digest);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = [0x36u8; 64];
    let mut opad = [0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k_block[i];
        opad[i] ^= k_block[i];
    }
    let inner = sha256_slices(&[&ipad, domain.as_bytes(), &[0u8], value]);
    sha256_slices(&[&opad, &inner])
}

/// Encodes `hex_len` lowercase hex characters from `tag` (clamped `8..=64`) with `prefix`.
pub fn format_hmac_token(key: &[u8], domain: &str, value: &[u8], prefix: &str, hex_len: usize) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let tag = hmac_sha256_domain(key, domain, value);
    let chars = hex_len.clamp(8, 64);
    let mut out = String::with_capacity(prefix.len() + chars);
    out.push_str(prefix);
    for i in 0..chars {
        let b = tag[i >> 1];
        let nib = if (i & 1) == 0 { b >> 4 } else { b & 0x0f };
        out.push(HEX[nib as usize] as char);
    }
    out
}

/// Deterministic keyed 63-bit non-negative `i64` token preserving cross-table integer `JOIN` keys.
pub fn hmac_token_i64(key: &[u8], domain: &str, value: &[u8]) -> i64 {
    let tag = hmac_sha256_domain(key, domain, value);
    let raw = u64::from_le_bytes(tag[0..8].try_into().expect("8B"));
    (raw & 0x7FFF_FFFF_FFFF_FFFF) as i64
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
    let Some(at) = s.rfind('@') else {
        return mask_keep_prefix_suffix(s, 1, 1, '*');
    };
    let local = &s[..at];
    let host = &s[at + 1..];
    if hash_local {
        let tok = format_hmac_token(key, domain, local.as_bytes(), "u_", 12);
        format!("{tok}@{host}")
    } else if let Some(first) = local.chars().next() {
        format!("{first}***@{host}")
    } else {
        format!("***@{host}")
    }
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

/// Deterministic keyed signed unit value in `[-1.0, 1.0]` derived from HMAC-SHA256.
fn perturb_unit_signed(key: &[u8], domain: &str, value_bytes: &[u8]) -> f64 {
    let tag = hmac_sha256_domain(key, domain, value_bytes);
    let raw = u64::from_le_bytes(tag[0..8].try_into().expect("8B"));
    let unit = (raw as f64) / (u64::MAX as f64); // [0.0, 1.0]
    unit * 2.0 - 1.0
}

/// Deterministic keyed `f64` perturbation bounded within `val * [1 - max_pct, 1 + max_pct]`.
pub fn perturb_f64(val: f64, max_pct: f64, key: &[u8], domain: &str) -> Option<f64> {
    if !val.is_finite() {
        return None;
    }
    let pct = max_pct.clamp(0.0, 1.0);
    let u = perturb_unit_signed(key, domain, &val.to_bits().to_le_bytes());
    let out = val * (1.0 + u * pct);
    out.is_finite().then_some(out)
}

/// Deterministic keyed `i64` perturbation bounded within `val * [1 - max_pct, 1 + max_pct]`.
pub fn perturb_i64(val: i64, max_pct: f64, key: &[u8], domain: &str) -> i64 {
    let pct = max_pct.clamp(0.0, 1.0);
    let u = perturb_unit_signed(key, domain, &val.to_le_bytes());
    let delta = ((val as f64) * u * pct).round();
    if !delta.is_finite() {
        return val;
    }
    val.saturating_add(delta as i64)
}

/// Deterministic keyed `Decimal128` unscaled perturbation in exact integer ppm bounds.
pub fn perturb_decimal128(val: i128, max_pct: f64, key: &[u8], domain: &str) -> i128 {
    let pct = max_pct.clamp(0.0, 1.0);
    let tag = hmac_sha256_domain(key, domain, &val.to_le_bytes());
    let raw = u64::from_le_bytes(tag[0..8].try_into().expect("8B"));
    let max_ppm = (pct * 1_000_000.0).round() as i128;
    if max_ppm <= 0 {
        return val;
    }
    let span = (2 * max_ppm + 1) as u128;
    let offset_ppm = ((raw as u128) % span) as i128 - max_ppm;
    let delta = val.saturating_mul(offset_ppm) / 1_000_000;
    val.saturating_add(delta)
}
