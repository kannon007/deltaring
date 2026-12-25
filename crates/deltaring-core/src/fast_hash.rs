//! Fast, non-persisted, deterministic word-at-a-time 64-bit hashing (`wyhash`-style widening multiply).
//!
//! Strictly for ephemeral in-memory hash tables (`VNodeEntityIndex`, `consolidate_z_batch`).
//! Persisted wire/checkpoint/bloom/parquet checksums MUST continue using
//! [`crate::zset::deterministic_hash64`].

const WY0: u64 = 0xa076_1d64_78bd_642f;
const WY1: u64 = 0xe703_7ed1_a0b4_28db;
const WY2: u64 = 0x8ebc_6af0_9c88_c6e3;
const WY3: u64 = 0x5899_65cc_7537_4cc3;

#[inline(always)]
const fn wymix(a: u64, b: u64) -> u64 {
    let prod = (a as u128).wrapping_mul(b as u128);
    (prod as u64) ^ ((prod >> 64) as u64)
}

#[inline(always)]
fn read_u32_le(bytes: &[u8], off: usize) -> u64 {
    let b = &bytes[off..off + 4];
    u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as u64
}

#[inline(always)]
fn read_u64_le(bytes: &[u8], off: usize) -> u64 {
    let b = &bytes[off..off + 8];
    u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

/// Mixes a secondary 64-bit hash into an accumulator with full 64-bit avalanche.
#[inline(always)]
pub const fn mix_hash64(acc: u64, val: u64) -> u64 {
    wymix(acc ^ WY1, val ^ WY2)
}

/// Fast non-persisted 64-bit hash for 128-bit inline keys (`KeyEntry` / Arrow `ByteView`).
#[inline(always)]
pub const fn fast_hash_u128(v: u128) -> u64 {
    let lo = (v as u64) ^ WY0;
    let hi = ((v >> 64) as u64) ^ WY1;
    wymix(wymix(lo, hi), WY2)
}

/// Fast non-persisted word-at-a-time 64-bit hash (`wyhash`-style 64x64->128 widening multiply).
#[inline]
pub fn fast_hash64(bytes: &[u8]) -> u64 {
    let len = bytes.len();
    let mut seed = WY0;
    let (a, b) = if len <= 16 {
        if len >= 9 {
            (read_u64_le(bytes, 0), read_u64_le(bytes, len - 8))
        } else if len >= 4 {
            (read_u32_le(bytes, 0), read_u32_le(bytes, len - 4))
        } else if len > 0 {
            let packed = ((bytes[0] as u64) << 16)
                | ((bytes[len >> 1] as u64) << 8)
                | (bytes[len - 1] as u64);
            (packed, 0)
        } else {
            (0, 0)
        }
    } else {
        let mut off = 0;
        let mut rem = len;
        while rem > 48 {
            let s1 = wymix(read_u64_le(bytes, off) ^ WY1, read_u64_le(bytes, off + 8) ^ seed);
            let s2 = wymix(read_u64_le(bytes, off + 16) ^ WY2, read_u64_le(bytes, off + 24) ^ s1);
            seed = wymix(read_u64_le(bytes, off + 32) ^ WY3, read_u64_le(bytes, off + 40) ^ s2);
            off += 48;
            rem -= 48;
        }
        while rem > 16 {
            seed = wymix(read_u64_le(bytes, off) ^ WY1, read_u64_le(bytes, off + 8) ^ seed);
            off += 16;
            rem -= 16;
        }
        (read_u64_le(bytes, len - 16), read_u64_le(bytes, len - 8))
    };
    wymix(WY1 ^ (len as u64), wymix(a ^ WY1, b ^ seed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_hash64_and_u128_are_deterministic_and_distinguish_all_lengths() {
        let mut seen = std::collections::HashSet::new();
        for len in 0..=128 {
            let buf: Vec<u8> = (0..len).map(|i| ((i * 37 + 11) & 0xFF) as u8).collect();
            let h1 = fast_hash64(&buf);
            let h2 = fast_hash64(&buf);
            assert_eq!(h1, h2);
            assert!(seen.insert(h1), "unexpected collision at length {len}");
        }
        // Single-bit flip sensitivity across short, medium, and long buffers:
        for len in [1usize, 3, 4, 8, 9, 15, 16, 17, 32, 49, 96] {
            let mut a = vec![0x5Au8; len];
            let h_a = fast_hash64(&a);
            a[len / 2] ^= 0x01;
            assert_ne!(h_a, fast_hash64(&a), "single-bit flip missed at len={len}");
        }
        // fast_hash_u128 bit sensitivity:
        let base = 0x0123_4567_89ab_cdef_fedc_ba98_7654_3210u128;
        let h_base = fast_hash_u128(base);
        for bit in 0..128 {
            assert_ne!(h_base, fast_hash_u128(base ^ (1u128 << bit)));
        }
    }
}
