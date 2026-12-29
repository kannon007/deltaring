//! Fast, non-persisted, deterministic 64-bit hashing backed by `twox_hash::XxHash3_64`.
//!
//! Strictly for ephemeral in-memory hash tables (`VNodeEntityIndex`, `consolidate_z_batch`).
//! Persisted wire/checkpoint/bloom/parquet checksums MUST continue using
//! [`crate::zset::deterministic_hash64`].

use twox_hash::XxHash3_64;

/// Mixes a secondary 64-bit hash into an accumulator with full 64-bit avalanche.
#[inline(always)]
pub fn mix_hash64(acc: u64, val: u64) -> u64 {
    XxHash3_64::oneshot_with_seed(acc, &val.to_le_bytes())
}

/// Fast non-persisted 64-bit hash for 128-bit inline keys (`KeyEntry` / Arrow `ByteView`).
#[inline(always)]
pub fn fast_hash_u128(v: u128) -> u64 {
    XxHash3_64::oneshot(&v.to_le_bytes())
}

/// Fast non-persisted 64-bit hash (`XXH3_64`, zero heap allocation).
#[inline]
pub fn fast_hash64(bytes: &[u8]) -> u64 {
    XxHash3_64::oneshot(bytes)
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
