//! Cache-line-blocked (`64B` = `[u64; 8]`) prefix Bloom filter for Mode-B disk-scan gating.
//!
//! Strictly zero `unsafe`, 100% deterministic across 32/64-bit targets, and monotonic (`0 -> 1`)
//! so false negatives are structurally impossible.

use deltaring_core::{deterministic_hash64, CoreError};

const BLOOM_MAGIC: [u8; 4] = *b"DBF1";
const BLOOM_HEADER_BYTES: usize = 8;
const BLOCK_BITS: usize = 512;
const BLOCK_WORDS: usize = 8;
const BLOCK_BYTES: usize = BLOCK_WORDS * 8;
const BLOOM_HASH_PROBES: usize = 6;

/// Cache-line-blocked (`64B` per block) Bloom filter using `deterministic_hash64` double-hashing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrefixBloomFilter {
    blocks: Vec<[u64; BLOCK_WORDS]>,
}

impl PrefixBloomFilter {
    /// Creates an empty filter with at least `min_bits` bits (rounded up to 512-bit blocks).
    pub fn new(min_bits: usize) -> Self {
        let num_blocks = min_bits.max(BLOCK_BITS).div_ceil(BLOCK_BITS).max(1);
        Self {
            blocks: vec![[0u64; BLOCK_WORDS]; num_blocks],
        }
    }

    /// Returns the total bit capacity of this filter.
    #[inline]
    pub fn num_bits(&self) -> usize {
        self.blocks.len() * BLOCK_BITS
    }

    /// Monotonically inserts `key` into the filter (bits are never cleared -> 0% false negatives).
    #[inline]
    pub fn insert(&mut self, key: &[u8]) {
        let (block_idx, a, b) = self.probe_params(key);
        let block = &mut self.blocks[block_idx];
        for i in 0..BLOOM_HASH_PROBES {
            let bit = a.wrapping_add(i.wrapping_mul(b)) & (BLOCK_BITS - 1);
            block[bit >> 6] |= 1u64 << (bit & 63);
        }
    }

    /// Returns `false` if `key` is definitely absent; `true` if it may be present.
    #[inline]
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let (block_idx, a, b) = self.probe_params(key);
        let block = &self.blocks[block_idx];
        for i in 0..BLOOM_HASH_PROBES {
            let bit = a.wrapping_add(i.wrapping_mul(b)) & (BLOCK_BITS - 1);
            if (block[bit >> 6] & (1u64 << (bit & 63))) == 0 {
                return false;
            }
        }
        true
    }

    /// Serializes this filter into `[b"DBF1" | num_blocks_u32_le | LE u64 words]`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let num_blocks = u32::try_from(self.blocks.len()).expect("bloom blocks fit in u32");
        let mut out = Vec::with_capacity(BLOOM_HEADER_BYTES + self.blocks.len() * BLOCK_BYTES);
        out.extend_from_slice(&BLOOM_MAGIC);
        out.extend_from_slice(&num_blocks.to_le_bytes());
        for block in &self.blocks {
            for &word in block {
                out.extend_from_slice(&word.to_le_bytes());
            }
        }
        out
    }

    /// Deserializes a filter produced by [`Self::to_bytes`], rejecting corrupted or truncated input.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, CoreError> {
        if bytes.len() < BLOOM_HEADER_BYTES {
            return Err(CoreError::StateStore(format!(
                "prefix bloom payload too short: {} bytes",
                bytes.len()
            )));
        }
        if bytes[..4] != BLOOM_MAGIC {
            return Err(CoreError::StateStore(
                "prefix bloom magic mismatch (expected DBF1)".to_string(),
            ));
        }
        let num_blocks = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
        if num_blocks == 0 {
            return Err(CoreError::StateStore(
                "prefix bloom header has zero blocks".to_string(),
            ));
        }
        let expected = num_blocks
            .checked_mul(BLOCK_BYTES)
            .and_then(|n| n.checked_add(BLOOM_HEADER_BYTES))
            .ok_or_else(|| {
                CoreError::StateStore("prefix bloom header block count overflows usize".to_string())
            })?;
        if bytes.len() != expected {
            return Err(CoreError::StateStore(format!(
                "prefix bloom length mismatch: expected {expected} bytes, got {}",
                bytes.len()
            )));
        }

        let mut blocks = Vec::with_capacity(num_blocks);
        let mut offset = BLOOM_HEADER_BYTES;
        for _ in 0..num_blocks {
            let mut block = [0u64; BLOCK_WORDS];
            for word in &mut block {
                *word = u64::from_le_bytes([
                    bytes[offset],
                    bytes[offset + 1],
                    bytes[offset + 2],
                    bytes[offset + 3],
                    bytes[offset + 4],
                    bytes[offset + 5],
                    bytes[offset + 6],
                    bytes[offset + 7],
                ]);
                offset += 8;
            }
            blocks.push(block);
        }
        Ok(Self { blocks })
    }

    #[inline]
    fn probe_params(&self, key: &[u8]) -> (usize, usize, usize) {
        let h1 = deterministic_hash64(key);
        let n = self.blocks.len() as u64;
        let block_idx = if n.is_power_of_two() {
            (h1 & (n - 1)) as usize
        } else {
            (h1 % n) as usize
        };
        let h2 = splitmix64(h1 ^ 0x9e37_79b9_7f4a_7c15) | 1;
        let a = (h1 >> 32) as usize;
        let b = ((h2 & 0xFFFF_FFFF) | 1) as usize;
        (block_idx, a, b)
    }
}

#[inline]
const fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_false_negatives_and_low_fp_rate_across_roundtrip() {
        let mut bf = PrefixBloomFilter::new(16_384);
        assert_eq!(bf.num_bits(), 16_384);

        for i in 0..1_000u32 {
            let key = format!("order_key_{i:06}");
            bf.insert(key.as_bytes());
        }

        let bytes = bf.to_bytes();
        let restored = PrefixBloomFilter::from_bytes(&bytes).expect("valid bloom roundtrip");
        assert_eq!(bf, restored);

        for i in 0..1_000u32 {
            let key = format!("order_key_{i:06}");
            assert!(
                restored.may_contain(key.as_bytes()),
                "false negative for inserted key {key}"
            );
        }

        let mut false_positives = 0usize;
        for i in 10_000..12_000u32 {
            let key = format!("absent_key_{i:06}");
            if restored.may_contain(key.as_bytes()) {
                false_positives += 1;
            }
        }
        assert!(
            false_positives < 120,
            "unexpectedly high false positive count: {false_positives}/2000"
        );
    }

    #[test]
    fn rejects_corrupted_truncated_and_overflowing_headers() {
        assert!(matches!(
            PrefixBloomFilter::from_bytes(&[0u8; 4]),
            Err(CoreError::StateStore(_))
        ));
        assert!(matches!(
            PrefixBloomFilter::from_bytes(b"BAD!\x01\x00\x00\x00"),
            Err(CoreError::StateStore(_))
        ));
        assert!(matches!(
            PrefixBloomFilter::from_bytes(b"DBF1\x00\x00\x00\x00"),
            Err(CoreError::StateStore(_))
        ));
        assert!(matches!(
            PrefixBloomFilter::from_bytes(b"DBF1\xff\xff\xff\xff"),
            Err(CoreError::StateStore(_))
        ));
        let mut valid = PrefixBloomFilter::new(512).to_bytes();
        valid.pop();
        assert!(matches!(
            PrefixBloomFilter::from_bytes(&valid),
            Err(CoreError::StateStore(_))
        ));
    }
}
