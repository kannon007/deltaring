//! Deterministic Fuzz & Malformed-Input Resilience Tests for `deltaring-gateway`
//! (`L0DeterministicCache` binary wire snapshot codec).

#![forbid(unsafe_code)]

use deltaring_gateway::L0DeterministicCache;

struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self { Self(seed) }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn next_usize(&mut self, max_excl: usize) -> usize {
        (self.next_u64() as usize) % max_excl.max(1)
    }
    fn random_bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.next_usize(max_len + 1);
        let mut out = vec![0u8; len];
        for b in &mut out {
            *b = (self.next_u64() & 0xFF) as u8;
        }
        out
    }
    fn mutate(&mut self, seed: &[u8]) -> Vec<u8> {
        let mut buf = seed.to_vec();
        let ops = 1 + self.next_usize(4);
        for _ in 0..ops {
            match self.next_usize(5) {
                0 if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] ^= (1u8 << self.next_usize(8)) | (self.next_u64() as u8);
                }
                1 if !buf.is_empty() => {
                    let cut = self.next_usize(buf.len());
                    buf.truncate(cut);
                }
                2 => buf.extend_from_slice(&self.random_bytes(16)),
                3 if buf.len() >= 4 => {
                    let idx = self.next_usize(buf.len() - 3);
                    let bomb = if self.next_u64() & 1 == 0 { [0x7F, 0xFF, 0xFF, 0xFF] } else { [0xFF; 4] };
                    buf[idx..idx + 4].copy_from_slice(&bomb);
                }
                _ if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] = 0;
                }
                _ => {}
            }
        }
        buf
    }
}

#[test]
fn fuzz_l0_cache_codec_never_panics_or_ooms() {
    let mut rng = XorShift64::new(0xDEAD_BEEF_CAFE_0002);
    let cache = L0DeterministicCache::new(8, 4096);
    let cache_seed = cache.to_bytes();
    for i in 0..3_000 {
        let cache_bytes = if i % 2 == 0 { rng.mutate(&cache_seed) } else { rng.random_bytes(256) };
        let _ = L0DeterministicCache::from_bytes(&cache_bytes);
    }
}
