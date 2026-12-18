//! Zero-Dependency Deterministic PRNG (`SplitMix64`) & Seed Control for S3 DST (`T5.8`).

#![forbid(unsafe_code)]

/// Cross-platform bit-exact deterministic PRNG (`SplitMix64`).
#[derive(Clone, Debug)]
pub struct SimRng {
    state: u64,
}

impl SimRng {
    pub fn new(seed: u64) -> Self {
        Self { state: seed.wrapping_add(0x9E37_79B9_7F4A_7C15) }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() % (upper as u64)) as usize
    }

    /// Returns `true` with probability `pct / 100` (`pct` clamped to `0..=100`).
    pub fn chance_pct(&mut self, pct: u8) -> bool {
        if pct == 0 {
            return false;
        }
        if pct >= 100 {
            return true;
        }
        (self.next_u64() % 100) < u64::from(pct)
    }

    /// Derives an independent deterministic child stream from this seed.
    pub fn fork(&mut self, salt: u64) -> Self {
        Self::new(self.next_u64() ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }
}

fn parse_u64_seed(raw: &str) -> u64 {
    let trimmed = raw.trim();
    if let Some(hex) = trimmed.strip_prefix("0x").or_else(|| trimmed.strip_prefix("0X")) {
        u64::from_str_radix(hex, 16).expect("valid hex DELTARING_DST_SEED")
    } else {
        trimmed.parse::<u64>().expect("valid decimal DELTARING_DST_SEED")
    }
}

/// Resolves the active DST seed list:
/// - `DELTARING_DST_SEED=<u64|0x...>` reproduces one exact seed.
/// - `DELTARING_DST_SEEDS=<N>` runs `N` deterministic seeds (for nightly soak).
/// - Otherwise runs `default_count` deterministic CI seeds.
pub fn resolve_seed_list(default_count: usize) -> Vec<u64> {
    if let Ok(raw) = std::env::var("DELTARING_DST_SEED") {
        if !raw.trim().is_empty() {
            return vec![parse_u64_seed(&raw)];
        }
    }
    let count = std::env::var("DELTARING_DST_SEEDS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default_count);
    (1..=count as u64)
        .map(|i| 0xD317_A000_0000_0000u64 ^ i.wrapping_mul(0x9E37_79B9_7F4A_7C15))
        .collect()
}
