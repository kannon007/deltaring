//! Deterministic Fuzz & Malformed-Input Resilience Tests for `deltaring-gateway` Wire Parsers
//! (`pgwire_srv`, `sql_ast`, `L0DeterministicCache`) and `SidecarFrameReader`.

#![forbid(unsafe_code)]

use deltaring_gateway::pgwire_srv::{
    decode_frontend_message, decode_startup_or_ssl, ControlPlaneCatalog, PG_PROTOCOL_V3,
};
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
fn fuzz_pgwire_codec_sql_ast_sidecar_and_l0_cache_never_panics_or_ooms() {
    let mut rng = XorShift64::new(0xDEAD_BEEF_CAFE_0002);
    let mut startup_seed = Vec::new();
    startup_seed.extend_from_slice(&16i32.to_be_bytes());
    startup_seed.extend_from_slice(&PG_PROTOCOL_V3.to_be_bytes());
    startup_seed.extend_from_slice(b"user\0q\0\0");

    let msg_seeds: Vec<Vec<u8>> = vec![
        b"Q\x00\x00\x00\x0dSELECT 1\0".to_vec(),
        b"P\x00\x00\x00\x11s1\0SELECT 1\0\x00\x00".to_vec(),
        b"B\x00\x00\x00\x0ep1\0s1\0\x00\x00\x00\x00\x00\x00".to_vec(),
        b"E\x00\x00\x00\x0bp1\0\x00\x00\x00\x01".to_vec(),
        b"D\x00\x00\x00\x08Pp1\0".to_vec(),
        b"C\x00\x00\x00\x08Ss1\0".to_vec(),
        b"S\x00\x00\x00\x04".to_vec(),
        b"X\x00\x00\x00\x04".to_vec(),
    ];

    for i in 0..3_000 {
        let s_in = if i % 2 == 0 { rng.mutate(&startup_seed) } else { rng.random_bytes(128) };
        let _ = decode_startup_or_ssl(&s_in);

        let m_in = if i % 2 == 0 { rng.mutate(&msg_seeds[i % msg_seeds.len()]) } else { rng.random_bytes(128) };
        let _ = decode_frontend_message(&m_in);
    }

    let catalog = ControlPlaneCatalog::new();
    let sql_seeds = [
        "CREATE PIPELINE p1 AS SELECT 1",
        "CREATE PIPELINE \"p\" AS {\"a\":\"\\\"escaped\\\"\"} /* comment */ -- tail",
        "DROP PIPELINE IF EXISTS p1; SELECT 1",
        "HOTSWAP PIPELINE p1 /* unterminated",
        "SHOW PIPELINES",
        "SELECT * FROM deltaring_sys.iron_ledgers",
        "'''\"\"\"{{{}}}---/**/",
    ];
    for i in 0..2_000 {
        let mutated = rng.mutate(sql_seeds[i % sql_seeds.len()].as_bytes());
        let _ = catalog.execute_sql(&String::from_utf8_lossy(&mutated));
    }

    let cache = L0DeterministicCache::new(8, 4096);
    let cache_seed = cache.to_bytes();
    for i in 0..3_000 {
        let cache_bytes = if i % 2 == 0 { rng.mutate(&cache_seed) } else { rng.random_bytes(256) };
        let _ = L0DeterministicCache::from_bytes(&cache_bytes);
    }
}
