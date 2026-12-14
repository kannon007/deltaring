//! Bounded deterministic L0 `(InputHash128 -> CachedResponse)` recording & offline replay cache.
//!
//! Pure synchronous: zero `tokio`, zero `.await`, zero wall-clock reads.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use deltaring_core::{deterministic_hash64, CoreError};

use crate::async_batch::budget::OutputColumnType;
use crate::async_batch::cache_codec::{corrupt, decode_snapshot, encode_snapshot};

/// 128-bit domain-separated deterministic key hash computed from canonical `arrow-row` bytes.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InputHash128 {
    pub hi: u64,
    pub lo: u64,
}

impl InputHash128 {
    #[inline]
    pub fn to_le_bytes(self) -> [u8; 16] {
        let mut out = [0u8; 16];
        out[..8].copy_from_slice(&self.hi.to_le_bytes());
        out[8..].copy_from_slice(&self.lo.to_le_bytes());
        out
    }

    #[inline]
    pub fn from_le_bytes(bytes: [u8; 16]) -> Self {
        let hi = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let lo = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        Self { hi, lo }
    }

    /// Combines schema/type domain hashes with canonical `arrow-row` bytes into a 128-bit key.
    pub fn from_domain_and_row(
        domain_hash_hi: u64,
        domain_hash_lo: u64,
        row_bytes: &[u8],
        scratch: &mut Vec<u8>,
    ) -> Self {
        scratch.clear();
        scratch.reserve(9 + row_bytes.len());
        scratch.push(0xA1);
        scratch.extend_from_slice(&domain_hash_hi.to_le_bytes());
        scratch.extend_from_slice(row_bytes);
        let hi = deterministic_hash64(scratch);

        scratch.clear();
        scratch.push(0x5E);
        scratch.extend_from_slice(&domain_hash_lo.to_le_bytes());
        scratch.extend_from_slice(row_bytes);
        let lo = deterministic_hash64(scratch);

        Self { hi, lo }
    }
}

/// Typed external callout response stored in [`L0DeterministicCache`].
#[derive(Clone, Debug, PartialEq)]
pub enum CachedResponse {
    Float64(f64),
    Int64(i64),
    Utf8(String),
    Binary(Vec<u8>),
    Null,
}

impl CachedResponse {
    /// Returns `true` if this response can be materialized into `target`.
    #[inline]
    pub fn matches_output_type(&self, target: OutputColumnType) -> bool {
        match self {
            Self::Null => true,
            Self::Float64(_) => target == OutputColumnType::Float64,
            Self::Int64(_) => target == OutputColumnType::Int64,
            Self::Utf8(_) => target == OutputColumnType::Utf8View,
            Self::Binary(_) => target == OutputColumnType::BinaryView,
        }
    }

    /// Deterministic accounted memory footprint (`16B` key + `8B` header + payload bytes).
    #[inline]
    pub fn entry_byte_size(&self) -> usize {
        let payload = match self {
            Self::Null => 0,
            Self::Float64(_) | Self::Int64(_) => 8,
            Self::Utf8(s) => s.len(),
            Self::Binary(b) => b.len(),
        };
        24usize.saturating_add(payload)
    }
}

/// Snapshot of [`L0DeterministicCache`] counters and occupancy.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub entries: usize,
    pub used_bytes: usize,
}

#[derive(Clone, Debug)]
struct CacheEntry {
    seq: u64,
    byte_size: usize,
    value: CachedResponse,
}

#[derive(Debug)]
struct CacheInner {
    max_entries: usize,
    max_bytes: usize,
    used_bytes: usize,
    next_seq: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
    entries: HashMap<InputHash128, CacheEntry>,
    order: VecDeque<(u64, InputHash128)>,
}

impl CacheInner {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            max_entries,
            max_bytes,
            used_bytes: 0,
            next_seq: 0,
            hits: 0,
            misses: 0,
            evictions: 0,
            entries: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn compact_order_if_needed(&mut self) {
        let threshold = self.entries.len().saturating_mul(2).max(64);
        if self.order.len() > threshold {
            let entries = &self.entries;
            self.order
                .retain(|(seq, key)| entries.get(key).is_some_and(|e| e.seq == *seq));
        }
    }
}

/// Thread-safe (`Send + Sync`) bounded FIFO cache supporting deterministic offline replay
/// serialization (`to_bytes` / `from_bytes`).
#[derive(Debug)]
pub struct L0DeterministicCache {
    inner: Mutex<CacheInner>,
}

impl L0DeterministicCache {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(CacheInner::new(max_entries, max_bytes)),
        }
    }

    /// Returns `true` if `key` is currently cached without mutating hit/miss counters.
    pub fn contains_key(&self, key: InputHash128) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .contains_key(&key)
    }

    /// Looks up `key`, updating hit/miss counters.
    pub fn get(&self, key: InputHash128) -> Option<CachedResponse> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.entries.get(&key).cloned() {
            guard.hits = guard.hits.saturating_add(1);
            Some(entry.value)
        } else {
            guard.misses = guard.misses.saturating_add(1);
            None
        }
    }

    /// Inserts or overwrites `key -> value` with deterministic FIFO eviction.
    ///
    /// - Removes any existing entry for `key` first so oversize replacements never leave stale data.
    /// - Compacts FIFO tombstones whenever `order.len() > max(2 * entries.len(), 64)`.
    pub fn insert(&self, key: InputHash128, value: CachedResponse) {
        let payload_len_ok = match &value {
            CachedResponse::Utf8(s) => u32::try_from(s.len()).is_ok(),
            CachedResponse::Binary(b) => u32::try_from(b.len()).is_ok(),
            _ => true,
        };
        let entry_bytes = value.entry_byte_size();
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());

        if let Some(prev) = guard.entries.remove(&key) {
            guard.used_bytes = guard.used_bytes.saturating_sub(prev.byte_size);
        }

        if !payload_len_ok || guard.max_entries == 0 || entry_bytes > guard.max_bytes {
            guard.evictions = guard.evictions.saturating_add(1);
            guard.compact_order_if_needed();
            return;
        }

        while guard.entries.len() >= guard.max_entries
            || guard.used_bytes.saturating_add(entry_bytes) > guard.max_bytes
        {
            let Some((old_seq, old_key)) = guard.order.pop_front() else {
                break;
            };
            let is_live = guard
                .entries
                .get(&old_key)
                .is_some_and(|e| e.seq == old_seq);
            if is_live {
                if let Some(removed) = guard.entries.remove(&old_key) {
                    guard.used_bytes = guard.used_bytes.saturating_sub(removed.byte_size);
                    guard.evictions = guard.evictions.saturating_add(1);
                }
            }
        }

        let seq = guard.next_seq;
        guard.next_seq = guard.next_seq.saturating_add(1);
        guard.entries.insert(
            key,
            CacheEntry {
                seq,
                byte_size: entry_bytes,
                value,
            },
        );
        guard.used_bytes = guard.used_bytes.saturating_add(entry_bytes);
        guard.order.push_back((seq, key));
        guard.compact_order_if_needed();
    }

    pub fn stats(&self) -> CacheStats {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        CacheStats {
            hits: guard.hits,
            misses: guard.misses,
            evictions: guard.evictions,
            entries: guard.entries.len(),
            used_bytes: guard.used_bytes,
        }
    }

    pub fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Losslessly serializes all live entries in deterministic FIFO sequence order with a
    /// trailing `deterministic_hash64` integrity checksum.
    pub fn to_bytes(&self) -> Vec<u8> {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let live_iter = guard.order.iter().filter_map(|&(seq, key)| {
            guard
                .entries
                .get(&key)
                .filter(|e| e.seq == seq)
                .map(|e| (key, &e.value))
        });
        encode_snapshot(
            guard.max_entries,
            guard.max_bytes,
            guard.used_bytes,
            guard.entries.len(),
            live_iter,
        )
    }

    /// Checksum-first, OOM-safe decoder for [`Self::to_bytes`].
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, CoreError> {
        let decoded = decode_snapshot(bytes)?;
        let mut inner = CacheInner::new(decoded.max_entries, decoded.max_bytes);
        inner.entries.reserve(decoded.items.len());
        inner.order.reserve(decoded.items.len());

        for (key, value) in decoded.items {
            if inner.entries.contains_key(&key) {
                return Err(corrupt("L0 cache snapshot contains duplicate key"));
            }
            let byte_size = value.entry_byte_size();
            let next_used = inner
                .used_bytes
                .checked_add(byte_size)
                .ok_or_else(|| corrupt("L0 cache used_bytes overflow"))?;
            if next_used > decoded.max_bytes {
                return Err(corrupt("L0 cache snapshot exceeds max_bytes capacity"));
            }
            let seq = inner.next_seq;
            inner.next_seq = inner.next_seq.saturating_add(1);
            inner.entries.insert(
                key,
                CacheEntry {
                    seq,
                    byte_size,
                    value,
                },
            );
            inner.order.push_back((seq, key));
            inner.used_bytes = next_used;
        }

        Ok(Self {
            inner: Mutex::new(inner),
        })
    }
}
