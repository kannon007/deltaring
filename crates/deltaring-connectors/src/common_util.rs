//! Shared Cross-Connector Runtime Helpers (`deltaring-connectors::common_util`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `tokio`:
//! - [`SingleFlightCache`]: thread-safe TTL cache with refresh-coalescing lock and generation guard.
//! - [`validate_full_column_mask`]: rejects partial-column `changed_cols_mask` on full-row sinks.
//! - [`extract_ordered_signs`]: extracts per-row DBSP `+1`/`-1`/`0` signs from `ChangelogBatch`.
//! - [`write_json_escaped_str`]: RFC 8259 JSON string escaping directly into `Vec<u8>`.

#![forbid(unsafe_code)]

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{RecordBatch, UInt8Array};
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind, ORDERED_OP_COLUMN};

/// Default maximum cached entry lifetime (`24h`), preventing `Instant` overflow on huge TTLs.
pub const DEFAULT_MAX_CACHE_TTL: Duration = Duration::from_secs(24 * 3600);

struct CacheEntry<T> {
    value: T,
    expires_at: Instant,
    generation: u64,
}

struct CacheState<T> {
    entry: Option<CacheEntry<T>>,
    generation: u64,
}

/// Cloneable thread-safe TTL cache with thundering-herd refresh coalescing, generation counter,
/// redacted `Debug`, and race-free [`Self::invalidate_if_matches`].
pub struct SingleFlightCache<T> {
    state: Arc<Mutex<CacheState<T>>>,
    refresh_lock: Arc<Mutex<()>>,
    skew: Duration,
    max_ttl: Duration,
}

impl<T> Clone for SingleFlightCache<T> {
    fn clone(&self) -> Self {
        Self {
            state: Arc::clone(&self.state),
            refresh_lock: Arc::clone(&self.refresh_lock),
            skew: self.skew,
            max_ttl: self.max_ttl,
        }
    }
}

impl<T> fmt::Debug for SingleFlightCache<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (has_value, generation) = self.has_value_and_generation();
        f.debug_struct("SingleFlightCache")
            .field("has_value", &has_value)
            .field("generation", &generation)
            .field("skew", &self.skew)
            .finish()
    }
}

impl<T> SingleFlightCache<T> {
    pub fn has_value_and_generation(&self) -> (bool, u64) {
        self.state
            .lock()
            .map(|g| (g.entry.is_some(), g.generation))
            .unwrap_or((false, 0))
    }
}

impl<T: Clone> SingleFlightCache<T> {
    pub fn new(skew: Duration) -> Self {
        Self::with_max_ttl(skew, DEFAULT_MAX_CACHE_TTL)
    }

    pub fn with_max_ttl(skew: Duration, max_ttl: Duration) -> Self {
        Self {
            state: Arc::new(Mutex::new(CacheState { entry: None, generation: 0 })),
            refresh_lock: Arc::new(Mutex::new(())),
            skew,
            max_ttl,
        }
    }

    /// Returns a valid cached value if remaining lifetime exceeds `skew`, otherwise coalesces
    /// concurrent refreshes behind `refresh_lock` and stores `(value, ttl)` atomically.
    pub fn get_or_refresh<F>(&self, fetch: F) -> Result<T, ConnectorError>
    where
        F: FnOnce() -> Result<(T, Duration), ConnectorError>,
    {
        let now = Instant::now();
        {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(ref entry) = guard.entry {
                if now.checked_add(self.skew).is_some_and(|t| t < entry.expires_at) {
                    return Ok(entry.value.clone());
                }
            }
        }
        let _refresh_guard = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        let pre_gen = {
            let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now2 = Instant::now();
            if let Some(ref entry) = guard.entry {
                if now2.checked_add(self.skew).is_some_and(|t| t < entry.expires_at) {
                    return Ok(entry.value.clone());
                }
            }
            guard.generation
        };
        let fetched_at = Instant::now();
        let (value, ttl) = fetch()?;
        let capped_ttl = ttl.min(self.max_ttl);
        let expires_at = fetched_at.checked_add(capped_ttl).unwrap_or(fetched_at);
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.generation == pre_gen {
            guard.generation = guard.generation.wrapping_add(1);
            let generation = guard.generation;
            guard.entry = Some(CacheEntry { value: value.clone(), expires_at, generation });
        }
        Ok(value)
    }

    /// Unconditionally clears any cached value and advances the cache generation.
    pub fn invalidate(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.generation = guard.generation.wrapping_add(1);
        guard.entry = None;
    }

    /// Clears the cached value only if it still equals `expected` (prevents stale invalidation races).
    pub fn invalidate_if_matches(&self, expected: &T) -> bool
    where
        T: PartialEq,
    {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.entry.as_ref().is_some_and(|e| &e.value == expected) {
            guard.generation = guard.generation.wrapping_add(1);
            guard.entry = None;
            return true;
        }
        false
    }
}

/// Rejects partial-column `changed_cols_mask` (any `false` bit) on full-row sinks.
pub fn validate_full_column_mask(
    mask: Option<&[bool]>,
    expected_cols: usize,
    sink_name: &str,
) -> Result<(), ConnectorError> {
    if let Some(m) = mask {
        if m.len() != expected_cols {
            return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
        }
        if m.iter().any(|&c| !c) {
            return Err(ConnectorError::InvalidInput(format!(
                "{sink_name} does not support partial-column masks (supports_partial_column_update = false)"
            )));
        }
    }
    Ok(())
}

/// Extracts per-row DBSP signs (`+1`, `-1`, `0`) from a [`ChangelogBatch`] and drops the
/// internal `__op` column if present. Returns `Ok(None)` when no active rows remain.
pub fn extract_ordered_signs(
    cb: &ChangelogBatch,
) -> Result<Option<(RecordBatch, Vec<i8>, u64)>, ConnectorError> {
    let (src, nrows) = (&cb.batch.payload, cb.batch.payload.num_rows());
    if nrows == 0 {
        return Ok(None);
    }
    let op_idx = src.schema().index_of(ORDERED_OP_COLUMN).ok();
    let op_arr = op_idx.and_then(|i| src.column(i).as_any().downcast_ref::<UInt8Array>());
    let (mut signs, mut count) = (Vec::with_capacity(nrows), 0u64);
    for r in 0..nrows {
        let s = if !cb.batch.is_row_valid(r) {
            0
        } else if let Some(ref zw) = cb.batch.z_weights {
            if zw[r] > 0 { 1 } else if zw[r] < 0 { -1 } else { 0 }
        } else if let Some(ref rk) = cb.row_kinds {
            match rk[r] {
                k if k == RowKind::Insert as u8 || k == RowKind::UpdateAfter as u8 => 1,
                k if k == RowKind::UpdateBefore as u8 || k == RowKind::Delete as u8 => -1,
                _ => 0,
            }
        } else if let Some(arr) = op_arr {
            if arr.value(r) == 1 { -1 } else { 1 }
        } else {
            1
        };
        signs.push(s);
        if s != 0 {
            count += 1;
        }
    }
    if count == 0 {
        return Ok(None);
    }
    let base = match op_idx {
        Some(di) => src.project(&(0..src.num_columns()).filter(|&i| i != di).collect::<Vec<_>>())?,
        None => src.clone(),
    };
    Ok(Some((base, signs, count)))
}

/// Writes `s` as an RFC 8259 JSON-quoted, escaped UTF-8 byte sequence directly into `out`.
#[inline]
pub fn write_json_escaped_str(out: &mut Vec<u8>, s: &str) {
    serde_json::to_writer(out, s).expect("writing JSON string to Vec<u8> cannot fail");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_json_escaped_str_quotes_and_escapes_controls() {
        let mut out = Vec::new();
        write_json_escaped_str(&mut out, "a\"b\\c\n\x08\x0c\x01é");
        assert_eq!(out, r#""a\"b\\c\n\b\f\u0001é""#.as_bytes());
    }
}
