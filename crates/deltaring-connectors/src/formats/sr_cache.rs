//! Bounded Immutable & Negative Caches for Confluent / Redpanda Schema Registry (`formats::sr_cache`).
//!
//! Enforces strict memory bounds (`1_024` cached schemas / negative entries), fast-rejects
//! impossible Confluent wire IDs (`id == 0 || id > i32::MAX as u32`) with zero HTTP calls,
//! and caps new uncached per-batch SR HTTP fetches (`32`/batch) to block forged-ID DoS.

#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use arrow_schema::Schema;
use deltaring_connector::ConnectorError;

use super::sr_schema::inv;
use super::EncodedMessage;

pub(super) fn sanitize_schema_ident(raw: &str, prefix: &str) -> String {
    let safe: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect();
    if safe.is_empty() || safe.as_bytes()[0].is_ascii_digit() {
        format!("{prefix}{safe}")
    } else {
        safe
    }
}

pub(super) fn unique_sanitized_ident(raw: &str, prefix: &str, used: &mut HashSet<String>) -> String {
    let base = sanitize_schema_ident(raw, prefix);
    if used.insert(base.clone()) {
        return base;
    }
    let mut n = 2usize;
    loop {
        let cand = format!("{base}_{n}");
        if used.insert(cand.clone()) {
            return cand;
        }
        n += 1;
    }
}

/// Resolves wire schema field names (Avro/Protobuf) to Arrow column indices, preserving bijective
/// sanitized names (`unique_sanitized_ident`, e.g., `["a-b", "a_b"] -> ["a_b", "a_b_2"]`).
pub(crate) fn resolve_wire_to_arrow_indices(
    wire_names: &[&str],
    arrow_schema: &Schema,
) -> Vec<Option<usize>> {
    let mut out = vec![None; wire_names.len()];
    let mut claimed = vec![false; arrow_schema.fields().len()];
    if wire_names.iter().all(|w| arrow_schema.index_of(w).is_ok()) {
        for (wi, w) in wire_names.iter().enumerate() {
            if let Ok(ci) = arrow_schema.index_of(w) {
                if !claimed[ci] {
                    out[wi] = Some(ci);
                    claimed[ci] = true;
                }
            }
        }
        return out;
    }
    let mut used = HashSet::with_capacity(arrow_schema.fields().len());
    let mut sanitized_map = HashMap::with_capacity(arrow_schema.fields().len());
    for (ci, f) in arrow_schema.fields().iter().enumerate() {
        sanitized_map.insert(unique_sanitized_ident(f.name(), "f_", &mut used), ci);
    }
    let prefer_sanitized = wire_names
        .iter()
        .any(|w| arrow_schema.index_of(w).is_err() && sanitized_map.contains_key(*w));
    if prefer_sanitized {
        for (wi, w) in wire_names.iter().enumerate() {
            if let Some(&ci) = sanitized_map.get(*w) {
                if !claimed[ci] {
                    out[wi] = Some(ci);
                    claimed[ci] = true;
                }
            }
        }
        for (wi, w) in wire_names.iter().enumerate() {
            if out[wi].is_none() && !sanitized_map.contains_key(*w) {
                if let Ok(ci) = arrow_schema.index_of(w) {
                    if !claimed[ci] {
                        out[wi] = Some(ci);
                        claimed[ci] = true;
                    }
                }
            }
        }
    } else {
        for (wi, w) in wire_names.iter().enumerate() {
            if let Ok(ci) = arrow_schema.index_of(w) {
                if !claimed[ci] {
                    out[wi] = Some(ci);
                    claimed[ci] = true;
                }
            }
        }
    }
    out
}

pub const CONFLUENT_MAGIC_BYTE: u8 = 0x00;
pub const CONFLUENT_HEADER_LEN: usize = 5;

pub(super) const MAX_SR_CACHE_ENTRIES: usize = 1_024;
pub(super) const MAX_SR_NEG_CACHE_ENTRIES: usize = 1_024;
pub(super) const MAX_UNCACHED_SR_LOOKUPS_PER_BATCH: usize = 32;
pub(super) const SR_NEG_CACHE_TTL: Duration = Duration::from_secs(30);

/// Parses a Confluent 5-byte wire header `[0x00, id_be[0..4]]` directly from a slice.
pub fn parse_wire_header(raw: &[u8]) -> Result<(u32, &[u8]), ConnectorError> {
    if raw.len() < CONFLUENT_HEADER_LEN || raw[0] != CONFLUENT_MAGIC_BYTE {
        return Err(inv("invalid Confluent 5-byte wire header (magic != 0x00 or len < 5)"));
    }
    Ok((u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]), &raw[CONFLUENT_HEADER_LEN..]))
}

/// Appends a Confluent 5-byte wire header `[0x00, id_be[0..4]]` into `out`.
pub fn write_wire_header(out: &mut Vec<u8>, schema_id: u32) {
    out.push(CONFLUENT_MAGIC_BYTE);
    out.extend_from_slice(&schema_id.to_be_bytes());
}

pub(super) fn prepend_prefix(mut msgs: Vec<EncodedMessage>, prefix: &[u8]) -> Vec<EncodedMessage> {
    for m in &mut msgs {
        if let Some(ref pl) = m.value {
            let mut framed = Vec::with_capacity(prefix.len() + pl.len());
            framed.extend_from_slice(prefix);
            framed.extend_from_slice(pl);
            m.value = Some(framed);
        }
    }
    msgs
}

/// Confluent / Redpanda / Karapace global schema IDs are strictly positive signed 32-bit integers.
#[inline]
pub(super) fn is_valid_sr_schema_id(id: u32) -> bool {
    id != 0 && id <= i32::MAX as u32
}

/// FIFO-bounded map keyed by Schema Registry `u32` ID with $O(1)$ read-lock hits.
pub(super) struct BoundedSrCache<V> {
    map: HashMap<u32, V>,
    order: VecDeque<u32>,
    cap: usize,
}

impl<V> BoundedSrCache<V> {
    pub(super) fn new(cap: usize) -> Self {
        let cap = cap.max(1);
        Self { map: HashMap::new(), order: VecDeque::new(), cap }
    }

    pub(super) fn with_default_cap() -> Self {
        Self::new(MAX_SR_CACHE_ENTRIES)
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.map.len()
    }

    #[inline]
    pub(super) fn contains_key(&self, id: &u32) -> bool {
        self.map.contains_key(id)
    }

    #[inline]
    pub(super) fn get(&self, id: &u32) -> Option<&V> {
        self.map.get(id)
    }

    pub(super) fn insert_or_get(&mut self, id: u32, val: V) -> &V {
        if !self.map.contains_key(&id) {
            while self.map.len() >= self.cap {
                let Some(oldest) = self.order.pop_front() else { break };
                self.map.remove(&oldest);
            }
            self.order.push_back(id);
            self.map.insert(id, val);
        }
        self.map.get(&id).expect("entry just inserted")
    }
}

/// Bounded TTL negative cache for 404 or incompatible/uncompilable Schema Registry IDs.
pub(super) struct TtlNegCache {
    entries: HashMap<u32, Instant>,
    cap: usize,
    ttl: Duration,
}

impl TtlNegCache {
    pub(super) fn new(cap: usize, ttl: Duration) -> Self {
        Self { entries: HashMap::new(), cap: cap.max(1), ttl }
    }

    pub(super) fn with_default_cap() -> Self {
        Self::new(MAX_SR_NEG_CACHE_ENTRIES, SR_NEG_CACHE_TTL)
    }

    #[inline]
    pub(super) fn is_negative(&self, id: u32) -> bool {
        self.entries.get(&id).is_some_and(|&exp| Instant::now() < exp)
    }

    pub(super) fn mark_negative(&mut self, id: u32) {
        let now = Instant::now();
        if self.entries.len() >= self.cap && !self.entries.contains_key(&id) {
            self.entries.retain(|_, exp| *exp > now);
            if self.entries.len() >= self.cap {
                if let Some(&oldest) = self.entries.iter().min_by_key(|(_, exp)| *exp).map(|(k, _)| k) {
                    self.entries.remove(&oldest);
                }
            }
        }
        self.entries.insert(id, now + self.ttl);
    }

    #[inline]
    pub(super) fn remove(&mut self, id: u32) {
        self.entries.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};

    fn mk_schema(names: &[&str]) -> Schema {
        Schema::new(names.iter().map(|n| Field::new(*n, DataType::Int64, true)).collect::<Vec<_>>())
    }

    #[test]
    fn r4_p1_3_resolve_wire_to_arrow_indices_precedence_and_injectivity() {
        let s_col = mk_schema(&["a-b", "a_b"]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "a_b_2", "extra"], &s_col), vec![Some(0), Some(1), None]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "a_b_2"], &s_col), vec![Some(0), Some(1)]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b"], &s_col), vec![Some(1)]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "extra"], &s_col), vec![Some(1), None]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "a_b", "extra"], &s_col), vec![Some(1), None, None]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "a_b", "a_b_2"], &s_col), vec![Some(0), None, Some(1)]);

        let s3 = mk_schema(&["a-b", "a_b", "x-y"]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "a_b", "x_y"], &s3), vec![Some(0), None, Some(2)]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "x_y", "extra"], &s3), vec![Some(0), Some(2), None]);

        let s_dis = mk_schema(&["a-b", "x"]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "extra"], &s_dis), vec![Some(0), None]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "x"], &s_dis), vec![Some(0), Some(1)]);

        let s_rev = mk_schema(&["a_b", "a-b"]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "a_b_2", "extra"], &s_rev), vec![Some(0), Some(1), None]);

        let s_raw = mk_schema(&["a_b", "c"]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "c"], &s_raw), vec![Some(0), Some(1)]);
        assert_eq!(resolve_wire_to_arrow_indices(&["a_b", "a_b"], &s_raw), vec![Some(0), None]);
    }
}
