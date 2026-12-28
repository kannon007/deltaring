//! Incremental Cursor, Schema Inference & Streaming CSV Chunker for [`super::files_source`]
//! (`deltaring-connectors::lakehouse::files_source_util`).

#![forbid(unsafe_code)]

mod csv;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(feature = "formats")]
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{ConnectorError, OpaqueCursor};
use serde::{Deserialize, Serialize};

use crate::auth_crypto::{hex_lower, sha256_digest};
use crate::error::LakehouseError;
#[cfg(feature = "formats")]
use crate::lakehouse::files_hive::parse_hive_path_segments;

#[cfg(feature = "formats")]
pub(crate) use csv::ActiveCsvFile;
pub(crate) use csv::infer_csv_schema;

#[derive(Serialize, Deserialize)]
pub(crate) struct FilesSplitCursor {
    pub v: u8,
    pub last_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_mtime_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_incremental: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub emit_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incremental: Option<FilesIncrementalCursor>,
}

/// Append-only emission ledger backing `O(1)` `v: 2` incremental `SplitCursor`s with lossless
/// warm mid-poll resume extraction (never reconstructing seen keys from `discovered_objects`).
#[derive(Default)]
pub(crate) struct FilesEmitTracker {
    emitted_log: Vec<(String, String, Option<i64>)>,
    key_to_seq: HashMap<String, u64>,
    cached_inc: Mutex<Option<(u64, FilesIncrementalCursor)>>,
}

impl FilesEmitTracker {
    pub(crate) fn clear(&mut self) {
        self.emitted_log.clear();
        self.key_to_seq.clear();
        *self.cached_inc.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub(crate) fn record_emitted(&mut self, key: &str, mtime_ms: Option<i64>) -> u64 {
        if let Some(&seq) = self.key_to_seq.get(key) {
            let idx = (seq - 1) as usize;
            if self.emitted_log.get(idx).is_some_and(|(_, _, mt)| *mt == mtime_ms) {
                return seq;
            }
        }
        let seq = self.emitted_log.len() as u64 + 1;
        self.emitted_log.push((key.to_string(), key_hash128_hex(key), mtime_ms));
        self.key_to_seq.insert(key.to_string(), seq);
        seq
    }

    pub(crate) fn match_emit_seq(&self, sc: &FilesSplitCursor) -> Option<u64> {
        let seq = sc.emit_seq?;
        let idx = usize::try_from(seq.checked_sub(1)?).ok()?;
        let (k, _, mt) = self.emitted_log.get(idx)?;
        (k == &sc.last_key && *mt == sc.last_mtime_ms).then_some(seq)
    }

    fn build_resume_cursor(
        &self,
        seq: u64,
        base_inc: Option<&FilesIncrementalCursor>,
    ) -> Option<OpaqueCursor> {
        let seq_usize = usize::try_from(seq).ok()?;
        if seq_usize > self.emitted_log.len() {
            return None;
        }
        let mut guard = self.cached_inc.lock().unwrap_or_else(|e| e.into_inner());
        let (start, mut inc) = match guard.as_ref() {
            Some((cached_seq, cached)) if *cached_seq <= seq => {
                (usize::try_from(*cached_seq).ok()?, cached.clone())
            }
            _ => (0usize, base_inc.cloned().unwrap_or_else(FilesIncrementalCursor::new_v3)),
        };
        for (k, h, mt) in &self.emitted_log[start..seq_usize] {
            inc.record_object_with_hash(k, h, *mt).ok()?;
        }
        *guard = Some((seq, inc.clone()));
        inc.to_opaque().ok()
    }
}

pub(crate) fn extract_files_resume_cursor(
    cursor_bytes: &[u8],
    base_inc: Option<&FilesIncrementalCursor>,
    tracker: &FilesEmitTracker,
) -> Option<OpaqueCursor> {
    let parsed: FilesSplitCursor = serde_json::from_slice(cursor_bytes).ok()?;
    if parsed.v == 1 {
        return parsed.incremental.and_then(|inc| inc.to_opaque().ok());
    }
    if parsed.v != 2 || !parsed.is_incremental {
        return None;
    }
    let seq = tracker.match_emit_seq(&parsed)?;
    tracker.build_resume_cursor(seq, base_inc)
}

/// Strips `norm_prefix` at a segment boundary (`prefix/`), normalizing backslashes to `/`.
pub(crate) fn strip_prefix_for_hive<'a>(rel_key: &'a str, norm_prefix: &str) -> Cow<'a, str> {
    let pfx = norm_prefix.trim_matches('/');
    if pfx.is_empty() {
        return Cow::Borrowed(rel_key);
    }
    if rel_key.contains('\\') {
        let clean = rel_key.replace('\\', "/");
        let trimmed = clean.trim_start_matches('/');
        if let Some(rest) = trimmed.strip_prefix(pfx).and_then(|r| r.strip_prefix('/')) {
            return Cow::Owned(rest.to_string());
        }
        return Cow::Owned(trimmed.to_string());
    }
    let trimmed = rel_key.trim_start_matches('/');
    if let Some(rest) = trimmed.strip_prefix(pfx).and_then(|r| r.strip_prefix('/')) {
        Cow::Borrowed(rest)
    } else {
        Cow::Borrowed(trimmed)
    }
}

pub(crate) const MTIME_SKEW_WINDOW_MS: i64 = 60_000;
pub(crate) const MAX_TRACKED_KEYS_PER_WINDOW: usize = 65_536;

fn key_hash128_hex(key: &str) -> String {
    let digest = sha256_digest(key.as_bytes());
    hex_lower(&digest[..16])
}

/// Timestamp-windowed & bounded-hash incremental watermark for `ObjectStoreFilesSource`.
///
/// Tracks `(high_water_mtime_ms, 60s skew-window seen_in_window)` when `last_modified_ms`
/// is available (failing closed past 65,536 keys in one 60s window), or bounded 128-bit key
/// hashes (failing closed past 65,536) when `last_modified_ms` is absent. Never degrades
/// into lexicographic `by_dir` filtering, while retaining legacy v2 fields for lossless
/// deserialization of persisted cursors.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(crate) struct FilesIncrementalCursor {
    pub v: u8,
    #[serde(default)]
    pub exact_seen: bool,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub seen: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_dir: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_floor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub high_water_mtime_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub seen_in_window: BTreeMap<String, i64>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub seen_hashes: BTreeSet<String>,
}

impl FilesIncrementalCursor {
    pub(crate) fn new_v3() -> Self {
        Self {
            v: 3,
            exact_seen: false,
            seen: BTreeSet::new(),
            by_dir: BTreeMap::new(),
            legacy_floor: None,
            high_water_mtime_ms: None,
            seen_in_window: BTreeMap::new(),
            seen_hashes: BTreeSet::new(),
        }
    }

    pub(crate) fn from_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let raw = cur.raw_bytes();
        if raw.trim_ascii_start().starts_with(b"{") {
            let parsed: Self = serde_json::from_slice(raw)
                .map_err(|e| ConnectorError::Protocol(format!("corrupt JSON files cursor: {e}")))?;
            if !matches!(parsed.v, 2 | 3) {
                return Err(ConnectorError::Protocol(format!("unsupported files cursor version {}", parsed.v)));
            }
            return Ok(parsed);
        }
        let legacy = String::from_utf8(raw.to_vec())
            .map_err(|_| ConnectorError::Protocol("non-UTF8 files incremental cursor".into()))?;
        Ok(Self { legacy_floor: Some(legacy), ..Self::new_v3() })
    }

    pub(crate) fn to_opaque(&self) -> Result<OpaqueCursor, ConnectorError> {
        let bytes = serde_json::to_vec(self).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(OpaqueCursor::opaque_token(bytes))
    }

    pub(crate) fn is_new_object(&self, key: &str, last_modified_ms: Option<i64>) -> bool {
        if let Some(ref floor) = self.legacy_floor {
            if key <= floor.as_str() {
                return false;
            }
        }
        if self.seen.contains(key) {
            return false;
        }
        let h = key_hash128_hex(key);
        if self.seen_hashes.contains(&h) || self.seen_in_window.contains_key(&h) {
            return false;
        }
        if let (Some(mtime_ms), Some(hw)) = (last_modified_ms, self.high_water_mtime_ms) {
            if mtime_ms < hw.saturating_sub(MTIME_SKEW_WINDOW_MS) {
                return false;
            }
        }
        true
    }

    pub(crate) fn advance_high_water_mtime(&mut self, max_mtime_ms: i64) {
        let next = self.high_water_mtime_ms.map_or(max_mtime_ms, |prev| prev.max(max_mtime_ms));
        if self.high_water_mtime_ms != Some(next) {
            self.high_water_mtime_ms = Some(next);
            let cutoff = next.saturating_sub(MTIME_SKEW_WINDOW_MS);
            self.seen_in_window.retain(|_, &mut ts| ts >= cutoff);
        }
    }

    pub(crate) fn record_object(
        &mut self,
        key: &str,
        last_modified_ms: Option<i64>,
    ) -> Result<(), ConnectorError> {
        let h = key_hash128_hex(key);
        self.record_object_with_hash(key, &h, last_modified_ms)
    }

    pub(crate) fn record_object_with_hash(
        &mut self,
        _key: &str,
        h: &str,
        last_modified_ms: Option<i64>,
    ) -> Result<(), ConnectorError> {
        self.v = 3;
        match last_modified_ms {
            Some(mtime_ms) => {
                self.advance_high_water_mtime(mtime_ms);
                let hw = self.high_water_mtime_ms.unwrap_or(mtime_ms);
                if mtime_ms >= hw.saturating_sub(MTIME_SKEW_WINDOW_MS) {
                    if !self.seen_in_window.contains_key(h)
                        && self.seen_in_window.len() >= MAX_TRACKED_KEYS_PER_WINDOW
                    {
                        return Err(ConnectorError::PreflightRejected(format!(
                            "files incremental cursor exceeded {MAX_TRACKED_KEYS_PER_WINDOW} keys within the 60s mtime skew window"
                        )));
                    }
                    self.seen_in_window.insert(h.to_string(), mtime_ms);
                }
            }
            None => {
                if !self.seen_hashes.contains(h)
                    && self.seen_hashes.len() >= MAX_TRACKED_KEYS_PER_WINDOW
                {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "files incremental cursor exceeded {MAX_TRACKED_KEYS_PER_WINDOW} tracked keys without last_modified_ms"
                    )));
                }
                self.seen_hashes.insert(h.to_string());
            }
        }
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.legacy_floor.is_none()
            && self.seen.is_empty()
            && self.by_dir.is_empty()
            && self.high_water_mtime_ms.is_none()
            && self.seen_in_window.is_empty()
            && self.seen_hashes.is_empty()
    }
}

pub(crate) fn normalize_view_schema(schema: &Schema) -> SchemaRef {
    Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| {
                let dt = match f.data_type() {
                    DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
                    DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
                    other => other.clone(),
                };
                Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone())
            })
            .collect::<Vec<_>>(),
    ))
}

pub(crate) fn infer_jsonl_schema(raw: &[u8]) -> Result<SchemaRef, LakehouseError> {
    let (mut ordered, mut idx_map, mut valid_objs) =
        (Vec::<(String, Option<DataType>)>::new(), HashMap::<String, usize>::new(), 0usize);
    for line in raw.split(|&b| b == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l)) {
        if line.iter().all(|b| b.is_ascii_whitespace()) { continue; }
        let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(line) else { continue };
        valid_objs += 1;
        for (k, v) in map {
            let dt = match v {
                serde_json::Value::Null => None, serde_json::Value::Bool(_) => Some(DataType::Boolean),
                serde_json::Value::Number(n) if n.is_i64() => Some(DataType::Int64),
                serde_json::Value::Number(n) if n.is_u64() => Some(DataType::UInt64),
                serde_json::Value::Number(_) => Some(DataType::Float64), _ => Some(DataType::Utf8View),
            };
            if let Some(&pos) = idx_map.get(&k) {
                ordered[pos].1 = match (ordered[pos].1.clone(), dt) {
                    (None, x) | (x, None) => x, (Some(a), Some(b)) if a == b => Some(a),
                    (Some(DataType::Int64), Some(DataType::Float64)) | (Some(DataType::Float64), Some(DataType::Int64)) => Some(DataType::Float64),
                    _ => Some(DataType::Utf8View),
                };
            } else { idx_map.insert(k.clone(), ordered.len()); ordered.push((k, dt)); }
        }
        if valid_objs >= 16 { break; }
    }
    if valid_objs == 0 || ordered.is_empty() {
        return Err(LakehouseError::InvalidInput("empty or malformed JSONL file cannot infer schema (provide explicit schema)".into()));
    }
    Ok(Arc::new(Schema::new(ordered.into_iter().map(|(k, dt)| Field::new(k, dt.unwrap_or(DataType::Utf8View), true)).collect::<Vec<_>>())))
}

pub(crate) fn glob_match(pat: &str, text: &str) -> bool {
    let ((p, t), (mut pi, mut ti, mut star, mut m)) = ((pat.as_bytes(), text.as_bytes()), (0usize, 0usize, None, 0usize));
    while ti < t.len() {
        if pi < p.len() && (p[pi] == t[ti] || p[pi] == b'?') { pi += 1; ti += 1; }
        else if pi < p.len() && p[pi] == b'*' { star = Some(pi); pi += 1; m = ti; }
        else if let Some(sp) = star { pi = sp + 1; m += 1; ti = m; }
        else { return false; }
    }
    while pi < p.len() && p[pi] == b'*' { pi += 1; }
    pi == p.len()
}

#[cfg(feature = "formats")]
pub(crate) fn build_file_decode_schema(target: &SchemaRef, rel_key: &str, present: &HashSet<String>) -> (SchemaRef, bool) {
    let hive_cols: HashSet<String> = parse_hive_path_segments(rel_key).into_iter().map(|(k, _)| k).collect();
    if hive_cols.is_empty() { return (Arc::clone(target), false); }
    let fields: Vec<Arc<Field>> = target.fields().iter().filter(|f| !hive_cols.contains(f.name()) || present.contains(f.name())).cloned().collect();
    if fields.len() == target.fields().len() || fields.is_empty() { (Arc::clone(target), false) }
    else { (Arc::new(Schema::new_with_metadata(fields, target.metadata().clone())), true) }
}

#[cfg(feature = "formats")]
pub(crate) fn first_jsonl_keys(raw: &[u8]) -> HashSet<String> {
    raw.split(|&b| b == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l))
        .filter(|l| !l.iter().all(|b| b.is_ascii_whitespace()))
        .find_map(|l| match serde_json::from_slice::<serde_json::Value>(l).ok()? {
            serde_json::Value::Object(m) => Some(m.into_iter().map(|(k, _)| k).collect()), _ => None,
        }).unwrap_or_default()
}
