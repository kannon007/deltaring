//! Incremental Cursor, Schema Inference & Streaming CSV Chunker for [`super::files_source`]
//! (`deltaring-connectors::lakehouse::files_source_util`).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(feature = "formats")]
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{ConnectorError, OpaqueCursor};
#[cfg(feature = "formats")]
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::auth_crypto::{hex_lower, sha256_digest};
use crate::error::LakehouseError;
#[cfg(feature = "formats")]
use crate::lakehouse::files_hive::{inject_hive_into_delta_batch, parse_hive_path_segments};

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
        self.v = 3;
        let h = key_hash128_hex(key);
        match last_modified_ms {
            Some(mtime_ms) => {
                self.advance_high_water_mtime(mtime_ms);
                let hw = self.high_water_mtime_ms.unwrap_or(mtime_ms);
                if mtime_ms >= hw.saturating_sub(MTIME_SKEW_WINDOW_MS) {
                    if !self.seen_in_window.contains_key(&h)
                        && self.seen_in_window.len() >= MAX_TRACKED_KEYS_PER_WINDOW
                    {
                        return Err(ConnectorError::PreflightRejected(format!(
                            "files incremental cursor exceeded {MAX_TRACKED_KEYS_PER_WINDOW} keys within the 60s mtime skew window"
                        )));
                    }
                    self.seen_in_window.insert(h, mtime_ms);
                }
            }
            None => {
                if !self.seen_hashes.contains(&h)
                    && self.seen_hashes.len() >= MAX_TRACKED_KEYS_PER_WINDOW
                {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "files incremental cursor exceeded {MAX_TRACKED_KEYS_PER_WINDOW} tracked keys without last_modified_ms"
                    )));
                }
                self.seen_hashes.insert(h);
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

fn parse_csv_row_fields(line: &str, delim: u8) -> Vec<String> {
    let bytes = line.as_bytes();
    let (mut out, mut i) = (Vec::new(), 0usize);
    loop {
        if i >= bytes.len() { out.push(String::new()); break; }
        if bytes[i] == b'"' {
            i += 1;
            let mut cell = String::new();
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if bytes.get(i + 1) == Some(&b'"') { cell.push('"'); i += 2; }
                    else { i += 1; break; }
                } else {
                    let ch = line[i..].chars().next().unwrap_or('\0');
                    cell.push(ch); i += ch.len_utf8();
                }
            }
            while i < bytes.len() && bytes[i] != delim { i += 1; }
            out.push(cell);
            if i < bytes.len() && bytes[i] == delim { i += 1; continue; }
            break;
        }
        let start = i;
        while i < bytes.len() && bytes[i] != delim { i += 1; }
        out.push(line[start..i].trim().to_string());
        if i < bytes.len() && bytes[i] == delim { i += 1; continue; }
        break;
    }
    out
}

pub(crate) fn infer_csv_schema(raw: &[u8], delim: u8, has_header: bool) -> Result<SchemaRef, LakehouseError> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| LakehouseError::InvalidInput("CSV file is not valid UTF-8".into()))?;
    let first = text.lines().find(|l| !l.trim().is_empty())
        .ok_or_else(|| LakehouseError::InvalidInput("empty CSV file cannot infer schema".into()))?;
    let cols = parse_csv_row_fields(first, delim);
    let fields: Vec<Field> = if has_header {
        cols.into_iter().enumerate().map(|(i, col)| {
            let clean = col.trim();
            Field::new(if clean.is_empty() { format!("col_{i}") } else { clean.to_string() }, DataType::Utf8View, true)
        }).collect()
    } else {
        (0..cols.len()).map(|i| Field::new(format!("col_{i}"), DataType::Utf8View, true)).collect()
    };
    Ok(Arc::new(Schema::new(fields)))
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

#[cfg(feature = "formats")]
fn csv_present_columns(raw: &[u8], delim: u8, has_header: bool, target: &SchemaRef, rel_key: &str) -> HashSet<String> {
    let Ok(text) = std::str::from_utf8(raw) else { return HashSet::new() };
    let Some(first) = text.lines().find(|l| !l.trim().is_empty()) else { return HashSet::new() };
    let cols = parse_csv_row_fields(first, delim);
    if has_header {
        return cols.into_iter().map(|c| c.trim().to_string()).collect();
    }
    let hive_cols: HashSet<String> = parse_hive_path_segments(rel_key).into_iter().map(|(k, _)| k).collect();
    let hive_in_target = target.fields().iter().filter(|f| hive_cols.contains(f.name())).count();
    if cols.len() + hive_in_target == target.fields().len() { HashSet::new() }
    else { target.fields().iter().map(|f| f.name().clone()).collect() }
}

#[cfg(feature = "formats")]
fn skip_blank_lines(raw: &[u8], pos: &mut usize) {
    while *pos < raw.len() {
        if raw[*pos] == b'\r' && raw.get(*pos + 1) == Some(&b'\n') { *pos += 2; }
        else if raw[*pos] == b'\n' { *pos += 1; }
        else { break; }
    }
}

#[cfg(feature = "formats")]
fn scan_one_csv_record(raw: &[u8], pos: &mut usize) -> Option<(usize, usize)> {
    skip_blank_lines(raw, pos);
    if *pos >= raw.len() { return None; }
    let (start, mut in_quotes) = (*pos, false);
    while *pos < raw.len() {
        let b = raw[*pos];
        if b == b'"' {
            if in_quotes && raw.get(*pos + 1) == Some(&b'"') { *pos += 2; continue; }
            in_quotes = !in_quotes; *pos += 1; continue;
        }
        if !in_quotes && b == b'\n' {
            let end = if *pos > start && raw[*pos - 1] == b'\r' { *pos - 1 } else { *pos };
            *pos += 1;
            return Some((start, end));
        }
        *pos += 1;
    }
    let end = if *pos > start && raw[*pos - 1] == b'\r' { *pos - 1 } else { *pos };
    Some((start, end))
}

#[cfg(feature = "formats")]
pub(crate) struct ActiveCsvFile {
    key: String, raw: Vec<u8>, offset: usize, header_line: Vec<u8>,
    delimiter: u8, has_header: bool, null_literal: Option<String>,
    decode_schema: SchemaRef, inject_hive: bool,
}

#[cfg(feature = "formats")]
impl ActiveCsvFile {
    pub(crate) fn open(
        key: String, raw: Vec<u8>, delimiter: u8, has_header: bool,
        null_literal: Option<String>, target_schema: &SchemaRef, infer_hive_partitions: bool,
    ) -> Self {
        let (decode_schema, inject_hive) = if infer_hive_partitions {
            build_file_decode_schema(
                target_schema, &key,
                &csv_present_columns(&raw, delimiter, has_header, target_schema, &key),
            )
        } else { (Arc::clone(target_schema), false) };
        let mut offset = 0usize;
        let header_line = if has_header {
            scan_one_csv_record(&raw, &mut offset).map(|(s, e)| raw[s..e].to_vec()).unwrap_or_default()
        } else { Vec::new() };
        Self { key, raw, offset, header_line, delimiter, has_header, null_literal, decode_schema, inject_hive }
    }

    pub(crate) fn next_chunk(
        &mut self, batch_size: usize, pipeline_id: u32, split_id: u64, target_schema: &SchemaRef,
    ) -> Result<Option<DeltaBatch>, ConnectorError> {
        use crate::formats::{CsvCodec, StreamFormatCodec};
        loop {
            skip_blank_lines(&self.raw, &mut self.offset);
            if self.offset >= self.raw.len() { return Ok(None); }
            let (chunk_start, mut rows) = (self.offset, 0usize);
            while rows < batch_size.max(1) && scan_one_csv_record(&self.raw, &mut self.offset).is_some() {
                rows += 1;
            }
            if rows == 0 { return Ok(None); }
            let body_slice = &self.raw[chunk_start..self.offset];
            let chunk_buf: Vec<u8>;
            let payload: &[u8] = if self.has_header && !self.header_line.is_empty() {
                let mut buf = Vec::with_capacity(self.header_line.len() + 1 + body_slice.len());
                buf.extend_from_slice(&self.header_line);
                buf.push(b'\n');
                buf.extend_from_slice(body_slice);
                chunk_buf = buf;
                &chunk_buf
            } else { body_slice };
            let codec = CsvCodec {
                delimiter: self.delimiter, quote: b'"', escape: None,
                has_header: self.has_header && !self.header_line.is_empty(),
                null_literal: self.null_literal.clone(),
            };
            let mut db = codec.decode_batch(&[(payload, 0)], &self.decode_schema, pipeline_id, 1, split_id + 1)?.batch;
            if db.num_rows() == 0 { continue; }
            if self.inject_hive { db = inject_hive_into_delta_batch(db, &self.key, target_schema)?; }
            return Ok(Some(db));
        }
    }
}
