//! Pure Safe Rust, zero-dependency Apache Avro OCF 1.11 encoder & decoder for Apache Iceberg v2
//! Manifest Lists (`manifest_file`) and Manifest Files (`manifest_entry`).
//!
//! Guarantees bit-exact determinism (16-byte `sync_marker` via `deterministic_hash64`, zero
//! wall-clock/RNG) and bounded allocations against adversarial/malformed wire inputs.

use std::collections::BTreeMap;

use deltaring_core::deterministic_hash64;

use crate::lakehouse::LakehouseError;

pub const AVRO_OCF_MAGIC: [u8; 4] = *b"Obj\x01";
pub type AvroHeaderMetadata = BTreeMap<String, Vec<u8>>;
const MAX_AVRO_FIELD_BYTES: usize = 4 * 1024 * 1024;
const MAX_AVRO_ARRAY_ITEMS: usize = 65_536;
const MAX_OCF_TOTAL_RECORDS: usize = 100_000;pub const MANIFEST_LIST_AVRO_SCHEMA: &str = concat!(
    r#"{"type":"record","name":"manifest_file","fields":["#,
    r#"{"name":"manifest_path","type":"string","field-id":500},{"name":"manifest_length","type":"long","field-id":501},"#,
    r#"{"name":"partition_spec_id","type":"int","field-id":502},{"name":"content","type":"int","field-id":517},"#,
    r#"{"name":"sequence_number","type":"long","field-id":515},{"name":"min_sequence_number","type":"long","field-id":516},"#,
    r#"{"name":"added_snapshot_id","type":"long","field-id":503},{"name":"added_files_count","type":"int","field-id":504},"#,
    r#"{"name":"existing_files_count","type":"int","field-id":505},{"name":"deleted_files_count","type":"int","field-id":506},"#,
    r#"{"name":"added_rows_count","type":"long","field-id":512},{"name":"existing_rows_count","type":"long","field-id":513},"#,
    r#"{"name":"deleted_rows_count","type":"long","field-id":514},"#,
    r#"{"name":"partitions","type":["null",{"type":"array","element-id":508,"items":{"type":"record","name":"r508","fields":["#,
    r#"{"name":"contains_null","type":"boolean","field-id":509},{"name":"contains_nan","type":["null","boolean"],"default":null,"field-id":518},"#,
    r#"{"name":"lower_bound","type":["null","bytes"],"default":null,"field-id":510},{"name":"upper_bound","type":["null","bytes"],"default":null,"field-id":511}]}}],"default":null,"field-id":507},"#,
    r#"{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":519}]}"#,
);

pub const MANIFEST_ENTRY_AVRO_SCHEMA: &str = concat!(
    r#"{"type":"record","name":"manifest_entry","fields":["#,
    r#"{"name":"status","type":"int","field-id":0},{"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},"#,
    r#"{"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},{"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},"#,
    r#"{"name":"data_file","type":{"type":"record","name":"r2","fields":["#,
    r#"{"name":"content","type":"int","field-id":134},{"name":"file_path","type":"string","field-id":100},"#,
    r#"{"name":"file_format","type":"string","field-id":101},{"name":"partition","type":{"type":"record","name":"r102","fields":[]},"field-id":102},"#,
    r#"{"name":"record_count","type":"long","field-id":103},{"name":"file_size_in_bytes","type":"long","field-id":104},"#,
    r#"{"name":"column_sizes","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]}}],"default":null,"field-id":108},"#,
    r#"{"name":"value_counts","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]}}],"default":null,"field-id":109},"#,
    r#"{"name":"null_value_counts","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]}}],"default":null,"field-id":110},"#,
    r#"{"name":"nan_value_counts","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k138_v139","fields":[{"name":"key","type":"int","field-id":138},{"name":"value","type":"long","field-id":139}]}}],"default":null,"field-id":137},"#,
    r#"{"name":"lower_bounds","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]}}],"default":null,"field-id":125},"#,
    r#"{"name":"upper_bounds","type":["null",{"type":"array","logicalType":"map","items":{"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]}}],"default":null,"field-id":128},"#,
    r#"{"name":"key_metadata","type":["null","bytes"],"default":null,"field-id":131},{"name":"split_offsets","type":["null",{"type":"array","element-id":133,"items":"long"}],"default":null,"field-id":132},"#,
    r#"{"name":"equality_ids","type":["null",{"type":"array","element-id":136,"items":"int"}],"default":null,"field-id":135},{"name":"sort_order_id","type":["null","int"],"default":null,"field-id":140}]},"field-id":2}]}"#,
);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionFieldSummary {
    pub contains_null: bool, pub contains_nan: Option<bool>,
    pub lower_bound: Option<Vec<u8>>, pub upper_bound: Option<Vec<u8>>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestListEntry {
    pub manifest_path: String, pub manifest_length: i64, pub partition_spec_id: i32,
    pub content: i32, pub sequence_number: i64, pub min_sequence_number: i64,
    pub added_snapshot_id: i64, pub added_files_count: i32, pub existing_files_count: i32,
    pub deleted_files_count: i32, pub added_rows_count: i64, pub existing_rows_count: i64,
    pub deleted_rows_count: i64, pub partitions: Option<Vec<PartitionFieldSummary>>,
    pub key_metadata: Option<Vec<u8>>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestDataFile {
    pub content: i32, pub file_path: String, pub file_format: String,
    pub record_count: i64, pub file_size_in_bytes: i64,
    pub column_sizes: Option<BTreeMap<i32, i64>>, pub value_counts: Option<BTreeMap<i32, i64>>,
    pub null_value_counts: Option<BTreeMap<i32, i64>>, pub nan_value_counts: Option<BTreeMap<i32, i64>>,
    pub lower_bounds: Option<BTreeMap<i32, Vec<u8>>>, pub upper_bounds: Option<BTreeMap<i32, Vec<u8>>>,
    pub key_metadata: Option<Vec<u8>>, pub split_offsets: Option<Vec<i64>>,
    pub equality_ids: Option<Vec<i32>>, pub sort_order_id: Option<i32>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManifestEntryRecord {
    pub status: i32, pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>, pub file_sequence_number: Option<i64>,
    pub data_file: ManifestDataFile,
}

fn put_varint(buf: &mut Vec<u8>, mut u: u64) {
    while (u & !0x7F) != 0 {
        buf.push(((u as u8) & 0x7F) | 0x80);
        u >>= 7;
    }
    buf.push(u as u8);
}

fn put_long(buf: &mut Vec<u8>, v: i64) { put_varint(buf, ((v as u64) << 1) ^ ((v >> 63) as u64)); }
fn put_int(buf: &mut Vec<u8>, v: i32) { put_varint(buf, u64::from(((v as u32) << 1) ^ ((v >> 31) as u32))); }
fn put_bool(buf: &mut Vec<u8>, v: bool) { buf.push(u8::from(v)); }
fn put_bytes(buf: &mut Vec<u8>, b: &[u8]) { put_long(buf, b.len() as i64); buf.extend_from_slice(b); }
fn put_str(buf: &mut Vec<u8>, s: &str) { put_bytes(buf, s.as_bytes()); }

fn put_opt<T>(buf: &mut Vec<u8>, v: Option<T>, f: impl FnOnce(&mut Vec<u8>, T)) {
    match v {
        None => put_long(buf, 0),
        Some(inner) => { put_long(buf, 1); f(buf, inner); }
    }
}

fn put_array<T>(buf: &mut Vec<u8>, items: &[T], mut f: impl FnMut(&mut Vec<u8>, &T)) {
    if !items.is_empty() {
        put_long(buf, items.len() as i64);
        for item in items { f(buf, item); }
    }
    put_long(buf, 0);
}

fn put_kv_map<V>(buf: &mut Vec<u8>, map: Option<&BTreeMap<i32, V>>, mut f: impl FnMut(&mut Vec<u8>, &V)) {
    put_opt(buf, map, |b, m| {
        if !m.is_empty() {
            put_long(b, m.len() as i64);
            for (&k, v) in m { put_int(b, k); f(b, v); }
        }
        put_long(b, 0);
    });
}

fn deterministic_sync_marker(header_meta: &[(&str, &[u8])], body: &[u8]) -> [u8; 16] {
    let mut seed = Vec::with_capacity(64 + body.len().min(4096));
    seed.extend_from_slice(b"docf-hi\0");
    for (k, v) in header_meta {
        seed.extend_from_slice(k.as_bytes());
        seed.push(0x1F);
        seed.extend_from_slice(v);
        seed.push(0x1E);
    }
    seed.extend_from_slice(&(body.len() as u64).to_le_bytes());
    seed.extend_from_slice(&deterministic_hash64(body).to_le_bytes());
    let hi = deterministic_hash64(&seed);
    seed[..8].copy_from_slice(b"docf-lo\0");
    let lo = deterministic_hash64(&seed);
    let mut marker = [0u8; 16];
    marker[..8].copy_from_slice(&hi.to_le_bytes());
    marker[8..].copy_from_slice(&lo.to_le_bytes());
    marker
}

fn write_ocf(header_meta: &[(&str, &[u8])], record_count: usize, body: &[u8]) -> Vec<u8> {
    let sync = deterministic_sync_marker(header_meta, body);
    let mut out = Vec::with_capacity(256 + body.len());
    out.extend_from_slice(&AVRO_OCF_MAGIC);
    put_long(&mut out, header_meta.len() as i64);
    for (k, v) in header_meta { put_str(&mut out, k); put_bytes(&mut out, v); }
    put_long(&mut out, 0);
    out.extend_from_slice(&sync);
    if record_count > 0 {
        put_long(&mut out, record_count as i64);
        put_long(&mut out, body.len() as i64);
        out.extend_from_slice(body);
        out.extend_from_slice(&sync);
    }
    out
}

struct AvroReader<'a> { data: &'a [u8], pos: usize }

impl<'a> AvroReader<'a> {
    fn new(data: &'a [u8]) -> Self { Self { data, pos: 0 } }
    fn remaining(&self) -> usize { self.data.len().saturating_sub(self.pos) }
    fn is_eof(&self) -> bool { self.pos >= self.data.len() }
    fn err(msg: impl Into<String>) -> LakehouseError { LakehouseError::InvalidInput(msg.into()) }

    fn read_u8(&mut self) -> Result<u8, LakehouseError> {
        let b = *self.data.get(self.pos).ok_or_else(|| Self::err("avro: unexpected EOF"))?;
        self.pos += 1;
        Ok(b)
    }

    fn read_exact(&mut self, n: usize) -> Result<&'a [u8], LakehouseError> {
        if n > self.remaining() { return Err(Self::err("avro: truncated payload")); }
        let s = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn read_long(&mut self) -> Result<i64, LakehouseError> {
        let (mut u, mut shift) = (0u64, 0u32);
        loop {
            let b = self.read_u8()?;
            if shift == 63 && b > 1 { return Err(Self::err("avro: varint overflow")); }
            u |= u64::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 { break; }
            shift += 7;
            if shift > 63 { return Err(Self::err("avro: varint exceeds 10 bytes")); }
        }
        Ok(((u >> 1) as i64) ^ ((u & 1) as i64).wrapping_neg())
    }
    fn read_int(&mut self) -> Result<i32, LakehouseError> {
        i32::try_from(self.read_long()?).map_err(|_| Self::err("avro: int out of i32 range"))
    }
    fn read_bool(&mut self) -> Result<bool, LakehouseError> {
        match self.read_u8()? { 0 => Ok(false), 1 => Ok(true), b => Err(Self::err(format!("avro: bad bool {b:#04x}"))) }
    }
    fn read_bytes(&mut self) -> Result<Vec<u8>, LakehouseError> {
        let n = usize::try_from(self.read_long()?).map_err(|_| Self::err("avro: bad bytes len"))?;
        if n > MAX_AVRO_FIELD_BYTES || n > self.remaining() { return Err(Self::err("avro: bytes len out of bounds")); }
        Ok(self.read_exact(n)?.to_vec())
    }
    fn read_str(&mut self) -> Result<String, LakehouseError> {
        String::from_utf8(self.read_bytes()?).map_err(|_| Self::err("avro: invalid UTF-8"))
    }
    fn read_opt<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, LakehouseError>) -> Result<Option<T>, LakehouseError> {
        match self.read_long()? { 0 => Ok(None), 1 => Ok(Some(f(self)?)), i => Err(Self::err(format!("avro: bad union {i}"))) }
    }

    fn read_blocks(&mut self, mut on_item: impl FnMut(&mut Self) -> Result<(), LakehouseError>) -> Result<(), LakehouseError> {
        let mut total = 0usize;
        loop {
            let raw = self.read_long()?;
            if raw == 0 { break; }
            let count = if raw < 0 {
                let b_len = self.read_long()?;
                if b_len < 0 || (b_len as usize) > self.remaining() {
                    return Err(Self::err("avro: invalid negative-block byte length"));
                }
                let pos = raw.checked_neg().ok_or_else(|| Self::err("avro: block count overflow"))?;
                usize::try_from(pos).map_err(|_| Self::err("avro: block count overflow"))?
            } else {
                usize::try_from(raw).map_err(|_| Self::err("avro: block count overflow"))?
            };
            total = total.checked_add(count).filter(|&t| t <= MAX_AVRO_ARRAY_ITEMS)
                .ok_or_else(|| Self::err("avro: array/map exceeds item cap"))?;
            for _ in 0..count { on_item(self)?; }
        }
        Ok(())
    }

    fn read_opt_vec<T>(&mut self, mut item: impl FnMut(&mut Self) -> Result<T, LakehouseError>) -> Result<Option<Vec<T>>, LakehouseError> {
        self.read_opt(|r| {
            let mut v = Vec::new();
            r.read_blocks(|r2| { v.push(item(r2)?); Ok(()) })?;
            Ok(v)
        })
    }

    fn read_kv_map<V>(&mut self, mut read_v: impl FnMut(&mut Self) -> Result<V, LakehouseError>) -> Result<Option<BTreeMap<i32, V>>, LakehouseError> {
        self.read_opt(|r| {
            let mut m = BTreeMap::new();
            r.read_blocks(|r2| { let k = r2.read_int()?; m.insert(k, read_v(r2)?); Ok(()) })?;
            Ok(m)
        })
    }
}

fn read_ocf<T>(
    bytes: &[u8],
    mut decode_one: impl FnMut(&mut AvroReader<'_>) -> Result<T, LakehouseError>,
) -> Result<(AvroHeaderMetadata, Vec<T>), LakehouseError> {
    let mut r = AvroReader::new(bytes);
    if r.read_exact(4)? != AVRO_OCF_MAGIC { return Err(AvroReader::err("avro ocf: invalid magic")); }
    let mut meta = BTreeMap::new();
    r.read_blocks(|r2| { let k = r2.read_str()?; meta.insert(k, r2.read_bytes()?); Ok(()) })?;
    if !meta.contains_key("avro.schema") { return Err(AvroReader::err("avro ocf: missing avro.schema")); }
    if let Some(codec) = meta.get("avro.codec") {
        if codec.as_slice() != b"null" {
            return Err(AvroReader::err(format!("avro ocf: unsupported codec '{}'", String::from_utf8_lossy(codec))));
        }
    }
    let sync = r.read_exact(16)?;
    let mut out = Vec::new();
    while !r.is_eof() {
        let count_i64 = r.read_long()?;
        if count_i64 <= 0 { return Err(AvroReader::err("avro ocf: non-positive block count")); }
        let count = usize::try_from(count_i64).map_err(|_| AvroReader::err("avro ocf: count overflow"))?;
        if out.len().saturating_add(count) > MAX_OCF_TOTAL_RECORDS {
            return Err(AvroReader::err("avro ocf: total record count exceeds cap"));
        }
        let byte_len = usize::try_from(r.read_long()?).map_err(|_| AvroReader::err("avro ocf: invalid block len"))?;
        let block = r.read_exact(byte_len)?;
        if r.read_exact(16)? != sync { return Err(AvroReader::err("avro ocf: sync marker mismatch")); }
        let mut br = AvroReader::new(block);
        for _ in 0..count { out.push(decode_one(&mut br)?); }
        if !br.is_eof() { return Err(AvroReader::err("avro ocf: trailing block bytes")); }
    }
    Ok((meta, out))
}

pub fn encode_manifest_list(
    entries: &[ManifestListEntry], snapshot_id: i64, parent_snapshot_id: Option<i64>, sequence_number: i64,
) -> Vec<u8> {
    let mut body = Vec::new();
    for e in entries {
        put_str(&mut body, &e.manifest_path); put_long(&mut body, e.manifest_length);
        put_int(&mut body, e.partition_spec_id); put_int(&mut body, e.content);
        put_long(&mut body, e.sequence_number); put_long(&mut body, e.min_sequence_number);
        put_long(&mut body, e.added_snapshot_id); put_int(&mut body, e.added_files_count);
        put_int(&mut body, e.existing_files_count); put_int(&mut body, e.deleted_files_count);
        put_long(&mut body, e.added_rows_count); put_long(&mut body, e.existing_rows_count);
        put_long(&mut body, e.deleted_rows_count);
        put_opt(&mut body, e.partitions.as_deref(), |b, parts| {
            put_array(b, parts, |b2, p| {
                put_bool(b2, p.contains_null);
                put_opt(b2, p.contains_nan, put_bool);
                put_opt(b2, p.lower_bound.as_deref(), put_bytes);
                put_opt(b2, p.upper_bound.as_deref(), put_bytes);
            });
        });
        put_opt(&mut body, e.key_metadata.as_deref(), put_bytes);
    }
    let (snap_s, seq_s) = (snapshot_id.to_string(), sequence_number.to_string());
    let parent_s = parent_snapshot_id.map_or_else(|| "null".to_string(), |p| p.to_string());
    let meta: [(&str, &[u8]); 6] = [
        ("avro.schema", MANIFEST_LIST_AVRO_SCHEMA.as_bytes()), ("avro.codec", b"null"),
        ("snapshot-id", snap_s.as_bytes()), ("parent-snapshot-id", parent_s.as_bytes()),
        ("sequence-number", seq_s.as_bytes()), ("format-version", b"2"),
    ];
    write_ocf(&meta, entries.len(), &body)
}

pub fn decode_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestListEntry>, LakehouseError> {
    let (_, entries) = read_ocf(bytes, |r| {
        Ok(ManifestListEntry {
            manifest_path: r.read_str()?, manifest_length: r.read_long()?,
            partition_spec_id: r.read_int()?, content: r.read_int()?,
            sequence_number: r.read_long()?, min_sequence_number: r.read_long()?,
            added_snapshot_id: r.read_long()?, added_files_count: r.read_int()?,
            existing_files_count: r.read_int()?, deleted_files_count: r.read_int()?,
            added_rows_count: r.read_long()?, existing_rows_count: r.read_long()?,
            deleted_rows_count: r.read_long()?,
            partitions: r.read_opt_vec(|r2| {
                Ok(PartitionFieldSummary {
                    contains_null: r2.read_bool()?, contains_nan: r2.read_opt(AvroReader::read_bool)?,
                    lower_bound: r2.read_opt(AvroReader::read_bytes)?, upper_bound: r2.read_opt(AvroReader::read_bytes)?,
                })
            })?,
            key_metadata: r.read_opt(AvroReader::read_bytes)?,
        })
    })?;
    Ok(entries)
}

pub fn encode_manifest_file(entries: &[ManifestEntryRecord], schema_json: &str, schema_id: i32) -> Vec<u8> {
    encode_manifest_file_with_content(entries, schema_json, schema_id, b"data")
}

pub fn encode_delete_manifest_file(entries: &[ManifestEntryRecord], schema_json: &str, schema_id: i32) -> Vec<u8> {
    encode_manifest_file_with_content(entries, schema_json, schema_id, b"deletes")
}

fn encode_manifest_file_with_content(
    entries: &[ManifestEntryRecord],
    schema_json: &str,
    schema_id: i32,
    content_kind: &[u8],
) -> Vec<u8> {
    let mut body = Vec::new();
    for e in entries {
        put_int(&mut body, e.status); put_opt(&mut body, e.snapshot_id, put_long);
        put_opt(&mut body, e.sequence_number, put_long); put_opt(&mut body, e.file_sequence_number, put_long);
        let d = &e.data_file;
        put_int(&mut body, d.content); put_str(&mut body, &d.file_path); put_str(&mut body, &d.file_format);
        // field 102: partition (empty record r102 -> 0 bytes)
        put_long(&mut body, d.record_count); put_long(&mut body, d.file_size_in_bytes);
        put_kv_map(&mut body, d.column_sizes.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.value_counts.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.null_value_counts.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.nan_value_counts.as_ref(), |b, &v| put_long(b, v));
        put_kv_map(&mut body, d.lower_bounds.as_ref(), |b, v| put_bytes(b, v));
        put_kv_map(&mut body, d.upper_bounds.as_ref(), |b, v| put_bytes(b, v));
        put_opt(&mut body, d.key_metadata.as_deref(), put_bytes);
        put_opt(&mut body, d.split_offsets.as_deref(), |b, xs| put_array(b, xs, |b2, &x| put_long(b2, x)));
        put_opt(&mut body, d.equality_ids.as_deref(), |b, xs| put_array(b, xs, |b2, &x| put_int(b2, x)));
        put_opt(&mut body, d.sort_order_id, put_int);
    }
    let schema_id_s = schema_id.to_string();
    let meta: [(&str, &[u8]); 8] = [
        ("avro.schema", MANIFEST_ENTRY_AVRO_SCHEMA.as_bytes()), ("avro.codec", b"null"),
        ("schema", schema_json.as_bytes()), ("schema-id", schema_id_s.as_bytes()),
        ("partition-spec", b"[]"), ("partition-spec-id", b"0"),
        ("format-version", b"2"), ("content", content_kind),
    ];
    write_ocf(&meta, entries.len(), &body)
}

pub fn decode_manifest_file(bytes: &[u8]) -> Result<(AvroHeaderMetadata, Vec<ManifestEntryRecord>), LakehouseError> {
    read_ocf(bytes, |r| {
        Ok(ManifestEntryRecord {
            status: r.read_int()?, snapshot_id: r.read_opt(AvroReader::read_long)?,
            sequence_number: r.read_opt(AvroReader::read_long)?, file_sequence_number: r.read_opt(AvroReader::read_long)?,
            data_file: ManifestDataFile {
                content: r.read_int()?, file_path: r.read_str()?, file_format: r.read_str()?,
                record_count: r.read_long()?, file_size_in_bytes: r.read_long()?,
                column_sizes: r.read_kv_map(AvroReader::read_long)?, value_counts: r.read_kv_map(AvroReader::read_long)?,
                null_value_counts: r.read_kv_map(AvroReader::read_long)?, nan_value_counts: r.read_kv_map(AvroReader::read_long)?,
                lower_bounds: r.read_kv_map(AvroReader::read_bytes)?, upper_bounds: r.read_kv_map(AvroReader::read_bytes)?, key_metadata: r.read_opt(AvroReader::read_bytes)?,
                split_offsets: r.read_opt_vec(AvroReader::read_long)?, equality_ids: r.read_opt_vec(AvroReader::read_int)?,
                sort_order_id: r.read_opt(AvroReader::read_int)?,
            },
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avro_schemas_are_valid_json_and_zigzag_handles_extremes() {
        let ml: serde_json::Value = serde_json::from_str(MANIFEST_LIST_AVRO_SCHEMA).expect("ml json");
        assert_eq!(ml["name"], "manifest_file");
        let mf: serde_json::Value = serde_json::from_str(MANIFEST_ENTRY_AVRO_SCHEMA).expect("mf json");
        assert_eq!(mf["name"], "manifest_entry");
        for v in [0i64, 1, -1, 2, -2, 63, -64, 64, -65, i64::MAX, i64::MIN] {
            let mut b = Vec::new();
            put_long(&mut b, v);
            let mut r = AvroReader::new(&b);
            assert_eq!(r.read_long().expect("decode"), v);
            assert!(r.is_eof());
        }
        let mut ub = Vec::new();
        put_opt(&mut ub, Some(42i64), put_long);
        assert_eq!(ub[0], 0x02);
        let mut nb = Vec::new();
        put_opt::<i64>(&mut nb, None, put_long);
        assert_eq!(nb, vec![0x00]);
    }

    #[test]
    fn manifest_list_and_file_roundtrip_deterministic_and_negative_block_counts() {
        let ml_entry = ManifestListEntry {
            manifest_path: "file:///tmp/t/metadata/abc-m0.avro".into(), manifest_length: 1234,
            partition_spec_id: 0, content: 0, sequence_number: 1, min_sequence_number: 1,
            added_snapshot_id: 999_999, added_files_count: 1, existing_files_count: 0,
            deleted_files_count: 0, added_rows_count: 100, existing_rows_count: 0,
            deleted_rows_count: 0, partitions: Some(Vec::new()), key_metadata: None,
        };
        let b1 = encode_manifest_list(std::slice::from_ref(&ml_entry), 999_999, None, 1);
        let b2 = encode_manifest_list(std::slice::from_ref(&ml_entry), 999_999, None, 1);
        assert_eq!(b1, b2);
        assert_eq!(&b1[..4], b"Obj\x01");
        assert_eq!(decode_manifest_list(&b1).expect("decode ml"), vec![ml_entry]);
        assert!(decode_manifest_list(&encode_manifest_list(&[], 1, None, 1)).expect("empty").is_empty());

        let mf_entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(999_999), sequence_number: None, file_sequence_number: None,
            data_file: ManifestDataFile {
                content: 0, file_path: "file:///tmp/t/data/e1.parquet".into(),
                file_format: "PARQUET".into(), record_count: 100, file_size_in_bytes: 4096,
                column_sizes: Some(BTreeMap::from([(1, 1024), (2, 2048)])),
                value_counts: Some(BTreeMap::from([(1, 100), (2, 100)])),
                null_value_counts: Some(BTreeMap::from([(1, 0), (2, 5)])),
                nan_value_counts: Some(BTreeMap::from([(2, 0)])),
                lower_bounds: Some(BTreeMap::from([(1, 1i64.to_le_bytes().to_vec())])),
                upper_bounds: Some(BTreeMap::from([(1, 100i64.to_le_bytes().to_vec())])),
                key_metadata: None, split_offsets: Some(vec![4]), equality_ids: None, sort_order_id: Some(0),
            },
        };
        let mf_bytes = encode_manifest_file(std::slice::from_ref(&mf_entry), r#"{"type":"struct","schema-id":0,"fields":[]}"#, 0);
        let (hdr, decoded) = decode_manifest_file(&mf_bytes).expect("decode mf");
        assert_eq!(hdr.get("partition-spec").map(Vec::as_slice), Some(b"[]".as_slice()));
        assert_eq!(hdr.get("content").map(Vec::as_slice), Some(b"data".as_slice()));
        assert_eq!(hdr.get("format-version").map(Vec::as_slice), Some(b"2".as_slice()));
        assert_eq!(decoded, vec![mf_entry]);

        let (mut neg_arr, mut items_buf) = (Vec::new(), Vec::new());
        put_long(&mut items_buf, 7);
        put_long(&mut items_buf, 11);
        put_long(&mut neg_arr, -2);
        put_long(&mut neg_arr, items_buf.len() as i64);
        neg_arr.extend_from_slice(&items_buf);
        put_long(&mut neg_arr, 0);
        let mut nr = AvroReader::new(&neg_arr);
        let mut got = Vec::new();
        nr.read_blocks(|r| { got.push(r.read_long()?); Ok(()) }).expect("neg block");
        assert_eq!(got, vec![7, 11]);
    }
}
