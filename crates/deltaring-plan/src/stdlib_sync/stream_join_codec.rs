//! Binary key/value codecs, Bloom persistence, and row assembly for `StreamJoinCartridge`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use deltaring_core::CoreError;
use deltaring_state::{PrefixBloomFilter, VNodeState};

use crate::stdlib_sync::row_cache::SchemaRegCache;
use crate::stdlib_sync::stream_join_schema::CachedJoinSchemas;

pub(crate) const SIDE_LEFT: u8 = 0x01;
pub(crate) const SIDE_RIGHT: u8 = 0x02;
pub(crate) const META_BLOOM_LEFT: &str = "__sj_bloom_l";
pub(crate) const META_BLOOM_RIGHT: &str = "__sj_bloom_r";
pub(crate) const META_BLOOM_LEFT_DELTA: &str = "__sj_bloom_l_d";
pub(crate) const META_BLOOM_RIGHT_DELTA: &str = "__sj_bloom_r_d";
pub(crate) const META_LEFT_SCHEMA: &str = "__sj_left_schema";
pub(crate) const META_RIGHT_VAL_SCHEMA: &str = "__sj_right_val_schema";

/// Encodes prefix `[side_tag | join_key_len_u32_be | join_key_bytes]` for Mode-B `prefix_scan`.
#[inline]
pub(crate) fn encode_join_prefix(side_tag: u8, join_key: &[u8], buf: &mut Vec<u8>) {
    buf.clear();
    let klen = u32::try_from(join_key.len()).expect("join_key fits in u32");
    buf.reserve(5 + join_key.len());
    buf.push(side_tag);
    buf.extend_from_slice(&klen.to_be_bytes());
    buf.extend_from_slice(join_key);
}

/// Encodes key `[side_tag | join_key_len_u32_be | join_key_bytes | row_pk_bytes]`.
#[inline]
pub(crate) fn encode_join_row_key(
    side_tag: u8,
    join_key: &[u8],
    row_pk: &[u8],
    buf: &mut Vec<u8>,
) {
    encode_join_prefix(side_tag, join_key, buf);
    buf.extend_from_slice(row_pk);
}

/// Packs `[net_weight_i64_le | schema_id_u32_le | arrow_row_bytes]` into `buf`.
#[inline]
pub(crate) fn pack_weighted_row(
    net_weight: i64,
    schema_id: u32,
    row_bytes: &[u8],
    buf: &mut Vec<u8>,
) {
    buf.clear();
    buf.reserve(12 + row_bytes.len());
    buf.extend_from_slice(&net_weight.to_le_bytes());
    buf.extend_from_slice(&schema_id.to_le_bytes());
    buf.extend_from_slice(row_bytes);
}

/// Unpacks `[net_weight_i64_le | schema_id_u32_le | arrow_row_bytes]`.
#[inline]
pub(crate) fn unpack_weighted_row(raw: &[u8]) -> Result<(i64, u32, &[u8]), CoreError> {
    if raw.len() < 12 {
        return Err(CoreError::StateStore(format!(
            "stream_join value shorter than 12-byte header: {} bytes",
            raw.len()
        )));
    }
    let w = i64::from_le_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]);
    let sid = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
    Ok((w, sid, &raw[12..]))
}

/// Loads a `PrefixBloomFilter` from `base_key` and replays any compact `[klen_u32_le | key]`
/// dirty delta stored in `delta_key`.
pub(crate) fn load_bloom_with_delta(
    state: &VNodeState,
    base_key: &str,
    delta_key: &str,
    min_bits: usize,
) -> Result<(PrefixBloomFilter, Vec<u8>), CoreError> {
    let mut bloom = match state.get_meta_blob(base_key) {
        Some(raw) => PrefixBloomFilter::from_bytes(raw)?,
        None => PrefixBloomFilter::new(min_bits),
    };
    let delta_raw = state.get_meta_blob(delta_key).unwrap_or(&[]);
    let mut off = 0usize;
    while off < delta_raw.len() {
        if off + 4 > delta_raw.len() {
            return Err(CoreError::StateStore("corrupt stream_join bloom delta header".into()));
        }
        let klen = u32::from_le_bytes(delta_raw[off..off + 4].try_into().expect("4B")) as usize;
        off += 4;
        if off + klen > delta_raw.len() {
            return Err(CoreError::StateStore("corrupt stream_join bloom delta key".into()));
        }
        bloom.insert(&delta_raw[off..off + klen]);
        off += klen;
    }
    Ok((bloom, delta_raw.to_vec()))
}

/// Appends one `[klen_u32_le | key]` entry into a pending Bloom delta buffer.
#[inline]
pub(crate) fn append_bloom_delta_key(buf: &mut Vec<u8>, key: &[u8]) {
    let klen = u32::try_from(key.len()).expect("join key fits in u32");
    buf.extend_from_slice(&klen.to_le_bytes());
    buf.extend_from_slice(key);
}

/// Persists `bloom` into `state.meta_blobs[meta_key]` and returns the exact stored `Arc<[u8]>`.
pub(crate) fn save_bloom(
    state: &mut VNodeState,
    meta_key: &str,
    bloom: &PrefixBloomFilter,
) -> Arc<[u8]> {
    let blob: Arc<[u8]> = Arc::from(bloom.to_bytes());
    state.set_meta_blob(meta_key, Arc::clone(&blob));
    blob
}

/// Buffer for left- or right-side emitted rows that may include `None` placeholders for DLQ rows.
pub(crate) struct NullableEmittedRowBuf {
    bytes: Vec<u8>,
    entries: Vec<Option<(u32, usize, usize)>>,
    has_nulls: bool,
}

impl NullableEmittedRowBuf {
    pub(crate) fn with_capacity(cap_rows: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(cap_rows.saturating_mul(24)),
            entries: Vec::with_capacity(cap_rows),
            has_nulls: false,
        }
    }
    #[inline] pub(crate) fn len(&self) -> usize { self.entries.len() }
    #[inline] pub(crate) fn push_some(&mut self, schema_id: u32, row_bytes: &[u8]) {
        let start = self.bytes.len();
        self.bytes.extend_from_slice(row_bytes);
        self.entries.push(Some((schema_id, start, self.bytes.len())));
    }
    #[inline] pub(crate) fn push_null(&mut self) {
        self.has_nulls = true;
        self.entries.push(None);
    }
}

/// Decodes right-side emitted rows (handling `None` DLQ placeholders) and combines them with
/// `left_batch` into a single canonical nullable `RecordBatch`.
pub(crate) fn assemble_joined_batch(
    state: &VNodeState, left_batch: RecordBatch, join_schemas: Option<&CachedJoinSchemas>,
    right_target_sid: Option<u32>, right_buf: &NullableEmittedRowBuf, right_decode_cache: &mut SchemaRegCache,
) -> Result<RecordBatch, CoreError> {
    let Some(js) = join_schemas else { return Ok(left_batch); };
    let right_batch = decode_nullable_rows(
        state, &js.nullable_rvs, &js.prefixed_schema, right_target_sid, right_buf, right_decode_cache,
    )?;
    let rows = left_batch.num_rows();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(js.combined_schema.fields().len());
    cols.extend(left_batch.columns().iter().cloned());
    cols.extend(right_batch.columns().iter().cloned());
    let opts = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(Arc::clone(&js.combined_schema), cols, &opts)?)
}

/// Zero-byte-copy decoder for [`NullableEmittedRowBuf`] into `output_schema`, emitting typed
/// Arrow `NULL` runs for `None` entries and decoding `Some` runs directly from `buf.bytes`.
pub(crate) fn decode_nullable_rows(
    state: &VNodeState, decode_schema: &SchemaRef, output_schema: &SchemaRef,
    target_sid: Option<u32>, buf: &NullableEmittedRowBuf, decode_cache: &mut SchemaRegCache,
) -> Result<RecordBatch, CoreError> {
    if buf.entries.is_empty() { return Ok(RecordBatch::new_empty(Arc::clone(output_schema))); }
    let cur_sid = target_sid.unwrap_or(u32::MAX);
    let decode_run = |slice: &[Option<(u32, usize, usize)>], ranges: &mut Vec<(u32, usize, usize)>, cache: &mut SchemaRegCache| -> Result<RecordBatch, CoreError> {
        ranges.clear();
        let mut all_cur = target_sid.is_some();
        for entry in slice {
            let r = entry.expect("some");
            if r.0 != cur_sid { all_cur = false; }
            ranges.push(r);
        }
        let decoded = cache.decode_emitted_slice(state, decode_schema, all_cur, &buf.bytes, ranges)?;
        let opts = RecordBatchOptions::new().with_row_count(Some(ranges.len()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(output_schema), decoded.columns().to_vec(), &opts)?)
    };
    let mut ranges = Vec::with_capacity(buf.entries.len());
    if !buf.has_nulls {
        return decode_run(&buf.entries, &mut ranges, decode_cache);
    }
    let mut run_batches = Vec::new();
    let mut i = 0usize;
    while i < buf.entries.len() {
        let mut end = i + 1;
        if buf.entries[i].is_none() {
            while end < buf.entries.len() && buf.entries[end].is_none() { end += 1; }
            let len = end - i;
            let cols: Vec<ArrayRef> = output_schema.fields().iter().map(|f| new_null_array(f.data_type(), len)).collect();
            let opts = RecordBatchOptions::new().with_row_count(Some(len));
            run_batches.push(RecordBatch::try_new_with_options(Arc::clone(output_schema), cols, &opts)?);
        } else {
            while end < buf.entries.len() && buf.entries[end].is_some() { end += 1; }
            run_batches.push(decode_run(&buf.entries[i..end], &mut ranges, decode_cache)?);
        }
        i = end;
    }
    if run_batches.len() == 1 { Ok(run_batches.pop().expect("len == 1")) } else { Ok(concat_batches(output_schema, &run_batches)?) }
}
