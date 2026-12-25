//! Binary key/value codecs, Bloom persistence, and schema alignment for `StreamJoinCartridge`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use deltaring_core::CoreError;
use deltaring_state::{PrefixBloomFilter, VNodeState};

use crate::error::PlanError;
use crate::stdlib_sync::row_cache::SchemaRegCache;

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

fn parse_time_unit(s: &str) -> Option<TimeUnit> {
    match s.trim() {
        "Second" => Some(TimeUnit::Second),
        "Millisecond" => Some(TimeUnit::Millisecond),
        "Microsecond" => Some(TimeUnit::Microsecond),
        "Nanosecond" => Some(TimeUnit::Nanosecond),
        _ => None,
    }
}

fn parse_timestamp_type(other: &str) -> Option<DataType> {
    if let Some(inner) = other.strip_prefix("Timestamptz(").and_then(|s| s.strip_suffix(')')) {
        return parse_time_unit(inner).map(|u| DataType::Timestamp(u, Some(Arc::from("UTC"))));
    }
    let inner = other.strip_prefix("Timestamp(")?.strip_suffix(')')?;
    let Some((unit_s, tz_s)) = inner.split_once(',') else {
        return parse_time_unit(inner).map(|u| DataType::Timestamp(u, None));
    };
    let unit = parse_time_unit(unit_s)?;
    let tz_raw = tz_s.trim();
    if tz_raw == "None" {
        return Some(DataType::Timestamp(unit, None));
    }
    let unwrapped = match tz_raw.strip_prefix("Some(") {
        Some(rest) => rest.strip_suffix(')')?.trim(),
        None => tz_raw,
    };
    let tz = match unwrapped.strip_prefix('"') {
        Some(rest) => rest.strip_suffix('"')?,
        None => unwrapped,
    };
    (!tz.trim().is_empty()).then(|| DataType::Timestamp(unit, Some(Arc::from(tz))))
}

/// Parses a canonical Arrow type name supported by `StreamJoinConfig::right_value_types`.
pub(crate) fn parse_canonical_arrow_type(name: &str) -> Result<DataType, String> {
    match name.trim() {
        "Boolean" => Ok(DataType::Boolean), "Int8" => Ok(DataType::Int8), "Int16" => Ok(DataType::Int16),
        "Int32" => Ok(DataType::Int32), "Int64" => Ok(DataType::Int64), "UInt8" => Ok(DataType::UInt8),
        "UInt16" => Ok(DataType::UInt16), "UInt32" => Ok(DataType::UInt32), "UInt64" => Ok(DataType::UInt64),
        "Float32" => Ok(DataType::Float32), "Float64" => Ok(DataType::Float64),
        "Utf8View" => Ok(DataType::Utf8View), "BinaryView" => Ok(DataType::BinaryView), "Date32" => Ok(DataType::Date32),
        "Time64(Microsecond)" => Ok(DataType::Time64(TimeUnit::Microsecond)),
        "Timestamptz" => Ok(DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))),
        other => {
            if let Some(ts) = parse_timestamp_type(other) { return Ok(ts); }
            if let Some((p_s, s_s)) = other.strip_prefix("Decimal128(").and_then(|s| s.strip_suffix(')')).and_then(|i| i.split_once(',')) {
                if let (Ok(p), Ok(s)) = (p_s.trim().parse::<u8>(), s_s.trim().parse::<i8>()) {
                    if (1..=38).contains(&p) && (-38..=(p as i8)).contains(&s) { return Ok(DataType::Decimal128(p, s)); }
                }
            }
            Err(format!("unsupported stream_join right_value_types entry '{other}'"))
        }
    }
}

/// Validates and builds the optional pre-right fallback schema from `right_value_columns` and `right_value_types`.
pub(crate) fn build_configured_right_schema(cols: &[String], types: &[String]) -> Result<Option<SchemaRef>, String> {
    if types.is_empty() { return Ok(None); }
    if types.len() != cols.len() {
        return Err(format!("stream_join right_value_types length ({}) must match right_value_columns length ({})", types.len(), cols.len()));
    }
    let fields = cols.iter().zip(types.iter())
        .map(|(col, ty)| Ok(Arc::new(Field::new(col, parse_canonical_arrow_type(ty)?, true))))
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Some(Arc::new(Schema::new(fields))))
}

/// Extracts a projected `Schema` containing only `indices` from `src_schema`.
pub(crate) fn extract_projected_schema(src_schema: &Schema, indices: &[usize]) -> SchemaRef {
    Arc::new(Schema::new(indices.iter().map(|&i| Arc::new(src_schema.field(i).clone())).collect::<Vec<_>>()))
}

/// Promotes every field of `schema` to `nullable = true` for canonical DLQ-safe output.
pub(crate) fn promote_nullable_schema(schema: &Schema) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema.fields().iter()
        .map(|f| Arc::new(Field::new(f.name(), f.data_type().clone(), true).with_metadata(f.metadata().clone())))
        .collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// Builds a nullable `Schema` where each right value column is prefixed with `output_prefix`.
pub(crate) fn build_prefixed_nullable_schema(right_val_schema: &Schema, output_prefix: &str) -> SchemaRef {
    let fields: Vec<Arc<Field>> = right_val_schema.fields().iter()
        .map(|f| Arc::new(Field::new(format!("{output_prefix}{}", f.name()), f.data_type().clone(), true).with_metadata(f.metadata().clone())))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Rejects any column name collision between `left_schema` and prefixed `right_val_schema`.
pub(crate) fn check_prefix_collisions(
    left_schema: &Schema,
    right_val_schema: &Schema,
    output_prefix: &str,
) -> Result<(), CoreError> {
    for f in right_val_schema.fields() {
        let prefixed = format!("{output_prefix}{}", f.name());
        if left_schema.index_of(&prefixed).is_ok() {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "stream_join output column '{prefixed}' collides with existing left column"
                ),
            });
        }
    }
    Ok(())
}

/// Validates that a `StreamJoinConfig` column list is non-empty and free of blanks/duplicates.
pub(crate) fn validate_unique_non_empty(cols: &[String], label: &str) -> Result<(), PlanError> {
    if cols.is_empty() {
        return Err(PlanError::ExprEval(format!("stream_join requires at least one column in {label}")));
    }
    let mut seen = BTreeSet::new();
    for col in cols {
        if col.trim().is_empty() || !seen.insert(col.as_str()) {
            return Err(PlanError::ExprEval(format!("invalid or duplicate stream_join {label} column '{col}'")));
        }
    }
    Ok(())
}

/// Derives the nullable left target schema; when a separate-table Right batch arrives before any
/// Left batch, projects only `key_columns` so right-only columns are never duplicated unprefixed.
pub(crate) fn derive_left_target_schema(
    handles_left: Option<&SchemaRef>,
    src_schema: &SchemaRef,
    key_indices: &[usize],
    unified: bool,
    frame_is_right: bool,
) -> SchemaRef {
    match handles_left {
        Some(ls) => promote_nullable_schema(ls),
        None if !unified && frame_is_right => {
            promote_nullable_schema(&extract_projected_schema(src_schema, key_indices))
        }
        None => promote_nullable_schema(src_schema),
    }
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

/// Cached validated schema pair avoiding repeated `check_prefix_collisions` & schema rebuilds.
pub(crate) struct CachedJoinSchemas {
    pub(crate) left_target: SchemaRef,
    pub(crate) right_val: SchemaRef,
    pub(crate) nullable_rvs: SchemaRef,
    pub(crate) prefixed_schema: SchemaRef,
    pub(crate) combined_schema: SchemaRef,
}

pub(crate) fn resolve_validated_join_schemas<'a>(
    cache: &'a mut Option<CachedJoinSchemas>,
    left_target: &SchemaRef,
    right_val: &SchemaRef,
    output_prefix: &str,
) -> Result<&'a CachedJoinSchemas, CoreError> {
    let hit = cache.as_ref().is_some_and(|c| {
        (Arc::ptr_eq(&c.left_target, left_target) || c.left_target.fields() == left_target.fields())
            && (Arc::ptr_eq(&c.right_val, right_val) || c.right_val.fields() == right_val.fields())
    });
    if !hit {
        check_prefix_collisions(left_target, right_val, output_prefix)?;
        let nullable_rvs = promote_nullable_schema(right_val);
        let prefixed_schema = build_prefixed_nullable_schema(right_val, output_prefix);
        let mut fields: Vec<Arc<Field>> = left_target.fields().iter().cloned().collect();
        fields.extend(prefixed_schema.fields().iter().cloned());
        let combined_schema = Arc::new(Schema::new_with_metadata(fields, left_target.metadata().clone()));
        *cache = Some(CachedJoinSchemas {
            left_target: Arc::clone(left_target),
            right_val: Arc::clone(right_val),
            nullable_rvs,
            prefixed_schema,
            combined_schema,
        });
    }
    Ok(cache.as_ref().expect("cached join schemas"))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_arrow_type_parser_supports_extended_types_and_rejects_bare_decimal() {
        assert_eq!(parse_canonical_arrow_type("Int8").unwrap(), DataType::Int8);
        assert_eq!(parse_canonical_arrow_type("Int16").unwrap(), DataType::Int16);
        assert_eq!(parse_canonical_arrow_type("UInt8").unwrap(), DataType::UInt8);
        assert_eq!(parse_canonical_arrow_type("UInt16").unwrap(), DataType::UInt16);
        assert_eq!(parse_canonical_arrow_type("UInt32").unwrap(), DataType::UInt32);
        assert_eq!(parse_canonical_arrow_type("UInt64").unwrap(), DataType::UInt64);
        assert_eq!(parse_canonical_arrow_type("Date32").unwrap(), DataType::Date32);
        assert_eq!(parse_canonical_arrow_type("Time64(Microsecond)").unwrap(), DataType::Time64(TimeUnit::Microsecond));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Second)").unwrap(), DataType::Timestamp(TimeUnit::Second, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Millisecond)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Nanosecond)").unwrap(), DataType::Timestamp(TimeUnit::Nanosecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Millisecond, None)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond, None)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, None));
        assert_eq!(parse_canonical_arrow_type("Timestamptz").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamptz(Millisecond)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamptz(Microsecond)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Millisecond, UTC)").unwrap(), DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond, UTC)").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Microsecond, Some(\"UTC\"))").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Nanosecond, America/New_York)").unwrap(), DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("America/New_York"))));
        assert_eq!(parse_canonical_arrow_type("Timestamp(Second, Some(\"+08:00\"))").unwrap(), DataType::Timestamp(TimeUnit::Second, Some(Arc::from("+08:00"))));
        assert_eq!(parse_canonical_arrow_type("Decimal128(10, 2)").unwrap(), DataType::Decimal128(10, 2));
        assert_eq!(parse_canonical_arrow_type("Decimal128(38,0)").unwrap(), DataType::Decimal128(38, 0));
        assert_eq!(parse_canonical_arrow_type("Decimal128(5, -1)").unwrap(), DataType::Decimal128(5, -1));
        assert_eq!(parse_canonical_arrow_type("Decimal128(38, -38)").unwrap(), DataType::Decimal128(38, -38));

        assert!(parse_canonical_arrow_type("Timestamp(Bogus)").is_err());
        assert!(parse_canonical_arrow_type("Timestamp(Microsecond, )").is_err());
        assert!(parse_canonical_arrow_type("Timestamp(Microsecond, Some(\"\"))").is_err());
        assert!(parse_canonical_arrow_type("Timestamp(Microsecond, Some(\"UTC\")").is_err());
        assert!(parse_canonical_arrow_type("Decimal128").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(0, 0)").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(39, 2)").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(5, -39)").is_err());
        assert!(parse_canonical_arrow_type("Decimal128(5, 6)").is_err());
    }
}
