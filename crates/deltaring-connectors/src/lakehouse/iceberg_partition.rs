//! Apache Iceberg v2 Hidden Partition Transforms & Partitioned Avro `r102` Manifests
//! (`deltaring-connectors::lakehouse::iceberg_partition`).
//!
//! Implements exact Iceberg v2 Appendix B `identity`, `bucket[N]` (Murmur3 x86-32 seed=0),
//! `truncate[W]`, `year`, `month`, `day`, and `hour` transforms, Hive-style partition directory
//! paths, `PartitionFieldSummary` lower/upper bounds, and partitioned `r102` Avro OCF read/write.

use std::borrow::Cow;
use std::collections::BTreeMap;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Int32Array,
    Int64Array, RecordBatch, StringArray, StringViewArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, UInt32Array,
};
use arrow_schema::{DataType, TimeUnit};
use arrow_select::take::take_record_batch;
use deltaring_connector::IcebergPartitionFieldSpec;
use deltaring_core::civil_from_days;

use crate::error::LakehouseError;
use crate::http_sync::uri_encode_component;
use crate::lakehouse::avro_ocf::PartitionFieldSummary;
pub use crate::lakehouse::iceberg_partition_avro::{
    decode_partitioned_manifest_file, encode_partitioned_manifest_file,
    try_encode_partitioned_manifest_file,
};
use crate::lakehouse::iceberg_model::{IcebergPartitionSpec, IcebergSchema};
use crate::lakehouse::iceberg_stats::encode_iceberg_decimal_unscaled;

/// Exact Apache Iceberg v2 Appendix B Murmur3 x86-32 (`seed = 0`).
pub fn iceberg_murmur3_32(data: &[u8]) -> i32 {
    const C1: u32 = 0xcc9e_2d51;
    const C2: u32 = 0x1b87_3593;
    let mut h: u32 = 0;
    let (chunks, rem) = data.as_chunks::<4>();
    for ch in chunks {
        let mut k = u32::from_le_bytes(*ch);
        k = k.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
        h ^= k;
        h = h.rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64);
    }
    let mut k1: u32 = 0;
    if !rem.is_empty() {
        for (i, &b) in rem.iter().enumerate() { k1 ^= u32::from(b) << (i * 8); }
        h ^= k1.wrapping_mul(C1).rotate_left(15).wrapping_mul(C2);
    }
    h ^= data.len() as u32;
    h ^= h >> 16; h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13; h = h.wrapping_mul(0xc2b2_ae35);
    (h ^ (h >> 16)) as i32
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PartitionTransform { Identity, Bucket(i32), Truncate(i32), Year, Month, Day, Hour, Void }

impl PartitionTransform {
    pub fn parse(raw: &str) -> Result<Self, LakehouseError> {
        let s = raw.trim().to_ascii_lowercase();
        match s.as_str() {
            "identity" => return Ok(Self::Identity), "year" => return Ok(Self::Year),
            "month" => return Ok(Self::Month), "day" => return Ok(Self::Day),
            "hour" => return Ok(Self::Hour), "void" => return Ok(Self::Void),
            _ => {}
        }
        if let Some(inner) = s.strip_prefix("bucket[").and_then(|r| r.strip_suffix(']')) {
            let n: i32 = inner.trim().parse().map_err(|_| LakehouseError::InvalidInput(format!("bad bucket transform '{raw}'")))?;
            if n <= 0 { return Err(LakehouseError::InvalidInput("bucket[N] requires N > 0".into())); }
            return Ok(Self::Bucket(n));
        }
        if let Some(inner) = s.strip_prefix("truncate[").and_then(|r| r.strip_suffix(']')) {
            let w: i32 = inner.trim().parse().map_err(|_| LakehouseError::InvalidInput(format!("bad truncate transform '{raw}'")))?;
            if w <= 0 { return Err(LakehouseError::InvalidInput("truncate[W] requires W > 0".into())); }
            return Ok(Self::Truncate(w));
        }
        Err(LakehouseError::InvalidInput(format!("unsupported Iceberg partition transform '{raw}'")))
    }

    pub fn as_iceberg_str(self) -> String {
        match self {
            Self::Identity => "identity".into(), Self::Bucket(n) => format!("bucket[{n}]"),
            Self::Truncate(w) => format!("truncate[{w}]"), Self::Year => "year".into(),
            Self::Month => "month".into(), Self::Day => "day".into(),
            Self::Hour => "hour".into(), Self::Void => "void".into(),
        }
    }

    pub fn avro_type_for(self, src_iceberg_type: &str) -> &'static str {
        match self {
            Self::Bucket(_) | Self::Year | Self::Month | Self::Day | Self::Hour => "int",
            Self::Identity | Self::Truncate(_) | Self::Void => match src_iceberg_type {
                "boolean" => "boolean",
                "int" | "date" => "int",
                "long" | "time" | "timestamp" | "timestamptz" => "long",
                "binary" => "bytes",
                _ => "string",
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergPartitionField {
    pub source_id: i32, pub source_name: String, pub field_id: i32,
    pub name: String, pub transform: PartitionTransform, pub avro_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PartitionValue { Null, Bool(bool), Int(i32), Long(i64), String(String), Binary(Vec<u8>) }

impl PartitionValue {
    pub fn format_dir_value(&self, transform: PartitionTransform) -> String {
        match self {
            Self::Null => "__HIVE_DEFAULT_PARTITION__".into(),
            Self::Bool(b) => if *b { "true".into() } else { "false".into() },
            Self::Int(v) => match transform {
                PartitionTransform::Year => format!("{:04}", 1970 + i64::from(*v)),
                PartitionTransform::Month => {
                    let y = 1970 + i64::from(*v).div_euclid(12);
                    let m = i64::from(*v).rem_euclid(12) + 1;
                    format!("{y:04}-{m:02}")
                }
                PartitionTransform::Day => {
                    let (y, m, d) = civil_from_days(i64::from(*v));
                    format!("{y:04}-{m:02}-{d:02}")
                }
                PartitionTransform::Hour => {
                    let days = i64::from(*v).div_euclid(24);
                    let hr = i64::from(*v).rem_euclid(24);
                    let (y, m, d) = civil_from_days(days);
                    format!("{y:04}-{m:02}-{d:02}-{hr:02}")
                }
                _ => v.to_string(),
            },
            Self::Long(v) => v.to_string(),
            Self::String(s) => uri_encode_component(s),
            Self::Binary(b) => crate::auth_crypto::hex_lower(b),
        }
    }

    pub fn to_bound_bytes(&self) -> Option<Vec<u8>> {
        match self {
            Self::Null => None,
            Self::Bool(b) => Some(vec![u8::from(*b)]),
            Self::Int(v) => Some(v.to_le_bytes().to_vec()),
            Self::Long(v) => Some(v.to_le_bytes().to_vec()),
            Self::String(s) => Some(s.as_bytes().to_vec()),
            Self::Binary(b) => Some(b.clone()),
        }
    }
}

pub fn resolve_partition_fields(
    schema: &IcebergSchema,
    specs: &[IcebergPartitionFieldSpec],
) -> Result<(Vec<IcebergPartitionField>, IcebergPartitionSpec, i32), LakehouseError> {
    if specs.is_empty() {
        return Ok((Vec::new(), IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }, 999));
    }
    let mut fields = Vec::with_capacity(specs.len());
    let mut json_fields = Vec::with_capacity(specs.len());
    let mut next_pid = 1000i32;
    for sp in specs {
        let tf = PartitionTransform::parse(&sp.transform)?;
        let src = schema.fields.iter().find(|f| f.name == sp.column).ok_or_else(|| {
            LakehouseError::InvalidInput(format!("partition column '{}' not found in Iceberg schema", sp.column))
        })?;
        let name = sp.name.clone().unwrap_or_else(|| match tf {
            PartitionTransform::Identity => src.name.clone(),
            PartitionTransform::Bucket(n) => format!("{}_bucket_{n}", src.name),
            PartitionTransform::Truncate(w) => format!("{}_trunc_{w}", src.name),
            PartitionTransform::Year => format!("{}_year", src.name),
            PartitionTransform::Month => format!("{}_month", src.name),
            PartitionTransform::Day => format!("{}_day", src.name),
            PartitionTransform::Hour => format!("{}_hour", src.name),
            PartitionTransform::Void => format!("{}_void", src.name),
        });
        let avro_type = tf.avro_type_for(&src.field_type).to_string();
        json_fields.push(serde_json::json!({
            "source-id": src.id, "field-id": next_pid, "name": name, "transform": tf.as_iceberg_str(),
        }));
        fields.push(IcebergPartitionField {
            source_id: src.id, source_name: src.name.clone(), field_id: next_pid, name, transform: tf, avro_type,
        });
        next_pid += 1;
    }
    Ok((fields, IcebergPartitionSpec { spec_id: 0, fields: json_fields }, next_pid - 1))
}

pub fn parse_partition_fields_from_spec(schema: &IcebergSchema, spec: &IcebergPartitionSpec) -> Result<Vec<IcebergPartitionField>, LakehouseError> {
    parse_partition_fields_from_spec_with_schemas(schema, &[], spec)
}

pub fn parse_partition_fields_from_spec_with_schemas(
    active_schema: &IcebergSchema,
    all_schemas: &[IcebergSchema],
    spec: &IcebergPartitionSpec,
) -> Result<Vec<IcebergPartitionField>, LakehouseError> {
    let mut out = Vec::with_capacity(spec.fields.len());
    for v in &spec.fields {
        let source_id = v["source-id"].as_i64().ok_or_else(|| LakehouseError::InvalidInput("bad partition source-id".into()))? as i32;
        let field_id = v["field-id"].as_i64().ok_or_else(|| LakehouseError::InvalidInput("bad partition field-id".into()))? as i32;
        let name = v["name"].as_str().ok_or_else(|| LakehouseError::InvalidInput("bad partition name".into()))?.to_string();
        let tf_str = v["transform"].as_str().ok_or_else(|| LakehouseError::InvalidInput("bad partition transform".into()))?;
        let transform = PartitionTransform::parse(tf_str)?;
        let src = active_schema.fields.iter().find(|f| f.id == source_id).or_else(|| {
            all_schemas.iter().filter_map(|s| s.fields.iter().find(|f| f.id == source_id).map(|f| (s.schema_id, f)))
                .max_by_key(|(sid, _)| *sid).map(|(_, f)| f)
        });
        let (src_name, src_ty) = src.map_or((name.as_str(), "string"), |f| (f.name.as_str(), f.field_type.as_str()));
        out.push(IcebergPartitionField {
            source_id, source_name: src_name.to_string(), field_id, name, transform,
            avro_type: transform.avro_type_for(src_ty).to_string(),
        });
    }
    Ok(out)
}

pub fn eval_partition_value(col: &dyn Array, row: usize, tf: PartitionTransform) -> Result<PartitionValue, LakehouseError> {
    match tf {
        PartitionTransform::Bucket(n) if n <= 0 => return Err(LakehouseError::InvalidInput("bucket[N] requires N > 0".into())),
        PartitionTransform::Truncate(w) if w <= 0 => return Err(LakehouseError::InvalidInput("truncate[W] requires W > 0".into())),
        PartitionTransform::Void => return Ok(PartitionValue::Null),
        _ => {}
    }
    if col.is_null(row) { return Ok(PartitionValue::Null); }
    match tf {
        PartitionTransform::Identity => eval_identity(col, row),
        PartitionTransform::Bucket(n) => {
            let h = eval_murmur3(col, row)?;
            Ok(PartitionValue::Int((h & 0x7FFF_FFFF) % n))
        }
        PartitionTransform::Truncate(w) => eval_truncate(col, row, w),
        PartitionTransform::Year => Ok(PartitionValue::Int(civil_from_days(extract_days(col, row)?).0 as i32 - 1970)),
        PartitionTransform::Month => {
            let (y, m, _) = civil_from_days(extract_days(col, row)?);
            Ok(PartitionValue::Int(((y - 1970) * 12 + i64::from(m) - 1) as i32))
        }
        PartitionTransform::Day => Ok(PartitionValue::Int(extract_days(col, row)? as i32)),
        PartitionTransform::Hour => Ok(PartitionValue::Int(extract_hours(col, row)? as i32)),
        PartitionTransform::Void => Ok(PartitionValue::Null),
    }
}

fn eval_identity(col: &dyn Array, row: usize) -> Result<PartitionValue, LakehouseError> {
    Ok(match col.data_type() {
        DataType::Boolean => PartitionValue::Bool(col.as_any().downcast_ref::<BooleanArray>().unwrap().value(row)),
        DataType::Int32 => PartitionValue::Int(col.as_any().downcast_ref::<Int32Array>().unwrap().value(row)),
        DataType::Date32 => PartitionValue::Int(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row)),
        DataType::Int64 => PartitionValue::Long(col.as_any().downcast_ref::<Int64Array>().unwrap().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => PartitionValue::Long(col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row)),
        DataType::Time64(TimeUnit::Microsecond) => PartitionValue::Long(col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row)),
        DataType::Utf8 => PartitionValue::String(col.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string()),
        DataType::Utf8View => PartitionValue::String(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).to_string()),
        DataType::Binary => PartitionValue::Binary(col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row).to_vec()),
        DataType::BinaryView => PartitionValue::Binary(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row).to_vec()),
        other => return Err(LakehouseError::InvalidInput(format!("unsupported identity partition type {other:?}"))),
    })
}

fn eval_murmur3(col: &dyn Array, row: usize) -> Result<i32, LakehouseError> {
    Ok(match col.data_type() {
        DataType::Int32 => iceberg_murmur3_32(&i64::from(col.as_any().downcast_ref::<Int32Array>().unwrap().value(row)).to_le_bytes()),
        DataType::Date32 => iceberg_murmur3_32(&i64::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row)).to_le_bytes()),
        DataType::Int64 => iceberg_murmur3_32(&col.as_any().downcast_ref::<Int64Array>().unwrap().value(row).to_le_bytes()),
        DataType::Time64(TimeUnit::Microsecond) => iceberg_murmur3_32(&col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row).to_le_bytes()),
        DataType::Timestamp(TimeUnit::Microsecond, _) => iceberg_murmur3_32(&col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row).to_le_bytes()),
        DataType::Utf8 => iceberg_murmur3_32(col.as_any().downcast_ref::<StringArray>().unwrap().value(row).as_bytes()),
        DataType::Utf8View => iceberg_murmur3_32(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).as_bytes()),
        DataType::Binary => iceberg_murmur3_32(col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row)),
        DataType::BinaryView => iceberg_murmur3_32(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row)),
        DataType::Decimal128(_, _) => iceberg_murmur3_32(&encode_iceberg_decimal_unscaled(col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row))),
        other => return Err(LakehouseError::InvalidInput(format!("unsupported bucket partition type {other:?}"))),
    })
}

fn eval_truncate(col: &dyn Array, row: usize, w: i32) -> Result<PartitionValue, LakehouseError> {
    if w <= 0 { return Err(LakehouseError::InvalidInput("truncate[W] requires W > 0".into())); }
    let wu = w as usize;
    Ok(match col.data_type() {
        DataType::Int32 => { let v = col.as_any().downcast_ref::<Int32Array>().unwrap().value(row); PartitionValue::Int(v.saturating_sub(v.rem_euclid(w))) }
        DataType::Int64 => { let v = col.as_any().downcast_ref::<Int64Array>().unwrap().value(row); PartitionValue::Long(v.saturating_sub(v.rem_euclid(i64::from(w)))) }
        DataType::Utf8 => PartitionValue::String(col.as_any().downcast_ref::<StringArray>().unwrap().value(row).chars().take(wu).collect()),
        DataType::Utf8View => PartitionValue::String(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).chars().take(wu).collect()),
        DataType::Binary => { let b = col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row); PartitionValue::Binary(b[..b.len().min(wu)].to_vec()) }
        DataType::BinaryView => { let b = col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row); PartitionValue::Binary(b[..b.len().min(wu)].to_vec()) }
        other => return Err(LakehouseError::InvalidInput(format!("unsupported truncate partition type {other:?}"))),
    })
}

fn extract_days(col: &dyn Array, row: usize) -> Result<i64, LakehouseError> {
    match col.data_type() {
        DataType::Date32 => Ok(i64::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row))),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row).div_euclid(86_400_000_000)),
        other => Err(LakehouseError::InvalidInput(format!("temporal partition requires Date32 or Timestamp(Microsecond), got {other:?}"))),
    }
}

fn extract_hours(col: &dyn Array, row: usize) -> Result<i64, LakehouseError> {
    match col.data_type() {
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row).div_euclid(3_600_000_000)),
        DataType::Date32 => Ok(i64::from(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row)) * 24),
        other => Err(LakehouseError::InvalidInput(format!("hour partition requires Timestamp(Microsecond) or Date32, got {other:?}"))),
    }
}

pub fn format_partition_dir(vals: &[PartitionValue], fields: &[IcebergPartitionField]) -> String {
    fields.iter().zip(vals).map(|(f, v)| format!("{}={}", f.name, v.format_dir_value(f.transform))).collect::<Vec<_>>().join("/")
}

pub(crate) type PartitionIndexGroup = (Vec<PartitionValue>, String, Vec<u32>);

pub(crate) fn group_partition_indices(batch: &RecordBatch, fields: &[IcebergPartitionField]) -> Result<Vec<PartitionIndexGroup>, LakehouseError> {
    let col_idx: Vec<Option<usize>> = fields.iter().map(|f| {
        if f.transform == PartitionTransform::Void { Ok(None) } else {
            batch.schema().index_of(&f.source_name).map(Some)
                .map_err(|_| LakehouseError::InvalidInput(format!("partition column '{}' missing", f.source_name)))
        }
    }).collect::<Result<_, _>>()?;
    if fields.len() == 1 {
        let Some(c0) = col_idx[0] else {
            if batch.num_rows() == 0 { return Ok(Vec::new()); }
            let t = vec![PartitionValue::Null];
            return Ok(vec![(t.clone(), format_partition_dir(&t, fields), (0..batch.num_rows() as u32).collect())]);
        };
        let (col, tf) = (batch.column(c0).as_ref(), fields[0].transform);
        let mut g1: BTreeMap<PartitionValue, Vec<u32>> = BTreeMap::new();
        if tf == PartitionTransform::Identity {
            if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                for r in 0..batch.num_rows() {
                    let v = if a.is_null(r) { PartitionValue::Null } else { PartitionValue::Long(a.value(r)) };
                    g1.entry(v).or_default().push(r as u32);
                }
                return Ok(g1.into_iter().map(|(v, idxs)| { let t = vec![v]; let d = format_partition_dir(&t, fields); (t, d, idxs) }).collect());
            }
        }
        for r in 0..batch.num_rows() { g1.entry(eval_partition_value(col, r, tf)?).or_default().push(r as u32); }
        return Ok(g1.into_iter().map(|(v, idxs)| { let t = vec![v]; let d = format_partition_dir(&t, fields); (t, d, idxs) }).collect());
    }
    let mut groups: BTreeMap<Vec<PartitionValue>, Vec<u32>> = BTreeMap::new();
    for r in 0..batch.num_rows() {
        let mut tuple = Vec::with_capacity(fields.len());
        for (&ci, pf) in col_idx.iter().zip(fields) {
            tuple.push(ci.map_or(Ok(PartitionValue::Null), |i| eval_partition_value(batch.column(i).as_ref(), r, pf.transform))?);
        }
        groups.entry(tuple).or_default().push(r as u32);
    }
    Ok(groups.into_iter().map(|(t, idxs)| { let d = format_partition_dir(&t, fields); (t, d, idxs) }).collect())
}

pub fn split_batch_by_partition(batch: &RecordBatch, fields: &[IcebergPartitionField]) -> Result<Vec<(Vec<PartitionValue>, String, RecordBatch)>, LakehouseError> {
    if fields.is_empty() { return Ok(vec![(Vec::new(), String::new(), batch.clone())]); }
    group_partition_indices(batch, fields)?.into_iter()
        .map(|(t, d, idxs)| Ok((t, d, take_record_batch(batch, &UInt32Array::from(idxs))?))).collect()
}

pub fn partition_tuples_equal(a: &[PartitionValue], b: &[PartitionValue]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| match (x, y) {
            (PartitionValue::Int(i), PartitionValue::Long(l))
            | (PartitionValue::Long(l), PartitionValue::Int(i)) => i64::from(*i) == *l,
            _ => x == y,
        })
}

pub(crate) fn normalize_partition_tuple(pvals: &mut [PartitionValue], fields: &[IcebergPartitionField]) {
    for (v, pf) in pvals.iter_mut().zip(fields) {
        if pf.avro_type == "long" {
            if let PartitionValue::Int(i) = *v { *v = PartitionValue::Long(i64::from(i)); }
        }
    }
}

pub fn compute_partition_summaries(tuples: &[Vec<PartitionValue>], fields: &[IcebergPartitionField]) -> Vec<PartitionFieldSummary> {
    fields.iter().enumerate().map(|(i, pf)| {
        let (mut contains_null, mut min_v, mut max_v) = (false, None::<Cow<'_, PartitionValue>>, None::<Cow<'_, PartitionValue>>);
        for t in tuples {
            match t.get(i) {
                Some(PartitionValue::Null) | None => contains_null = true,
                Some(v) => {
                    let nv = match (pf.avro_type.as_str(), v) {
                        ("long", PartitionValue::Int(x)) => Cow::Owned(PartitionValue::Long(i64::from(*x))),
                        _ => Cow::Borrowed(v),
                    };
                    if min_v.as_ref().is_none_or(|m| *nv < **m) { min_v = Some(nv.clone()); }
                    if max_v.as_ref().is_none_or(|m| *nv > **m) { max_v = Some(nv); }
                }
            }
        }
        PartitionFieldSummary {
            contains_null, contains_nan: Some(false),
            lower_bound: min_v.as_deref().and_then(PartitionValue::to_bound_bytes),
            upper_bound: max_v.as_deref().and_then(PartitionValue::to_bound_bytes),
        }
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lakehouse::avro_ocf::{ManifestDataFile, ManifestEntryRecord};
    use std::sync::Arc;
    use arrow_schema::{Field, Schema};

    #[test]
    fn iceberg_appendix_b_murmur3_truncate_and_temporal_vectors() {
        // Official Iceberg Spec Appendix B hash vectors
        assert_eq!(iceberg_murmur3_32(&34i64.to_le_bytes()), 2_017_239_379);
        assert_eq!(iceberg_murmur3_32(b"iceberg"), 1_210_000_089);
        assert_eq!(iceberg_murmur3_32(&17_486i64.to_le_bytes()), -653_330_422); // 2017-11-16
        assert_eq!((iceberg_murmur3_32(b"iceberg") & 0x7FFF_FFFF) % 16, 9);

        let ints = Int32Array::from(vec![1, -1, -10, 11]);
        assert_eq!(eval_partition_value(&ints, 0, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Int(0));
        assert_eq!(eval_partition_value(&ints, 1, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Int(-10));
        assert_eq!(eval_partition_value(&ints, 2, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Int(-10));
        assert_eq!(eval_partition_value(&ints, 3, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Int(10));

        let strs = StringViewArray::from(vec!["abcdefg"]);
        assert_eq!(eval_partition_value(&strs, 0, PartitionTransform::Truncate(5)).unwrap(), PartitionValue::String("abcde".into()));

        // 2017-12-01 = 17501 days since 1970-01-01
        let dates = Date32Array::from(vec![17_501]);
        assert_eq!(eval_partition_value(&dates, 0, PartitionTransform::Year).unwrap(), PartitionValue::Int(47));
        assert_eq!(eval_partition_value(&dates, 0, PartitionTransform::Month).unwrap(), PartitionValue::Int(575));
        assert_eq!(eval_partition_value(&dates, 0, PartitionTransform::Day).unwrap(), PartitionValue::Int(17_501));
    }

    #[test]
    fn partitioned_manifest_avro_roundtrip() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Utf8View, false),
        ]));
        let rb = RecordBatch::try_new(schema, vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["us", "eu"])),
        ]).unwrap();
        let pf = vec![IcebergPartitionField {
            source_id: 2, source_name: "region".into(), field_id: 1000,
            name: "region".into(), transform: PartitionTransform::Identity, avro_type: "string".into(),
        }];
        let split = split_batch_by_partition(&rb, &pf).unwrap();
        assert_eq!(split.len(), 2);
        let entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(1), sequence_number: Some(1), file_sequence_number: Some(1),
            data_file: ManifestDataFile {
                content: 0, file_path: "s3://b/data/region=us/f1.parquet".into(), file_format: "PARQUET".into(),
                record_count: 1, file_size_in_bytes: 512, column_sizes: None, value_counts: None,
                null_value_counts: None, nan_value_counts: None, lower_bounds: None, upper_bounds: None,
                key_metadata: None, split_offsets: None, equality_ids: None, sort_order_id: Some(0),
            },
        };
        let bytes = encode_partitioned_manifest_file(
            &[(entry.clone(), vec![PartitionValue::String("us".into())])],
            r#"{"type":"struct","schema-id":0,"fields":[]}"#, 0, 0, &pf, b"data",
        );
        let (_, dec) = decode_partitioned_manifest_file(&bytes).unwrap();
        assert_eq!(dec.len(), 1);
        assert_eq!(dec[0].0, entry);
        assert_eq!(dec[0].1, vec![PartitionValue::String("us".into())]);
    }

    #[test]
    fn void_transform_evaluates_to_null_and_resolves_historical_schemas_newest_first() {
        use crate::lakehouse::iceberg_model::IcebergField;

        assert_eq!(PartitionTransform::parse("void").unwrap(), PartitionTransform::Void);
        assert_eq!(PartitionTransform::Void.as_iceberg_str(), "void");
        let ints = Int32Array::from(vec![7, 9]);
        assert_eq!(eval_partition_value(&ints, 0, PartitionTransform::Void).unwrap(), PartitionValue::Null);

        let s0 = IcebergSchema {
            schema_type: "struct".into(), schema_id: 0,
            fields: vec![
                IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                IcebergField { id: 2, name: "tenant_id".into(), required: false, field_type: "int".into() },
                IcebergField { id: 3, name: "region".into(), required: false, field_type: "string".into() },
            ],
        };
        let s1 = IcebergSchema {
            schema_type: "struct".into(), schema_id: 1,
            fields: vec![
                IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                IcebergField { id: 2, name: "tenant_id".into(), required: false, field_type: "long".into() },
                IcebergField { id: 3, name: "region".into(), required: false, field_type: "string".into() },
            ],
        };
        let s2 = IcebergSchema {
            schema_type: "struct".into(), schema_id: 2,
            fields: vec![
                IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                IcebergField { id: 3, name: "region".into(), required: false, field_type: "string".into() },
            ],
        };
        let spec = IcebergPartitionSpec {
            spec_id: 0,
            fields: vec![serde_json::json!({"source-id": 2, "field-id": 1000, "name": "tenant_id", "transform": "identity"})],
        };
        // Passing s0 and s1 (out of order) must pick newest schema_id=1 ("long") over schema_id=0 ("int")!
        let pfs = parse_partition_fields_from_spec_with_schemas(&s2, &[s1, s0], &spec).unwrap();
        assert_eq!(pfs[0].avro_type, "long");
        assert_eq!(pfs[0].source_name, "tenant_id");
    }

    #[test]
    fn int_to_long_partition_equality_and_8byte_summaries_handle_widening() {
        assert!(partition_tuples_equal(&[PartitionValue::Int(7)], &[PartitionValue::Long(7)]));
        assert!(partition_tuples_equal(&[PartitionValue::Long(-42)], &[PartitionValue::Int(-42)]));
        assert!(!partition_tuples_equal(&[PartitionValue::Int(7)], &[PartitionValue::Long(8)]));
        assert!(!partition_tuples_equal(&[PartitionValue::Int(7)], &[PartitionValue::Long(7), PartitionValue::Null]));
        assert!(partition_tuples_equal(&[PartitionValue::Null], &[PartitionValue::Null]));

        let long_field = vec![IcebergPartitionField {
            source_id: 1, source_name: "tenant_id".into(), field_id: 1000,
            name: "tenant_id".into(), transform: PartitionTransform::Identity, avro_type: "long".into(),
        }];
        // Derived enum Ord puts Int(1000) < Long(1); numeric normalization must yield min=Long(1), max=Long(1000) as 8-byte bounds!
        let mixed = vec![
            vec![PartitionValue::Int(1000)],
            vec![PartitionValue::Long(1)],
            vec![PartitionValue::Null],
        ];
        let sums = compute_partition_summaries(&mixed, &long_field);
        assert_eq!(sums.len(), 1);
        assert!(sums[0].contains_null);
        assert_eq!(sums[0].lower_bound.as_deref(), Some(1i64.to_le_bytes().as_slice()));
        assert_eq!(sums[0].upper_bound.as_deref(), Some(1000i64.to_le_bytes().as_slice()));

        // All-Int tuples on a widened "long" field must still emit 8-byte bounds!
        let int_only = vec![vec![PartitionValue::Int(-5)], vec![PartitionValue::Int(42)]];
        let sums_w = compute_partition_summaries(&int_only, &long_field);
        assert_eq!(sums_w[0].lower_bound.as_deref(), Some((-5i64).to_le_bytes().as_slice()));
        assert_eq!(sums_w[0].upper_bound.as_deref(), Some(42i64.to_le_bytes().as_slice()));

        // Unwidened "int" field continues emitting 4-byte bounds.
        let int_field = vec![IcebergPartitionField {
            source_id: 1, source_name: "tenant_id".into(), field_id: 1000,
            name: "tenant_id".into(), transform: PartitionTransform::Identity, avro_type: "int".into(),
        }];
        let sums_i = compute_partition_summaries(&int_only, &int_field);
        assert_eq!(sums_i[0].lower_bound.as_deref(), Some((-5i32).to_le_bytes().as_slice()));
        assert_eq!(sums_i[0].upper_bound.as_deref(), Some(42i32.to_le_bytes().as_slice()));
    }
}
