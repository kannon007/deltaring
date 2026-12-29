//! Fast Deterministic Content Hashing & Zero-Lookup-Per-Row Streaming Iceberg v2 Stats
//! (`deltaring-connectors::lakehouse::iceberg_stats_fast`).

#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::BTreeMap;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringViewArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, TimeUnit};
use parquet::file::metadata::ParquetMetaData;

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_stats::{
    encode_iceberg_decimal_unscaled, extract_iceberg_file_stats, IcebergFileStats,
};

/// Fast deterministic 64-bit content hash for Parquet and Iceberg artifact bytes.
///
/// Processes 32 KiB L1-resident chunks in a single DRAM pass using two independent
/// hardware/SIMD-accelerated CRC32 polynomials (`crc32c` Castagnoli + `crc32fast` IEEE)
/// mixed with payload length via SplitMix64 avalanche. 100% deterministic for DST.
#[inline]
pub(crate) fn fast_content_hash64(bytes: &[u8]) -> u64 {
    let mut c_castagnoli = 0u32;
    let mut h_ieee = crc32fast::Hasher::new();
    for chunk in bytes.chunks(32 * 1024) {
        c_castagnoli = crc32c::crc32c_append(c_castagnoli, chunk);
        h_ieee.update(chunk);
    }
    let c_ieee = h_ieee.finalize();
    let mut h = ((u64::from(c_castagnoli) << 32) | u64::from(c_ieee))
        ^ (bytes.len() as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    h ^= h >> 30;
    h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94D0_49BB_1331_11EB);
    h ^ (h >> 31)
}

#[inline]
fn slice_ord_minmax<T: Copy + Ord>(vals: &[T]) -> Option<(T, T)> {
    let (&first, rest) = vals.split_first()?;
    let (mut lo, mut hi) = (first, first);
    for &x in rest {
        if x < lo { lo = x; }
        if x > hi { hi = x; }
    }
    Some((lo, hi))
}

#[inline]
fn array_ord_minmax<A: Array, T: Copy + Ord>(arr: &A, values: &[T]) -> Option<(T, T)> {
    let nc = arr.null_count();
    if nc == 0 {
        return slice_ord_minmax(values);
    }
    if nc == arr.len() {
        return None;
    }
    let mut bounds: Option<(T, T)> = None;
    for (i, &x) in values.iter().enumerate() {
        if !arr.is_null(i) {
            bounds = Some(match bounds {
                Some((l, h)) => (l.min(x), h.max(x)),
                None => (x, x),
            });
        }
    }
    bounds
}

#[inline]
fn array_bool_minmax(arr: &BooleanArray) -> Option<(bool, bool)> {
    let non_null = arr.len().saturating_sub(arr.null_count());
    if non_null == 0 {
        return None;
    }
    let tc = arr.true_count();
    let fc = non_null.saturating_sub(tc);
    Some((fc == 0, tc > 0))
}

#[inline]
fn array_f32_minmax(arr: &Float32Array) -> (i64, Option<(f32, f32)>) {
    let nc = arr.null_count();
    if nc == arr.len() {
        return (0, None);
    }
    let vals = arr.values();
    let (mut nans, mut lo, mut hi) = (0i64, None::<f32>, None::<f32>);
    if nc == 0 {
        for &x in vals {
            if x.is_nan() { nans += 1; continue; }
            lo = Some(lo.map_or(x, |c| if x.total_cmp(&c) == Ordering::Less { x } else { c }));
            hi = Some(hi.map_or(x, |c| if x.total_cmp(&c) == Ordering::Greater { x } else { c }));
        }
    } else {
        for (i, &x) in vals.iter().enumerate() {
            if arr.is_null(i) { continue; }
            if x.is_nan() { nans += 1; continue; }
            lo = Some(lo.map_or(x, |c| if x.total_cmp(&c) == Ordering::Less { x } else { c }));
            hi = Some(hi.map_or(x, |c| if x.total_cmp(&c) == Ordering::Greater { x } else { c }));
        }
    }
    (nans, lo.zip(hi))
}

#[inline]
fn array_f64_minmax(arr: &Float64Array) -> (i64, Option<(f64, f64)>) {
    let nc = arr.null_count();
    if nc == arr.len() {
        return (0, None);
    }
    let vals = arr.values();
    let (mut nans, mut lo, mut hi) = (0i64, None::<f64>, None::<f64>);
    if nc == 0 {
        for &x in vals {
            if x.is_nan() { nans += 1; continue; }
            lo = Some(lo.map_or(x, |c| if x.total_cmp(&c) == Ordering::Less { x } else { c }));
            hi = Some(hi.map_or(x, |c| if x.total_cmp(&c) == Ordering::Greater { x } else { c }));
        }
    } else {
        for (i, &x) in vals.iter().enumerate() {
            if arr.is_null(i) { continue; }
            if x.is_nan() { nans += 1; continue; }
            lo = Some(lo.map_or(x, |c| if x.total_cmp(&c) == Ordering::Less { x } else { c }));
            hi = Some(hi.map_or(x, |c| if x.total_cmp(&c) == Ordering::Greater { x } else { c }));
        }
    }
    (nans, lo.zip(hi))
}

#[inline]
fn array_str_view_minmax(arr: &StringViewArray) -> Option<(&[u8], &[u8])> {
    let nc = arr.null_count();
    if nc == arr.len() {
        return None;
    }
    let (mut lo, mut hi) = (None::<&[u8]>, None::<&[u8]>);
    if nc == 0 {
        for i in 0..arr.len() {
            let b = arr.value(i).as_bytes();
            lo = Some(lo.map_or(b, |c| if b < c { b } else { c }));
            hi = Some(hi.map_or(b, |c| if b > c { b } else { c }));
        }
    } else {
        for i in 0..arr.len() {
            if arr.is_null(i) { continue; }
            let b = arr.value(i).as_bytes();
            lo = Some(lo.map_or(b, |c| if b < c { b } else { c }));
            hi = Some(hi.map_or(b, |c| if b > c { b } else { c }));
        }
    }
    lo.zip(hi)
}

#[inline]
fn array_bin_view_minmax(arr: &BinaryViewArray) -> Option<(&[u8], &[u8])> {
    let nc = arr.null_count();
    if nc == arr.len() {
        return None;
    }
    let (mut lo, mut hi) = (None::<&[u8]>, None::<&[u8]>);
    if nc == 0 {
        for i in 0..arr.len() {
            let b = arr.value(i);
            lo = Some(lo.map_or(b, |c| if b < c { b } else { c }));
            hi = Some(hi.map_or(b, |c| if b > c { b } else { c }));
        }
    } else {
        for i in 0..arr.len() {
            if arr.is_null(i) { continue; }
            let b = arr.value(i);
            lo = Some(lo.map_or(b, |c| if b < c { b } else { c }));
            hi = Some(hi.map_or(b, |c| if b > c { b } else { c }));
        }
    }
    lo.zip(hi)
}

enum ColMinMax {
    Bool(bool, bool),
    I32(i32, i32),
    I64(i64, i64),
    F32(f32, f32),
    F64(f64, f64),
    Dec(i128, i128),
    Bytes(Vec<u8>, Vec<u8>),
}

impl ColMinMax {
    fn to_bounds(&self) -> (Vec<u8>, Vec<u8>) {
        match self {
            Self::Bool(l, h) => (vec![u8::from(*l)], vec![u8::from(*h)]),
            Self::I32(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::I64(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::F32(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::F64(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::Dec(l, h) => (encode_iceberg_decimal_unscaled(*l), encode_iceberg_decimal_unscaled(*h)),
            Self::Bytes(l, h) => (l.clone(), h.clone()),
        }
    }
}

/// Streaming per-file Iceberg v2 column stats accumulator.
/// Computes batch-local `(min, max)` on tight slices and merges into `self.bounds` AT MOST ONCE
/// per column per batch (eliminating per-row `BTreeMap::entry` lookups).
#[derive(Default)]
pub(crate) struct StreamingStatsAcc {
    value_counts: BTreeMap<i32, i64>,
    null_value_counts: BTreeMap<i32, i64>,
    nan_value_counts: BTreeMap<i32, i64>,
    bounds: BTreeMap<i32, ColMinMax>,
}

impl StreamingStatsAcc {
    fn merge_ord<T: Copy + Ord>(
        bounds: &mut BTreeMap<i32, ColMinMax>,
        fid: i32,
        mm: Option<(T, T)>,
        make: fn(T, T) -> ColMinMax,
        extract: fn(&mut ColMinMax) -> Option<(&mut T, &mut T)>,
    ) {
        let Some((bl, bh)) = mm else { return; };
        bounds
            .entry(fid)
            .and_modify(|m| {
                if let Some((l, h)) = extract(m) {
                    *l = (*l).min(bl);
                    *h = (*h).max(bh);
                }
            })
            .or_insert_with(|| make(bl, bh));
    }

    fn merge_bytes(&mut self, fid: i32, mm: Option<(&[u8], &[u8])>) {
        let Some((bl, bh)) = mm else { return; };
        self.bounds
            .entry(fid)
            .and_modify(|m| {
                if let ColMinMax::Bytes(l, h) = m {
                    if bl < l.as_slice() { l.clear(); l.extend_from_slice(bl); }
                    if bh > h.as_slice() { h.clear(); h.extend_from_slice(bh); }
                }
            })
            .or_insert_with(|| ColMinMax::Bytes(bl.to_vec(), bh.to_vec()));
    }

    pub(crate) fn update(&mut self, batch: &RecordBatch, field_ids: &[i32]) -> Result<(), LakehouseError> {
        let rows = batch.num_rows() as i64;
        for (ci, (&fid, field)) in field_ids.iter().zip(batch.schema().fields().iter()).enumerate() {
            let col = batch.column(ci);
            *self.value_counts.entry(fid).or_insert(0) += rows;
            *self.null_value_counts.entry(fid).or_insert(0) += col.null_count() as i64;
            match field.data_type() {
                DataType::Boolean => {
                    let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
                    Self::merge_ord(&mut self.bounds, fid, array_bool_minmax(a), ColMinMax::Bool, |m| {
                        if let ColMinMax::Bool(l, h) = m { Some((l, h)) } else { None }
                    });
                }
                DataType::Int32 => {
                    let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
                    Self::merge_ord(&mut self.bounds, fid, array_ord_minmax(a, a.values()), ColMinMax::I32, |m| {
                        if let ColMinMax::I32(l, h) = m { Some((l, h)) } else { None }
                    });
                }
                DataType::Date32 => {
                    let a = col.as_any().downcast_ref::<Date32Array>().unwrap();
                    Self::merge_ord(&mut self.bounds, fid, array_ord_minmax(a, a.values()), ColMinMax::I32, |m| {
                        if let ColMinMax::I32(l, h) = m { Some((l, h)) } else { None }
                    });
                }
                DataType::Int64 => {
                    let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
                    Self::merge_ord(&mut self.bounds, fid, array_ord_minmax(a, a.values()), ColMinMax::I64, |m| {
                        if let ColMinMax::I64(l, h) = m { Some((l, h)) } else { None }
                    });
                }
                DataType::Time64(TimeUnit::Microsecond) => {
                    let a = col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
                    let mm = array_ord_minmax(a, a.values());
                    if let Some((bl, bh)) = mm {
                        if !(0..86_400_000_000).contains(&bl) || !(0..86_400_000_000).contains(&bh) {
                            let bad = if bl < 0 { bl } else { bh };
                            return Err(LakehouseError::InvalidInput(format!(
                                "Time64(Microsecond) value {bad} out of Iceberg v2 range [0, 86400000000)"
                            )));
                        }
                    }
                    Self::merge_ord(&mut self.bounds, fid, mm, ColMinMax::I64, |m| {
                        if let ColMinMax::I64(l, h) = m { Some((l, h)) } else { None }
                    });
                }
                DataType::Timestamp(TimeUnit::Microsecond, _) => {
                    let a = col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
                    Self::merge_ord(&mut self.bounds, fid, array_ord_minmax(a, a.values()), ColMinMax::I64, |m| {
                        if let ColMinMax::I64(l, h) = m { Some((l, h)) } else { None }
                    });
                }
                DataType::Float32 => {
                    let a = col.as_any().downcast_ref::<Float32Array>().unwrap();
                    let (nans, mm) = array_f32_minmax(a);
                    *self.nan_value_counts.entry(fid).or_insert(0) += nans;
                    if let Some((bl, bh)) = mm {
                        self.bounds
                            .entry(fid)
                            .and_modify(|m| {
                                if let ColMinMax::F32(l, h) = m {
                                    if bl.total_cmp(l) == Ordering::Less { *l = bl; }
                                    if bh.total_cmp(h) == Ordering::Greater { *h = bh; }
                                }
                            })
                            .or_insert(ColMinMax::F32(bl, bh));
                    }
                }
                DataType::Float64 => {
                    let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
                    let (nans, mm) = array_f64_minmax(a);
                    *self.nan_value_counts.entry(fid).or_insert(0) += nans;
                    if let Some((bl, bh)) = mm {
                        self.bounds
                            .entry(fid)
                            .and_modify(|m| {
                                if let ColMinMax::F64(l, h) = m {
                                    if bl.total_cmp(l) == Ordering::Less { *l = bl; }
                                    if bh.total_cmp(h) == Ordering::Greater { *h = bh; }
                                }
                            })
                            .or_insert(ColMinMax::F64(bl, bh));
                    }
                }
                DataType::Decimal128(_, _) => {
                    let a = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
                    Self::merge_ord(&mut self.bounds, fid, array_ord_minmax(a, a.values()), ColMinMax::Dec, |m| {
                        if let ColMinMax::Dec(l, h) = m { Some((l, h)) } else { None }
                    });
                }
                DataType::Utf8View => {
                    let a = col.as_any().downcast_ref::<StringViewArray>().unwrap();
                    self.merge_bytes(fid, array_str_view_minmax(a));
                }
                DataType::BinaryView => {
                    let a = col.as_any().downcast_ref::<BinaryViewArray>().unwrap();
                    self.merge_bytes(fid, array_bin_view_minmax(a));
                }
                other => {
                    return Err(LakehouseError::InvalidInput(format!(
                        "unsupported Iceberg stats type: {other:?}"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn apply_into_stats(self, s: &mut IcebergFileStats) {
        s.value_counts = self.value_counts;
        s.null_value_counts = self.null_value_counts;
        s.nan_value_counts = self.nan_value_counts;
        for (fid, mm) in self.bounds {
            let (l, h) = mm.to_bounds();
            s.lower_bounds.insert(fid, l);
            s.upper_bounds.insert(fid, h);
        }
    }

    pub(crate) fn finalize(
        self,
        field_ids: &[i32],
        pmeta: &ParquetMetaData,
    ) -> Result<IcebergFileStats, LakehouseError> {
        let mut s = extract_iceberg_file_stats(&[], field_ids, pmeta)?;
        self.apply_into_stats(&mut s);
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{Field, Schema};
    use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

    use super::*;

    #[test]
    fn fast_content_hash64_is_deterministic_and_bit_sensitive() {
        let mut payload = vec![0x5Au8; 100_000];
        let h1 = fast_content_hash64(&payload);
        let h2 = fast_content_hash64(&payload);
        assert_eq!(h1, h2);
        assert_ne!(h1, fast_content_hash64(b""));
        payload[65_537] ^= 0x01;
        assert_ne!(h1, fast_content_hash64(&payload));
    }

    #[test]
    fn streaming_stats_acc_matches_extract_iceberg_file_stats_across_nulls_and_nans() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i32", DataType::Int32, true),
            Field::new("i64", DataType::Int64, false),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("dec", DataType::Decimal128(18, 2), true),
            Field::new("s", DataType::Utf8View, true),
            Field::new("bin", DataType::BinaryView, true),
            Field::new("all_null", DataType::Int64, true),
        ]));
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                Arc::new(Int32Array::from(vec![Some(-5), Some(10)])),
                Arc::new(Int64Array::from(vec![100, -20])),
                Arc::new(Float32Array::from(vec![Some(f32::NAN), Some(0.0f32)])),
                Arc::new(Float64Array::from(vec![Some(-0.0f64), Some(2.5f64)])),
                Arc::new(Decimal128Array::from(vec![Some(-999), None]).with_precision_and_scale(18, 2).unwrap()),
                Arc::new(StringViewArray::from(vec![Some("zeta"), Some("beta")])),
                Arc::new(BinaryViewArray::from(vec![Some(b"\x01\xff".as_slice()), None])),
                Arc::new(Int64Array::from(vec![None, None])),
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BooleanArray::from(vec![Some(false), Some(true)])),
                Arc::new(Int32Array::from(vec![None, Some(42)])),
                Arc::new(Int64Array::from(vec![500, 30])),
                Arc::new(Float32Array::from(vec![Some(-0.0f32), None])),
                Arc::new(Float64Array::from(vec![Some(f64::NAN), Some(0.0f64)])),
                Arc::new(Decimal128Array::from(vec![Some(12345), Some(0)]).with_precision_and_scale(18, 2).unwrap()),
                Arc::new(StringViewArray::from(vec![None, Some("alpha")])),
                Arc::new(BinaryViewArray::from(vec![Some(b"\x00".as_slice()), Some(b"\xff".as_slice())])),
                Arc::new(Int64Array::from(vec![None, None])),
            ],
        )
        .unwrap();
        let fids: Vec<i32> = (1..=9).collect();
        let (_, pmeta) = export_batches_to_parquet_with_metadata(
            &[b1.clone(), b2.clone()],
            ParquetFloatEncoding::Plain,
            true,
        )
        .unwrap()
        .unwrap();
        let ref_stats = extract_iceberg_file_stats(&[b1.clone(), b2.clone()], &fids, &pmeta).unwrap();
        let mut acc = StreamingStatsAcc::default();
        acc.update(&b1, &fids).unwrap();
        acc.update(&b2, &fids).unwrap();
        let fast_stats = acc.finalize(&fids, &pmeta).unwrap();
        assert_eq!(fast_stats, ref_stats);
        // Verify -0.0 total_cmp lower bound preserved for Float32/Float64
        assert_eq!(fast_stats.lower_bounds[&4], (-0.0f32).to_le_bytes().to_vec());
        assert_eq!(fast_stats.lower_bounds[&5], (-0.0f64).to_le_bytes().to_vec());
        assert!(!fast_stats.lower_bounds.contains_key(&9));
    }
}
