//! Cross-Engine Canonical Value Hashing, Projection & Fixed-Point Checksum Helpers
//! for [`crate::fingerprint::VNodeFingerprintTracker`].

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, RecordBatch, RecordBatchOptions, StringViewArray, Time32MillisecondArray,
    Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::{normalize_schema_to_views, normalize_to_views, DeltaBatch};

use crate::model::{extract_logical_type, ConnectorError, LogicalType, TableSpec};

const SCALE_1E6: i128 = 1_000_000;

/// Builds a case-insensitive cross-engine canonical [`TableSpec`] aligned on view types.
pub(crate) fn canonical_reconcile_spec(native: &TableSpec) -> TableSpec {
    let view_schema = normalize_schema_to_views(&native.schema);
    let fields: Vec<Field> = view_schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::UInt64 => DataType::Decimal128(20, 0),
                other => other.clone(),
            };
            Field::new(f.name().to_ascii_lowercase(), dt, f.is_nullable())
                .with_metadata(f.metadata().clone())
        })
        .collect();
    let pks = native.pk_columns.iter().map(|k| k.to_ascii_lowercase()).collect();
    TableSpec::new(native.id.clone(), Arc::new(Schema::new(fields)), pks)
}

/// Projects and aligns a sink-aligned [`RecordBatch`] onto `canon_schema` by case-insensitive
/// column name (handling reordered columns, extra/kept-nullable sink columns, mixed-case
/// identifiers, and lossless `Boolean -> Decimal128` supersets).
pub(crate) fn project_batch_to_canon_schema(
    batch: &RecordBatch,
    canon_schema: &SchemaRef,
) -> Result<RecordBatch, ConnectorError> {
    let view_rb = normalize_to_views(batch.clone())?;
    let src_schema = view_rb.schema();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(canon_schema.fields().len());
    let mut fields: Vec<Field> = Vec::with_capacity(canon_schema.fields().len());
    for cf in canon_schema.fields() {
        let idx = src_schema
            .index_of(cf.name())
            .ok()
            .or_else(|| {
                src_schema
                    .fields()
                    .iter()
                    .position(|sf| sf.name().eq_ignore_ascii_case(cf.name()))
            })
            .ok_or_else(|| {
                ConnectorError::InvalidInput(format!(
                    "fingerprint batch missing expected column '{}'",
                    cf.name()
                ))
            })?;
        let raw_col = view_rb.column(idx);
        let col: ArrayRef = if cf.data_type() == &DataType::Boolean
            && matches!(raw_col.data_type(), DataType::Decimal128(_, _))
        {
            let arr = raw_col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Arc::new(
                (0..arr.len())
                    .map(|i| (!arr.is_null(i)).then(|| arr.value(i) != 0))
                    .collect::<BooleanArray>(),
            )
        } else {
            Arc::clone(raw_col)
        };
        let nullable = cf.is_nullable() || col.null_count() > 0;
        fields.push(
            Field::new(cf.name(), col.data_type().clone(), nullable)
                .with_metadata(cf.metadata().clone()),
        );
        cols.push(col);
    }
    let out_schema = Arc::new(Schema::new_with_metadata(fields, canon_schema.metadata().clone()));
    let opts = RecordBatchOptions::new().with_row_count(Some(view_rb.num_rows()));
    Ok(RecordBatch::try_new_with_options(out_schema, cols, &opts)?)
}

pub(crate) fn project_delta_batch_to_canon_schema(
    qb: &DeltaBatch,
    canon_schema: &SchemaRef,
) -> Result<DeltaBatch, ConnectorError> {
    let payload = project_batch_to_canon_schema(&qb.payload, canon_schema)?;
    let mut out = DeltaBatch::try_new(
        qb.envelope,
        payload,
        qb.dlq_mask.clone(),
        qb.z_weights.clone(),
    )?;
    out.dlq_entries = qb.dlq_entries.clone();
    Ok(out)
}

pub(crate) fn canonicalize_decimal_str(raw: &str) -> String {
    let s = raw.trim();
    let (neg, body) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_p, frac_p) = match body.split_once('.') {
        Some((i, f)) => (i.trim_start_matches('0'), f.trim_end_matches('0')),
        None => (body.trim_start_matches('0'), ""),
    };
    let norm_int = if int_p.is_empty() { "0" } else { int_p };
    if norm_int == "0" && frac_p.is_empty() {
        return "0".into();
    }
    let sign = if neg { "-" } else { "" };
    if frac_p.is_empty() {
        format!("{sign}{norm_int}")
    } else {
        format!("{sign}{norm_int}.{frac_p}")
    }
}

pub(crate) fn format_decimal128_canonical(val: i128, scale: i8) -> String {
    if val == 0 {
        return "0".into();
    }
    let neg = if val < 0 { "-" } else { "" };
    let digits = val.unsigned_abs().to_string();
    if scale <= 0 {
        return format!("{neg}{digits}{}", "0".repeat(scale.unsigned_abs() as usize));
    }
    let sc = scale as usize;
    let raw = if digits.len() <= sc {
        format!("{neg}0.{}{digits}", "0".repeat(sc - digits.len()))
    } else {
        let split = digits.len() - sc;
        format!("{neg}{}.{}", &digits[..split], &digits[split..])
    };
    canonicalize_decimal_str(&raw)
}

pub(crate) fn canonical_fingerprint_type(field: &Field) -> DataType {
    match field.data_type() {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Decimal128(_, _) => DataType::Utf8View,
        DataType::Float32 | DataType::Float64 => DataType::Float64,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _)
        | DataType::Time32(_) | DataType::Time64(_) => DataType::Int64,
        DataType::FixedSizeBinary(_) => DataType::BinaryView,
        other => other.clone(),
    }
}

pub(crate) fn canonicalize_hash_column(col: &ArrayRef, field: &Field) -> ArrayRef {
    let n = col.len();
    macro_rules! int_sv {
        ($ty:ty) => {{
            let a = col.as_any().downcast_ref::<$ty>().unwrap();
            Arc::new((0..n).map(|i| (!a.is_null(i)).then(|| a.value(i).to_string())).collect::<StringViewArray>())
        }};
    }
    macro_rules! scale_i64 {
        ($ty:ty, $f:expr) => {{
            let a = col.as_any().downcast_ref::<$ty>().unwrap();
            let f: fn(_) -> i64 = $f;
            Arc::new((0..n).map(|i| (!a.is_null(i)).then(|| f(a.value(i)))).collect::<Int64Array>())
        }};
    }
    match col.data_type() {
        DataType::Int8 => int_sv!(Int8Array),
        DataType::Int16 => int_sv!(Int16Array),
        DataType::Int32 => int_sv!(Int32Array),
        DataType::Int64 => int_sv!(Int64Array),
        DataType::UInt8 => int_sv!(UInt8Array),
        DataType::UInt16 => int_sv!(UInt16Array),
        DataType::UInt32 => int_sv!(UInt32Array),
        DataType::UInt64 => int_sv!(UInt64Array),
        DataType::Decimal128(_, _) if field.data_type() == &DataType::Boolean => {
            let arr = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i) != 0)).collect::<BooleanArray>())
        }
        DataType::Decimal128(_, s) => {
            let arr = col.as_any().downcast_ref::<Decimal128Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| format_decimal128_canonical(arr.value(i), *s))).collect::<StringViewArray>())
        }
        DataType::Float64 => {
            let arr = col.as_any().downcast_ref::<Float64Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| { let v = arr.value(i); if v.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else if v == 0.0 { 0.0 } else { v } })).collect::<Float64Array>())
        }
        DataType::Float32 => {
            let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| { let v = f64::from(arr.value(i)); if v.is_nan() { f64::from_bits(0x7ff8_0000_0000_0000) } else if v == 0.0 { 0.0 } else { v } })).collect::<Float64Array>())
        }
        DataType::Date32 => scale_i64!(Date32Array, |v: i32| i64::from(v).saturating_mul(86_400_000_000)),
        DataType::Date64 => scale_i64!(Date64Array, |v: i64| v.saturating_mul(1_000)),
        DataType::Timestamp(TimeUnit::Second, _) => scale_i64!(TimestampSecondArray, |v: i64| v.saturating_mul(1_000_000)),
        DataType::Timestamp(TimeUnit::Millisecond, _) => scale_i64!(TimestampMillisecondArray, |v: i64| v.saturating_mul(1_000)),
        DataType::Timestamp(TimeUnit::Microsecond, _) => scale_i64!(TimestampMicrosecondArray, |v: i64| v),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => scale_i64!(TimestampNanosecondArray, |v: i64| v / 1_000),
        DataType::Time32(TimeUnit::Second) => scale_i64!(Time32SecondArray, |v: i32| i64::from(v) * 1_000_000),
        DataType::Time32(TimeUnit::Millisecond) => scale_i64!(Time32MillisecondArray, |v: i32| i64::from(v) * 1_000),
        DataType::Time64(TimeUnit::Microsecond) => scale_i64!(Time64MicrosecondArray, |v: i64| v),
        DataType::Time64(TimeUnit::Nanosecond) => scale_i64!(Time64NanosecondArray, |v: i64| v / 1_000),
        DataType::FixedSizeBinary(_) => {
            let arr = col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i))).collect::<BinaryViewArray>())
        }
        DataType::Utf8View if extract_logical_type(field) == Some(LogicalType::DecimalVar) => {
            let arr = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| canonicalize_decimal_str(arr.value(i)))).collect::<StringViewArray>())
        }
        _ => Arc::clone(col),
    }
}

/// Accumulates exact `1e6` fixed-point `z_weight`-signed checksums (lossless on `Decimal128` & ints).
pub fn accumulate_batch_column_checksums(
    sums: &mut BTreeMap<String, i128>,
    target_cols: &[String],
    qbatch: &DeltaBatch,
) {
    let rb = &qbatch.payload;
    if rb.num_rows() == 0 {
        return;
    }
    let schema = rb.schema();
    for (ci, field) in schema.fields().iter().enumerate() {
        if (!target_cols.is_empty() && !target_cols.iter().any(|c| c.eq_ignore_ascii_case(field.name())))
            || !is_checksum_numeric_type(field.data_type())
        {
            continue;
        }
        let col = rb.column(ci);
        let entry = sums.entry(field.name().to_ascii_lowercase()).or_insert(0);
        for r in 0..rb.num_rows() {
            if !qbatch.is_row_valid(r) || col.is_null(r) {
                continue;
            }
            let w = i128::from(qbatch.z_weight(r));
            if w == 0 {
                continue;
            }
            if let Some(scaled) = numeric_cell_scaled_1e6(col.as_ref(), r) {
                *entry = entry.wrapping_add(scaled.wrapping_mul(w));
            }
        }
    }
}

pub fn is_checksum_numeric_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _)
    )
}

fn numeric_cell_scaled_1e6(col: &dyn Array, row: usize) -> Option<i128> {
    match col.data_type() {
        DataType::Int8 => Some(i128::from(col.as_any().downcast_ref::<Int8Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::Int16 => Some(i128::from(col.as_any().downcast_ref::<Int16Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::Int32 => Some(i128::from(col.as_any().downcast_ref::<Int32Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::Int64 => Some(i128::from(col.as_any().downcast_ref::<Int64Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::UInt8 => Some(i128::from(col.as_any().downcast_ref::<UInt8Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::UInt16 => Some(i128::from(col.as_any().downcast_ref::<UInt16Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::UInt32 => Some(i128::from(col.as_any().downcast_ref::<UInt32Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::UInt64 => Some(i128::from(col.as_any().downcast_ref::<UInt64Array>()?.value(row)).wrapping_mul(SCALE_1E6)),
        DataType::Float32 => {
            let v = f64::from(col.as_any().downcast_ref::<Float32Array>()?.value(row));
            v.is_finite().then(|| (v * (SCALE_1E6 as f64)).round() as i128)
        }
        DataType::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>()?.value(row);
            v.is_finite().then(|| (v * (SCALE_1E6 as f64)).round() as i128)
        }
        DataType::Decimal128(_, scale) => {
            let v = col.as_any().downcast_ref::<Decimal128Array>()?.value(row);
            let diff = 6i32 - i32::from(*scale);
            if diff >= 0 {
                let factor = 10i128.checked_pow(diff as u32)?;
                Some(v.wrapping_mul(factor))
            } else {
                let div = 10i128.checked_pow(diff.unsigned_abs())?;
                Some(v / div)
            }
        }
        _ => None,
    }
}

impl crate::fingerprint::VNodeFingerprintTracker {
    /// Verifies BEFORE mutating `self` whether `proj_zsets` forms an exact paired-Z-set delta
    /// against committed/staged key hashes (rejecting unpaired `+1` overwrites of existing PKs,
    /// key-only/`NULL`-non-PK deletes, mismatched `-1` retractions, NULL PKs, or `|w| > 1`).
    pub(crate) fn check_keyed_zsets_exact(
        &self,
        proj_zsets: &[DeltaBatch],
        has_keyed_ops: bool,
    ) -> Result<bool, ConnectorError> {
        let Some((store, operator_id, table_ord)) = self.mode.tracked_store() else {
            return Ok(false);
        };
        if has_keyed_ops && proj_zsets.iter().all(|qb| qb.num_rows() == 0) {
            return Ok(false);
        }
        let mut sim: BTreeMap<Vec<u8>, Option<u64>> = BTreeMap::new();
        for qb in proj_zsets {
            let key_only_flag =
                (qb.envelope.flags & deltaring_core::frame_flags::KEY_ONLY_DELETES) != 0;
            let (clean, valid_weights, _dlq) = deltaring_core::split_valid_and_dlq_with_weights(
                &qb.payload,
                qb.dlq_mask.as_ref(),
                qb.z_weights.as_ref(),
            )?;
            let rows = clean.num_rows();
            if rows == 0 {
                continue;
            }
            if clean.columns().len() != self.view_schema.fields().len() {
                return Ok(false);
            }
            let clean = normalize_to_views(clean)?;
            let norm_cols: Vec<ArrayRef> = clean
                .columns()
                .iter()
                .enumerate()
                .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i)))
                .collect();
            let pk_cols: Vec<ArrayRef> =
                self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
            let has_pk_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
            let pk_rows = self.pk_converter.convert_columns(&pk_cols)?;
            let full_rows = self.full_converter.convert_columns(&norm_cols)?;
            let weights_slice = valid_weights.as_deref();

            for r in 0..rows {
                let weight = weights_slice.map_or(1i32, |w| w[r]);
                if weight == 0 {
                    continue;
                }
                if (has_pk_nulls && pk_cols.iter().any(|c| c.is_null(r)))
                    || (weight != 1 && weight != -1)
                {
                    return Ok(false);
                }
                let pk_bytes = pk_rows.row(r);
                let row_hash = deltaring_core::deterministic_hash64(full_rows.row(r).as_ref());
                let cur = match sim.get(pk_bytes.as_ref()) {
                    Some(v) => *v,
                    None => {
                        let vnode = self.vnode_for_key(pk_bytes.as_ref());
                        Self::lookup_prior_hash(
                            store.as_ref(),
                            operator_id,
                            table_ord,
                            &self.staged_keys,
                            vnode,
                            pk_bytes.as_ref(),
                            self.pending_overwrite,
                        )?
                    }
                };
                if weight == 1 {
                    if cur.is_some() {
                        return Ok(false);
                    }
                    sim.insert(pk_bytes.as_ref().to_vec(), Some(row_hash));
                } else {
                    if key_only_flag || cur != Some(row_hash) {
                        return Ok(false);
                    }
                    sim.insert(pk_bytes.as_ref().to_vec(), None);
                }
            }
        }
        Ok(true)
    }
}
