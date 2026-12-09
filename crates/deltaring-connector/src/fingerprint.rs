//! Homomorphic Per-VNode Rolling Content Fingerprint (`u64` mod `2^64` invertible hash).
//!
//! - [`FingerprintMode::StatelessFullImage`]: zero-state `acc.wrapping_add(h)` / `wrapping_sub(h)`.
//! - [`FingerprintMode::KeyTracked`]: stages `pk_bytes -> Option<u64>` mutations inside an epoch
//!   in-memory overlay (`staged_key_hashes`) and flushes to `StateStore` ONLY on [`Self::commit_epoch`],
//!   preventing crash-recovery tearing between `Fjall` and `manifest.json`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Date64Array, Decimal128Array, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, RecordBatch,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, SchemaRef, TimeUnit};
use deltaring_core::{
    deterministic_hash64, normalize_schema_to_views, normalize_to_views,
    split_valid_and_dlq_with_weights, DeltaBatch,
};
use deltaring_state::StateStore;

use crate::model::{extract_logical_type, ConnectorError, LogicalType};

fn canonicalize_decimal_str(raw: &str) -> String {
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

fn format_decimal128_canonical(val: i128, scale: i8) -> String {
    if val == 0 { return "0".into(); }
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

fn canonical_fingerprint_type(field: &Field) -> DataType {
    match field.data_type() {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Decimal128(_, _) => DataType::Utf8View,
        DataType::Float32 | DataType::Float64 => DataType::Float64,
        DataType::Date64 | DataType::Timestamp(_, _)
        | DataType::Time32(_) | DataType::Time64(_) => DataType::Int64,
        DataType::FixedSizeBinary(_) => DataType::BinaryView,
        other => other.clone(),
    }
}

fn canonicalize_hash_column(col: &ArrayRef, field: &Field) -> ArrayRef {
    let n = col.len();
    match col.data_type() {
        DataType::Int8 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<Int8Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
        DataType::Int16 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<Int16Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
        DataType::Int32 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<Int32Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
        DataType::Int64 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<Int64Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
        DataType::UInt8 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<UInt8Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
        DataType::UInt16 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<UInt16Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
        DataType::UInt32 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<UInt32Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
        DataType::UInt64 => Arc::new((0..n).map(|i| (!col.is_null(i)).then(|| col.as_any().downcast_ref::<UInt64Array>().unwrap().value(i).to_string())).collect::<StringViewArray>()),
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
        DataType::Date64 => {
            let arr = col.as_any().downcast_ref::<Date64Array>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i).saturating_mul(1_000))).collect::<Int64Array>())
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let arr = col.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i).saturating_mul(1_000_000))).collect::<Int64Array>())
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let arr = col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i).saturating_mul(1_000))).collect::<Int64Array>())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let arr = col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
            Arc::new(Int64Array::from_iter((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i)))))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let arr = col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i) / 1_000)).collect::<Int64Array>())
        }
        DataType::Time32(TimeUnit::Second) => {
            let arr = col.as_any().downcast_ref::<Time32SecondArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| i64::from(arr.value(i)) * 1_000_000)).collect::<Int64Array>())
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let arr = col.as_any().downcast_ref::<Time32MillisecondArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| i64::from(arr.value(i)) * 1_000)).collect::<Int64Array>())
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let arr = col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
            Arc::new(Int64Array::from_iter((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i)))))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let arr = col.as_any().downcast_ref::<Time64NanosecondArray>().unwrap();
            Arc::new((0..n).map(|i| (!arr.is_null(i)).then(|| arr.value(i) / 1_000)).collect::<Int64Array>())
        }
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

#[derive(Clone)]
pub enum FingerprintMode {
    StatelessFullImage,
    KeyTracked {
        store: Arc<dyn StateStore>,
        operator_id: u16,
    },
}

impl std::fmt::Debug for FingerprintMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StatelessFullImage => f.write_str("StatelessFullImage"),
            Self::KeyTracked { operator_id, .. } => {
                f.debug_struct("KeyTracked").field("operator_id", operator_id).finish()
            }
        }
    }
}

type StagedKeyMap = BTreeMap<(u16, Vec<u8>), Option<u64>>;

pub struct VNodeFingerprintTracker {
    vnode_count: u16,
    view_schema: SchemaRef,
    buckets: Vec<u64>,
    committed_buckets: Vec<u64>,
    pk_names: Vec<String>,
    pk_indices: Vec<usize>,
    pk_converter: RowConverter,
    full_converter: RowConverter,
    mode: FingerprintMode,
    staged_keys: StagedKeyMap,
}

impl VNodeFingerprintTracker {
    pub fn new(
        schema: &SchemaRef,
        pk_columns: &[String],
        vnode_count: u16,
        mode: FingerprintMode,
    ) -> Result<Self, ConnectorError> {
        if vnode_count == 0 {
            return Err(ConnectorError::InvalidInput("vnode_count must be >= 1".into()));
        }
        if matches!(mode, FingerprintMode::KeyTracked { .. }) && pk_columns.is_empty() {
            return Err(ConnectorError::InvalidInput(
                "FingerprintMode::KeyTracked requires non-empty pk_columns".into(),
            ));
        }
        let view_schema = normalize_schema_to_views(schema);
        let mut pk_indices = Vec::with_capacity(pk_columns.len());
        let mut pk_fields = Vec::with_capacity(pk_columns.len());
        for pk in pk_columns {
            let idx = view_schema.index_of(pk).map_err(|_| ConnectorError::InvalidInput(format!("missing pk column '{pk}'")))?;
            pk_indices.push(idx);
            pk_fields.push(SortField::new(canonical_fingerprint_type(view_schema.field(idx))));
        }
        let full_fields: Vec<SortField> =
            view_schema.fields().iter().map(|f| SortField::new(canonical_fingerprint_type(f))).collect();
        let n = usize::from(vnode_count);
        Ok(Self {
            vnode_count,
            view_schema,
            buckets: vec![0u64; n],
            committed_buckets: vec![0u64; n],
            pk_names: pk_columns.to_vec(),
            pk_indices,
            pk_converter: RowConverter::new(pk_fields)?,
            full_converter: RowConverter::new(full_fields)?,
            mode,
            staged_keys: BTreeMap::new(),
        })
    }

    pub fn buckets(&self) -> &[u64] { &self.buckets }

    pub fn restore_buckets(&mut self, saved: &[u64]) -> Result<(), ConnectorError> {
        if saved.len() != self.buckets.len() {
            return Err(ConnectorError::InvalidInput(format!(
                "fingerprint bucket count mismatch: expected {}, got {}", self.buckets.len(), saved.len()
            )));
        }
        self.buckets.copy_from_slice(saved);
        self.committed_buckets.copy_from_slice(saved);
        self.staged_keys.clear();
        Ok(())
    }

    /// Atomically flushes staged `KeyTracked` row hashes into `StateStore` and seals `committed_buckets`.
    pub fn commit_epoch(&mut self) -> Result<&[u64], ConnectorError> {
        if let FingerprintMode::KeyTracked { ref store, operator_id } = self.mode {
            for ((vnode, pk_bytes), val_opt) in std::mem::take(&mut self.staged_keys) {
                match val_opt {
                    Some(h) => store.write_batch(vnode, operator_id, &[(&pk_bytes, Some(&h.to_le_bytes()))])?,
                    None => store.write_batch(vnode, operator_id, &[(&pk_bytes, None)])?,
                }
            }
        } else {
            self.staged_keys.clear();
        }
        self.committed_buckets.copy_from_slice(&self.buckets);
        Ok(&self.committed_buckets)
    }

    pub fn abort_epoch(&mut self) {
        self.buckets.copy_from_slice(&self.committed_buckets);
        self.staged_keys.clear();
    }

    pub fn diff_drifted_vnodes(&self, other: &Self) -> Result<Vec<u16>, ConnectorError> {
        if self.buckets.len() != other.buckets.len() {
            return Err(ConnectorError::InvalidInput("mismatched vnode_count in diff".into()));
        }
        Ok(self.buckets.iter().zip(other.buckets.iter()).enumerate()
            .filter_map(|(i, (a, b))| (a != b).then_some(i as u16)).collect())
    }

    fn vnode_for_key(&self, key_bytes: &[u8]) -> u16 {
        (deterministic_hash64(key_bytes) % u64::from(self.vnode_count)) as u16
    }

    fn lookup_prior_hash(
        store: &dyn StateStore, operator_id: u16, staged: &StagedKeyMap, vnode: u16, pk_bytes: &[u8],
    ) -> Result<Option<u64>, ConnectorError> {
        if let Some(entry) = staged.get(&(vnode, pk_bytes.to_vec())) { return Ok(*entry); }
        if let Some(raw) = store.get(vnode, operator_id, pk_bytes)? {
            if let Ok(arr) = <[u8; 8]>::try_from(raw.as_slice()) { return Ok(Some(u64::from_le_bytes(arr))); }
        }
        Ok(None)
    }

    pub fn observe_zset_batch(&mut self, qbatch: &DeltaBatch) -> Result<(), ConnectorError> {
        let (clean, valid_weights, _dlq) =
            split_valid_and_dlq_with_weights(&qbatch.payload, qbatch.dlq_mask.as_ref(), qbatch.z_weights.as_ref())?;
        let rows = clean.num_rows();
        if rows == 0 { return Ok(()); }
        let norm_cols: Vec<ArrayRef> = clean.columns().iter().enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i))).collect();
        let full_rows = self.full_converter.convert_columns(&norm_cols)?;
        let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
        let pk_rows = (!pk_cols.is_empty()).then(|| self.pk_converter.convert_columns(&pk_cols)).transpose()?;

        for r in 0..rows {
            if !pk_cols.is_empty() && pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let weight = valid_weights.as_ref().map_or(1i32, |w| w[r]);
            if weight == 0 { continue; }
            let row_bytes = full_rows.row(r);
            let pk_row = pk_rows.as_ref().map(|p| p.row(r));
            let key_bytes = pk_row.as_ref().map_or(row_bytes.as_ref(), |pr| pr.as_ref());
            let vnode = usize::from(self.vnode_for_key(key_bytes));
            let mag = (i64::from(weight).unsigned_abs()).wrapping_mul(deterministic_hash64(row_bytes.as_ref()));
            self.buckets[vnode] = if weight > 0 { self.buckets[vnode].wrapping_add(mag) } else { self.buckets[vnode].wrapping_sub(mag) };
        }
        Ok(())
    }

    pub fn observe_keyed_upsert(&mut self, batch: &RecordBatch) -> Result<(), ConnectorError> {
        let FingerprintMode::KeyTracked { ref store, operator_id } = self.mode else {
            return Err(ConnectorError::InvalidInput("observe_keyed_upsert requires FingerprintMode::KeyTracked".into()));
        };
        if self.pk_indices.is_empty() {
            return Err(ConnectorError::InvalidInput("keyed upsert requires pk_columns".into()));
        }
        if batch.num_rows() == 0 { return Ok(()); }
        let view_batch = normalize_to_views(batch.clone())?;
        let norm_cols: Vec<ArrayRef> = view_batch.columns().iter().enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i))).collect();
        let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
        let pk_rows = self.pk_converter.convert_columns(&pk_cols)?;
        let full_rows = self.full_converter.convert_columns(&norm_cols)?;

        for r in 0..batch.num_rows() {
            if pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let pk_bytes = pk_rows.row(r);
            let vnode = self.vnode_for_key(pk_bytes.as_ref());
            let new_hash = deterministic_hash64(full_rows.row(r).as_ref());
            if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, &self.staged_keys, vnode, pk_bytes.as_ref())? {
                self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
            }
            self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_add(new_hash);
            self.staged_keys.insert((vnode, pk_bytes.as_ref().to_vec()), Some(new_hash));
        }
        Ok(())
    }

    pub fn observe_keyed_delete(&mut self, key_batch: &RecordBatch) -> Result<(), ConnectorError> {
        let FingerprintMode::KeyTracked { ref store, operator_id } = self.mode else {
            return Err(ConnectorError::InvalidInput("observe_keyed_delete requires FingerprintMode::KeyTracked".into()));
        };
        if self.pk_names.is_empty() {
            return Err(ConnectorError::InvalidInput("keyed delete requires pk_columns".into()));
        }
        if key_batch.num_rows() == 0 { return Ok(()); }
        let view_keys = normalize_to_views(key_batch.clone())?;
        let schema = view_keys.schema();
        let mut pk_cols: Vec<ArrayRef> = Vec::with_capacity(self.pk_names.len());
        for (k_i, pk) in self.pk_names.iter().enumerate() {
            let idx = schema.index_of(pk).map_err(|_| ConnectorError::InvalidInput(format!("delete batch missing pk '{pk}'")))?;
            pk_cols.push(canonicalize_hash_column(view_keys.column(idx), self.view_schema.field(self.pk_indices[k_i])));
        }
        let pk_rows = self.pk_converter.convert_columns(&pk_cols)?;
        for r in 0..key_batch.num_rows() {
            if pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let pk_bytes = pk_rows.row(r);
            let vnode = self.vnode_for_key(pk_bytes.as_ref());
            if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, &self.staged_keys, vnode, pk_bytes.as_ref())? {
                self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
                self.staged_keys.insert((vnode, pk_bytes.as_ref().to_vec()), None);
            }
        }
        Ok(())
    }
}
