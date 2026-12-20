//! Homomorphic Per-VNode Rolling Content Fingerprint (`u64` mod `2^64` invertible hash).
//!
//! - [`FingerprintMode::StatelessFullImage`]: zero-state `acc.wrapping_add(h)` / `wrapping_sub(h)`.
//! - [`FingerprintMode::KeyTracked`]: stages `pk_bytes -> Option<u64>` mutations inside an epoch
//!   in-memory overlay (`staged_keys`) and flushes per-vnode batches to `StateStore` ONLY on
//!   [`Self::commit_epoch`], preventing crash-recovery tearing between `Fjall` and `manifest.json`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use deltaring_core::{
    deterministic_hash64, normalize_schema_to_views, normalize_to_views,
    split_valid_and_dlq_with_weights, DeltaBatch,
};
use deltaring_state::StateStore;

use crate::fingerprint_canon::{canonical_fingerprint_type, canonicalize_hash_column};
use crate::model::ConnectorError;

pub const FINGERPRINT_OPERATOR_ID: u16 = 0xFF03;
pub const MAX_FINGERPRINT_BUCKETS: u32 = 65_536;

#[derive(Clone)]
pub enum FingerprintMode {
    StatelessFullImage,
    KeyTracked {
        store: Arc<dyn StateStore>,
        operator_id: u16,
    },
    KeyTrackedTable {
        store: Arc<dyn StateStore>,
        operator_id: u16,
        table_ord: u32,
    },
}

impl FingerprintMode {
    pub fn key_tracked_for_table(store: Arc<dyn StateStore>, table_ord: u32) -> Self {
        Self::KeyTrackedTable {
            store,
            operator_id: FINGERPRINT_OPERATOR_ID,
            table_ord,
        }
    }

    pub(crate) fn tracked_store(&self) -> Option<(&Arc<dyn StateStore>, u16, Option<u32>)> {
        match self {
            Self::StatelessFullImage => None,
            Self::KeyTracked { store, operator_id } => Some((store, *operator_id, None)),
            Self::KeyTrackedTable { store, operator_id, table_ord } => {
                Some((store, *operator_id, Some(*table_ord)))
            }
        }
    }
}

impl std::fmt::Debug for FingerprintMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StatelessFullImage => f.write_str("StatelessFullImage"),
            Self::KeyTracked { operator_id, .. } => f.debug_struct("KeyTracked").field("operator_id", operator_id).finish(),
            Self::KeyTrackedTable { operator_id, table_ord, .. } => f.debug_struct("KeyTrackedTable").field("operator_id", operator_id).field("table_ord", table_ord).finish(),
        }
    }
}

pub type StagedKeyDelta = Vec<(u16, Vec<u8>, Option<u64>)>;
type StagedKeyMap = BTreeMap<u16, BTreeMap<Vec<u8>, Option<u64>>>;

pub struct VNodeFingerprintTracker {
    vnode_count: u32,
    vnode_mask: Option<u64>,
    pub(crate) view_schema: SchemaRef,
    buckets: Vec<u64>,
    committed_buckets: Vec<u64>,
    pk_names: Vec<String>,
    pub(crate) pk_indices: Vec<usize>,
    pub(crate) pk_converter: RowConverter,
    pub(crate) full_converter: RowConverter,
    pub(crate) mode: FingerprintMode,
    pub(crate) staged_keys: StagedKeyMap,
    pub(crate) pending_overwrite: bool,
}

impl VNodeFingerprintTracker {
    pub fn new(
        schema: &SchemaRef,
        pk_columns: &[String],
        vnode_count: u16,
        mode: FingerprintMode,
    ) -> Result<Self, ConnectorError> {
        Self::with_bucket_count(schema, pk_columns, u32::from(vnode_count), mode)
    }

    pub fn with_bucket_count(
        schema: &SchemaRef,
        pk_columns: &[String],
        vnode_count: u32,
        mode: FingerprintMode,
    ) -> Result<Self, ConnectorError> {
        if vnode_count == 0 || vnode_count > MAX_FINGERPRINT_BUCKETS {
            return Err(ConnectorError::InvalidInput(format!(
                "vnode_count must be in 1..={MAX_FINGERPRINT_BUCKETS}, got {vnode_count}"
            )));
        }
        if mode.tracked_store().is_some() && pk_columns.is_empty() {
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
        let n = vnode_count as usize;
        let vnode_mask = vnode_count.is_power_of_two().then(|| u64::from(vnode_count - 1));
        Ok(Self {
            vnode_count,
            vnode_mask,
            view_schema,
            buckets: vec![0u64; n],
            committed_buckets: vec![0u64; n],
            pk_names: pk_columns.to_vec(),
            pk_indices,
            pk_converter: RowConverter::new(pk_fields)?,
            full_converter: RowConverter::new(full_fields)?,
            mode,
            staged_keys: BTreeMap::new(),
            pending_overwrite: false,
        })
    }

    pub fn vnode_count(&self) -> u32 { self.vnode_count }
    pub fn buckets(&self) -> &[u64] { &self.buckets }
    pub(crate) fn is_pending_overwrite(&self) -> bool { self.pending_overwrite }
    pub(crate) fn tracked_store(&self) -> Option<&Arc<dyn StateStore>> {
        self.mode.tracked_store().map(|(store, _, _)| store)
    }
    pub fn staged_delta(&self) -> StagedKeyDelta {
        let mut out = Vec::new();
        for (&vnode, keys) in &self.staged_keys {
            for (k, h) in keys {
                out.push((vnode, k.clone(), *h));
            }
        }
        out
    }

    pub fn restore_buckets(&mut self, saved: &[u64]) -> Result<(), ConnectorError> {
        if saved.len() != self.buckets.len() {
            return Err(ConnectorError::InvalidInput(format!(
                "fingerprint bucket count mismatch: expected {}, got {}", self.buckets.len(), saved.len()
            )));
        }
        self.buckets.copy_from_slice(saved);
        self.committed_buckets.copy_from_slice(saved);
        self.staged_keys.clear();
        self.pending_overwrite = false;
        Ok(())
    }

    pub(crate) fn begin_overwrite_epoch(&mut self) {
        self.buckets.fill(0);
        self.staged_keys.clear();
        self.pending_overwrite = true;
    }

    pub(crate) fn reset_buckets_and_staged(&mut self) {
        self.buckets.fill(0);
        self.committed_buckets.fill(0);
        self.staged_keys.clear();
        self.pending_overwrite = false;
    }

    /// Atomically flushes staged `KeyTracked` row hashes into `StateStore` (batched per vnode)
    /// and seals `committed_buckets`. Serializes `(write_batch, committed_epoch, commit_epoch,
    /// flush_durable)` per store instance so concurrent multi-table backfills never race.
    pub fn commit_epoch(&mut self) -> Result<&[u64], ConnectorError> {
        let was_overwrite = std::mem::take(&mut self.pending_overwrite);
        if let Some((store, operator_id, table_ord)) = self.mode.tracked_store() {
            let staged = std::mem::take(&mut self.staged_keys);
            if was_overwrite {
                if let Some(ord) = table_ord {
                    let _ = crate::runner::purge_table_fingerprint_keys(store.as_ref(), ord, self.vnode_count)?;
                }
            }
            if staged.values().any(|entries| !entries.is_empty()) {
                let store = Arc::clone(store);
                with_store_commit_lock(store.as_ref(), || -> Result<(), ConnectorError> {
                    for (vnode, entries) in staged {
                        if entries.is_empty() { continue; }
                        let encoded: Vec<(Vec<u8>, Option<[u8; 8]>)> = entries
                            .into_iter()
                            .map(|(pk_bytes, val_opt)| (encode_tracked_key(table_ord, &pk_bytes), val_opt.map(u64::to_le_bytes)))
                            .collect();
                        let batch_refs: Vec<(&[u8], Option<&[u8]>)> = encoded
                            .iter()
                            .map(|(k, v)| (k.as_slice(), v.as_ref().map(|b| b.as_slice())))
                            .collect();
                        store.write_batch(vnode, operator_id, &batch_refs)?;
                    }
                    if table_ord.is_some() {
                        let next_ep = store.committed_epoch()?.saturating_add(1);
                        store.commit_epoch(next_ep)?;
                        store.flush_durable()?;
                    }
                    Ok(())
                })?;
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
        self.pending_overwrite = false;
    }

    pub fn diff_drifted_vnodes(&self, other: &Self) -> Result<Vec<u16>, ConnectorError> {
        if self.buckets.len() != other.buckets.len() {
            return Err(ConnectorError::InvalidInput("mismatched vnode_count in diff".into()));
        }
        Ok(self.buckets.iter().zip(other.buckets.iter()).enumerate()
            .filter_map(|(i, (a, b))| (a != b).then_some(i as u16)).collect())
    }

    #[inline]
    fn vnode_from_hash(&self, hash: u64) -> u16 {
        match self.vnode_mask {
            Some(mask) => (hash & mask) as u16,
            None => (hash % u64::from(self.vnode_count)) as u16,
        }
    }

    #[inline]
    pub fn vnode_for_key(&self, key_bytes: &[u8]) -> u16 {
        self.vnode_from_hash(deterministic_hash64(key_bytes))
    }

    pub(crate) fn lookup_prior_hash(
        store: &dyn StateStore, operator_id: u16, table_ord: Option<u32>, staged: &StagedKeyMap, vnode: u16, pk_bytes: &[u8], skip_store: bool,
    ) -> Result<Option<u64>, ConnectorError> {
        if let Some(entry) = staged.get(&vnode).and_then(|m| m.get(pk_bytes)) {
            return Ok(*entry);
        }
        if skip_store { return Ok(None); }
        let phys = encode_tracked_key(table_ord, pk_bytes);
        if let Some(raw) = store.get(vnode, operator_id, &phys)? {
            if let Ok(arr) = <[u8; 8]>::try_from(raw.as_slice()) { return Ok(Some(u64::from_le_bytes(arr))); }
        }
        Ok(None)
    }

    pub fn observe_zset_batch(&mut self, qbatch: &DeltaBatch) -> Result<(), ConnectorError> {
        let (clean, valid_weights, _dlq) =
            split_valid_and_dlq_with_weights(&qbatch.payload, qbatch.dlq_mask.as_ref(), qbatch.z_weights.as_ref())?;
        if clean.columns().len() != self.view_schema.fields().len() {
            return Err(ConnectorError::InvalidInput(format!(
                "fingerprint batch column count {} != tracker schema column count {}",
                clean.columns().len(),
                self.view_schema.fields().len()
            )));
        }
        let rows = clean.num_rows();
        if rows == 0 { return Ok(()); }
        let clean = normalize_to_views(clean)?;
        let norm_cols: Vec<ArrayRef> = clean.columns().iter().enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i))).collect();
        let full_rows = self.full_converter.convert_columns(&norm_cols)?;
        let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
        let has_pk_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
        let pk_rows = (!pk_cols.is_empty()).then(|| self.pk_converter.convert_columns(&pk_cols)).transpose()?;
        let weights_slice = valid_weights.as_deref();

        for r in 0..rows {
            if has_pk_nulls && pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let weight = weights_slice.map_or(1i32, |w| w[r]);
            if weight == 0 { continue; }
            let row_hash = deterministic_hash64(full_rows.row(r).as_ref());
            let key_hash = match pk_rows {
                Some(ref pr) => deterministic_hash64(pr.row(r).as_ref()),
                None => row_hash,
            };
            let vnode = usize::from(self.vnode_from_hash(key_hash));
            let mag = i64::from(weight).unsigned_abs().wrapping_mul(row_hash);
            self.buckets[vnode] = if weight > 0 { self.buckets[vnode].wrapping_add(mag) } else { self.buckets[vnode].wrapping_sub(mag) };
        }
        Ok(())
    }

    pub fn observe_keyed_upsert(&mut self, batch: &RecordBatch) -> Result<(), ConnectorError> {
        let Some((store, operator_id, table_ord)) = self.mode.tracked_store() else {
            return Err(ConnectorError::InvalidInput("observe_keyed_upsert requires FingerprintMode::KeyTracked".into()));
        };
        let store = Arc::clone(store);
        if self.pk_indices.is_empty() {
            return Err(ConnectorError::InvalidInput("keyed upsert requires pk_columns".into()));
        }
        if batch.columns().len() != self.view_schema.fields().len() {
            return Err(ConnectorError::InvalidInput(format!(
                "fingerprint keyed upsert column count {} != tracker schema column count {}",
                batch.columns().len(),
                self.view_schema.fields().len()
            )));
        }
        if batch.num_rows() == 0 { return Ok(()); }
        let view_batch = normalize_to_views(batch.clone())?;
        let norm_cols: Vec<ArrayRef> = view_batch.columns().iter().enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i))).collect();
        let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
        let has_pk_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
        let pk_rows = self.pk_converter.convert_columns(&pk_cols)?;
        let full_rows = self.full_converter.convert_columns(&norm_cols)?;

        for r in 0..batch.num_rows() {
            if has_pk_nulls && pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let pk_bytes = pk_rows.row(r);
            let vnode = self.vnode_for_key(pk_bytes.as_ref());
            let new_hash = deterministic_hash64(full_rows.row(r).as_ref());
            if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, table_ord, &self.staged_keys, vnode, pk_bytes.as_ref(), self.pending_overwrite)? {
                self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
            }
            self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_add(new_hash);
            self.staged_keys.entry(vnode).or_default().insert(pk_bytes.as_ref().to_vec(), Some(new_hash));
        }
        Ok(())
    }

    pub fn observe_keyed_delete(&mut self, key_batch: &RecordBatch) -> Result<(), ConnectorError> {
        let Some((store, operator_id, table_ord)) = self.mode.tracked_store() else {
            return Err(ConnectorError::InvalidInput("observe_keyed_delete requires FingerprintMode::KeyTracked".into()));
        };
        let store = Arc::clone(store);
        if self.pk_names.is_empty() {
            return Err(ConnectorError::InvalidInput("keyed delete requires pk_columns".into()));
        }
        if key_batch.num_rows() == 0 { return Ok(()); }
        let view_keys = normalize_to_views(key_batch.clone())?;
        let schema = view_keys.schema();
        let mut pk_cols: Vec<ArrayRef> = Vec::with_capacity(self.pk_names.len());
        for (k_i, pk) in self.pk_names.iter().enumerate() {
            let idx = schema.index_of(pk).ok().or_else(|| {
                schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(pk))
            }).ok_or_else(|| ConnectorError::InvalidInput(format!("delete batch missing pk '{pk}'")))?;
            pk_cols.push(canonicalize_hash_column(view_keys.column(idx), self.view_schema.field(self.pk_indices[k_i])));
        }
        let has_pk_nulls = pk_cols.iter().any(|c| c.null_count() > 0);
        let pk_rows = self.pk_converter.convert_columns(&pk_cols)?;
        for r in 0..key_batch.num_rows() {
            if has_pk_nulls && pk_cols.iter().any(|c| c.is_null(r)) { continue; }
            let pk_bytes = pk_rows.row(r);
            let vnode = self.vnode_for_key(pk_bytes.as_ref());
            if let Some(old_hash) = Self::lookup_prior_hash(store.as_ref(), operator_id, table_ord, &self.staged_keys, vnode, pk_bytes.as_ref(), self.pending_overwrite)? {
                self.buckets[usize::from(vnode)] = self.buckets[usize::from(vnode)].wrapping_sub(old_hash);
                self.staged_keys.entry(vnode).or_default().insert(pk_bytes.as_ref().to_vec(), None);
            }
        }
        Ok(())
    }
}

pub(crate) fn encode_tracked_key(table_ord: Option<u32>, pk_bytes: &[u8]) -> Vec<u8> {
    match table_ord {
        Some(ord) => {
            let mut k = Vec::with_capacity(4 + pk_bytes.len());
            k.extend_from_slice(&ord.to_be_bytes());
            k.extend_from_slice(pk_bytes);
            k
        }
        None => pk_bytes.to_vec(),
    }
}

/// Serializes `(write_batch, committed_epoch, commit_epoch, flush_durable)` per concrete
/// [`StateStore`] allocation so concurrent multi-table fingerprint commits never race.
pub(crate) fn with_store_commit_lock<T>(store: &dyn StateStore, f: impl FnOnce() -> T) -> T {
    static STRIPES: OnceLock<[Mutex<()>; 64]> = OnceLock::new();
    let stripes = STRIPES.get_or_init(|| std::array::from_fn(|_| Mutex::new(())));
    let addr = std::ptr::from_ref(store).cast::<()>() as usize;
    let idx = (addr.wrapping_shr(4) ^ addr.wrapping_shr(10)) & 63;
    let _guard = stripes[idx].lock().unwrap_or_else(|p| p.into_inner());
    f()
}
