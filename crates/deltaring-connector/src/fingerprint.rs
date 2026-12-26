//! Homomorphic Per-VNode Rolling Content Fingerprint (`u64` mod `2^64` invertible hash).
//!
//! - [`FingerprintMode::StatelessFullImage`]: zero-state `acc.wrapping_add(h)` / `wrapping_sub(h)`.
//! - [`FingerprintMode::KeyTracked`]: stages `pk_bytes -> Option<u64>` mutations inside an epoch
//!   in-memory overlay (`staged_keys`) and flushes per-vnode batches to `StateStore` ONLY on
//!   [`Self::commit_epoch`], preventing crash-recovery tearing between `Fjall` and `manifest.json`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, OnceLock};

use arrow_row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use deltaring_core::{deterministic_hash64, normalize_schema_to_views};
use deltaring_state::StateStore;

use crate::fingerprint_canon::canonical_fingerprint_type;
use crate::model::ConnectorError;

pub const FINGERPRINT_OPERATOR_ID: u16 = 0xFF03;
pub const MAX_FINGERPRINT_BUCKETS: u32 = 65_536;
const DIRTY_VNODE_TRACK_CAP: usize = 4096;

#[derive(Clone)]
pub enum FingerprintMode {
    StatelessFullImage,
    KeyTracked { store: Arc<dyn StateStore>, operator_id: u16 },
    KeyTrackedTable { store: Arc<dyn StateStore>, operator_id: u16, table_ord: u32 },
}

impl FingerprintMode {
    pub fn key_tracked_for_table(store: Arc<dyn StateStore>, table_ord: u32) -> Self {
        Self::KeyTrackedTable { store, operator_id: FINGERPRINT_OPERATOR_ID, table_ord }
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
    pub(crate) buckets: Vec<u64>,
    committed_buckets: Vec<u64>,
    dirty_vnodes: Vec<u16>,
    dirty_overflow: bool,
    pub(crate) pk_names: Vec<String>,
    pub(crate) pk_indices: Vec<usize>,
    pub(crate) pk_converter: RowConverter,
    pub(crate) full_converter: RowConverter,
    pub(crate) mode: FingerprintMode,
    pub(crate) staged_keys: StagedKeyMap,
    pub(crate) pending_overwrite: bool,
}

impl VNodeFingerprintTracker {
    pub fn new(
        schema: &SchemaRef, pk_columns: &[String], vnode_count: u16, mode: FingerprintMode,
    ) -> Result<Self, ConnectorError> {
        Self::with_bucket_count(schema, pk_columns, u32::from(vnode_count), mode)
    }

    pub fn with_bucket_count(
        schema: &SchemaRef, pk_columns: &[String], vnode_count: u32, mode: FingerprintMode,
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
            vnode_count, vnode_mask, view_schema,
            buckets: vec![0u64; n], committed_buckets: vec![0u64; n],
            dirty_vnodes: Vec::new(), dirty_overflow: false,
            pk_names: pk_columns.to_vec(), pk_indices,
            pk_converter: RowConverter::new(pk_fields)?,
            full_converter: RowConverter::new(full_fields)?,
            mode, staged_keys: BTreeMap::new(), pending_overwrite: false,
        })
    }

    pub fn vnode_count(&self) -> u32 { self.vnode_count }
    pub fn buckets(&self) -> &[u64] { &self.buckets }
    pub(crate) fn is_pending_overwrite(&self) -> bool { self.pending_overwrite }
    pub(crate) fn tracked_store(&self) -> Option<&Arc<dyn StateStore>> {
        self.mode.tracked_store().map(|(store, _, _)| store)
    }

    #[inline]
    pub(crate) fn mark_dirty_vnode(&mut self, vnode: u16) {
        if !self.dirty_overflow {
            if self.dirty_vnodes.len() < DIRTY_VNODE_TRACK_CAP {
                self.dirty_vnodes.push(vnode);
            } else {
                self.dirty_overflow = true;
                self.dirty_vnodes.clear();
            }
        }
    }

    /// Returns `(vnode_idx, new_val)` pairs modified during the current uncommitted epoch,
    /// or `None` when the epoch is an overwrite or exceeded the sparse dirty-tracking budget.
    pub(crate) fn collect_modified_buckets(&self) -> Option<Vec<(u32, u64)>> {
        if self.pending_overwrite || self.dirty_overflow {
            return None;
        }
        let mut uniq = self.dirty_vnodes.clone();
        uniq.sort_unstable();
        uniq.dedup();
        let mut out = Vec::with_capacity(uniq.len());
        for v in uniq {
            let idx = usize::from(v);
            if self.buckets[idx] != self.committed_buckets[idx] {
                out.push((u32::from(v), self.buckets[idx]));
            }
        }
        Some(out)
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
        self.dirty_vnodes.clear();
        self.dirty_overflow = false;
        self.staged_keys.clear();
        self.pending_overwrite = false;
        Ok(())
    }

    pub(crate) fn begin_overwrite_epoch(&mut self) {
        self.buckets.fill(0);
        self.dirty_vnodes.clear();
        self.dirty_overflow = true;
        self.staged_keys.clear();
        self.pending_overwrite = true;
    }

    pub(crate) fn reset_buckets_and_staged(&mut self) {
        self.buckets.fill(0);
        self.committed_buckets.fill(0);
        self.dirty_vnodes.clear();
        self.dirty_overflow = false;
        self.staged_keys.clear();
        self.pending_overwrite = false;
    }

    /// Atomically flushes staged `KeyTracked` row hashes into `StateStore` (batched per vnode)
    /// and seals `committed_buckets` ONLY after durable persistence succeeds.
    pub fn commit_epoch(&mut self) -> Result<&[u64], ConnectorError> {
        let was_overwrite = self.pending_overwrite;
        let has_staged = self.staged_keys.values().any(|entries| !entries.is_empty());
        if let Some((store, operator_id, table_ord)) = self.mode.tracked_store() {
            if (was_overwrite && table_ord.is_some()) || has_staged {
                let store = Arc::clone(store);
                let vnode_count = self.vnode_count;
                let staged_ref = &self.staged_keys;
                with_store_commit_lock(store.as_ref(), || -> Result<(), ConnectorError> {
                    let res: Result<(), ConnectorError> = (|| {
                        let mut wrote = false;
                        if was_overwrite {
                            if let Some(ord) = table_ord {
                                let prefix = ord.to_be_bytes();
                                let limit = vnode_count.clamp(1, MAX_FINGERPRINT_BUCKETS);
                                for v in 0..limit {
                                    let vnode = v as u16;
                                    let mut cursor: Option<Vec<u8>> = None;
                                    let mut keys = Vec::new();
                                    loop {
                                        let page = store.scan_prefix_page(
                                            vnode, operator_id, &prefix, cursor.as_deref(), 1024, 4 * 1024 * 1024,
                                        )?;
                                        for (phys_k, _) in page.items { keys.push(phys_k); }
                                        cursor = page.next_cursor;
                                        if cursor.is_none() { break; }
                                    }
                                    for chunk in keys.chunks(1024) {
                                        let del: Vec<(&[u8], Option<&[u8]>)> =
                                            chunk.iter().map(|k| (k.as_slice(), None)).collect();
                                        store.write_batch(vnode, operator_id, &del)?;
                                        wrote = true;
                                    }
                                }
                            }
                        }
                        for (&vnode, entries) in staged_ref {
                            if entries.is_empty() { continue; }
                            let encoded: Vec<(Vec<u8>, Option<[u8; 8]>)> = entries
                                .iter()
                                .map(|(pk_bytes, val_opt)| (encode_tracked_key(table_ord, pk_bytes), val_opt.map(u64::to_le_bytes)))
                                .collect();
                            let batch_refs: Vec<(&[u8], Option<&[u8]>)> = encoded
                                .iter()
                                .map(|(k, v)| (k.as_slice(), v.as_ref().map(|b| b.as_slice())))
                                .collect();
                            store.write_batch(vnode, operator_id, &batch_refs)?;
                            wrote = true;
                        }
                        if wrote && table_ord.is_some() {
                            let next_ep = store.committed_epoch()?.saturating_add(1);
                            store.commit_epoch(next_ep)?;
                            store.flush_durable()?;
                        }
                        Ok(())
                    })();
                    if res.is_err() {
                        let _ = store.rollback_uncommitted();
                    }
                    res
                })?;
            }
        }
        self.pending_overwrite = false;
        self.staged_keys.clear();
        if self.dirty_overflow || was_overwrite {
            self.committed_buckets.copy_from_slice(&self.buckets);
        } else {
            for &v in &self.dirty_vnodes {
                let idx = usize::from(v);
                self.committed_buckets[idx] = self.buckets[idx];
            }
        }
        self.dirty_vnodes.clear();
        self.dirty_overflow = false;
        Ok(&self.committed_buckets)
    }

    pub fn abort_epoch(&mut self) {
        if self.dirty_overflow || self.pending_overwrite {
            self.buckets.copy_from_slice(&self.committed_buckets);
        } else {
            for &v in &self.dirty_vnodes {
                let idx = usize::from(v);
                self.buckets[idx] = self.committed_buckets[idx];
            }
        }
        self.dirty_vnodes.clear();
        self.dirty_overflow = false;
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
    pub(crate) fn vnode_from_hash(&self, hash: u64) -> u16 {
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
