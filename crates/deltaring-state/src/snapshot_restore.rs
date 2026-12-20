use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryViewArray, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt16Array,
    UInt32Array,
};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltaring_core::CoreError;
use serde::{Deserialize, Serialize};

use crate::blob_column::{ByteArena, VNodeBlobColumn};
use crate::entity_index::VNodeEntityIndex;
use crate::free_list::OCCUPIED_WORDS_PER_PAGE;
use crate::key_entry::KeyEntry;
use crate::paged_column::VNodePagedColumn;
use crate::snapshot::{
    derive_child_slot_id, next_vnode_instance_id, snapshot_group_of, VNodeState, SNAPSHOT_GROUPS,
};
use crate::snapshot_parquet::{FrozenGroupSnapshot, FrozenVNodeSnapshot};

pub(crate) const PARQUET_HEADERS_META_KEY: &str = "deltaring.vnode_headers.v1";

/// Maximum entity `high_water_mark` permitted per VNode slot on snapshot restore (OOM guard).
pub(crate) const MAX_RESTORE_SLOT_HWM: u32 = 4 * 1024 * 1024;
/// Maximum cumulative `high_water_mark` across all slots inside one group Parquet snapshot.
pub(crate) const MAX_RESTORE_GROUP_HWM_SUM: u64 = 16 * 1024 * 1024;

pub(crate) struct FlatSlotRef<'a> {
    pub vnode_id: u16,
    pub operator_slot: u16,
    pub slot_path: String,
    pub prefix: String,
    pub snap: &'a FrozenVNodeSnapshot,
}

#[inline]
fn slot_prefix(path: &str) -> String {
    if path.is_empty() { String::new() } else { format!("__s{path}_") }
}

#[inline]
fn format_u16_stack(mut val: u16, buf: &mut [u8; 5]) -> &str {
    if val == 0 { return ""; }
    let mut pos = 5;
    while val > 0 {
        pos -= 1;
        buf[pos] = b'0' + (val % 10) as u8;
        val /= 10;
    }
    std::str::from_utf8(&buf[pos..5]).unwrap_or("")
}

pub(crate) fn collect_flat_slots<'a>(
    vnode_id: u16,
    operator_slot: u16,
    path: &str,
    snap: &'a FrozenVNodeSnapshot,
    out: &mut Vec<FlatSlotRef<'a>>,
) -> Result<(), CoreError> {
    out.push(FlatSlotRef { vnode_id, operator_slot, slot_path: path.to_string(), prefix: slot_prefix(path), snap });
    for (idx, child) in snap.extra_slots.iter().enumerate() {
        let child_one_based = idx + 1;
        let child_slot = derive_child_slot_id(operator_slot, child_one_based).ok_or_else(|| {
            CoreError::StateStore(format!(
                "vnode {vnode_id} nested slot_id overflow: parent_slot_id={operator_slot}, child_idx={child_one_based}"
            ))
        })?;
        let child_path = if path.is_empty() { child_one_based.to_string() } else { format!("{path}_{child_one_based}") };
        collect_flat_slots(vnode_id, child_slot, &child_path, child, out)?;
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct ParquetSlotHeaderV1 {
    vnode_id: u16,
    slot_path: String,
    high_water_mark: u32,
    f64_cols: Vec<String>,
    i64_cols: Vec<String>,
    blob_cols: Vec<String>,
    scalars_i64: BTreeMap<String, i64>,
    meta_blobs: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct ParquetGroupMetaV1 {
    group_idx: usize,
    epoch_id: u64,
    slots: Vec<ParquetSlotHeaderV1>,
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes { out.push(HEX[(b >> 4) as usize] as char); out.push(HEX[(b & 0x0F) as usize] as char); }
    out
}

fn decode_hex(hex: &str) -> Result<Vec<u8>, CoreError> {
    let raw = hex.as_bytes();
    if !raw.len().is_multiple_of(2) { return Err(CoreError::StateStore(format!("invalid hex length {}", raw.len()))); }
    let nibble = |b: u8| match b {
        b'0'..=b'9' => Ok(b - b'0'), b'a'..=b'f' => Ok(b - b'a' + 10), b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(CoreError::StateStore(format!("invalid hex byte 0x{b:02x}"))),
    };
    raw.as_chunks::<2>().0.iter().map(|p| Ok((nibble(p[0])? << 4) | nibble(p[1])?)).collect()
}

pub(crate) fn build_group_headers_meta(group: &FrozenGroupSnapshot, flat_slots: &[FlatSlotRef<'_>]) -> Result<String, CoreError> {
    let slots = flat_slots
        .iter()
        .map(|e| ParquetSlotHeaderV1 {
            vnode_id: e.vnode_id,
            slot_path: e.slot_path.clone(),
            high_water_mark: e.snap.high_water_mark,
            f64_cols: e.snap.f64_pages.keys().cloned().collect(),
            i64_cols: e.snap.i64_pages.keys().cloned().collect(),
            blob_cols: e.snap.blob_pages.keys().cloned().collect(),
            scalars_i64: e.snap.scalars_i64.clone(),
            meta_blobs: e.snap.meta_blobs.iter().map(|(k, v)| (k.clone(), encode_hex(v))).collect(),
        })
        .collect();
    serde_json::to_string(&ParquetGroupMetaV1 { group_idx: group.group_idx, epoch_id: group.epoch_id, slots })
        .map_err(|e| CoreError::StateStore(format!("serialize vnode headers meta failed: {e}")))
}

struct SlotBuilder {
    vnode_id: u16,
    slot_path: String,
    high_water_mark: u32,
    active_entities: u32,
    occupied_pages: Vec<Arc<[u64; OCCUPIED_WORDS_PER_PAGE]>>,
    key_col: VNodePagedColumn<KeyEntry>,
    key_arena: ByteArena,
    f64_cols: Vec<(String, String, VNodePagedColumn<f64>)>,
    i64_cols: Vec<(String, String, VNodePagedColumn<i64>)>,
    blob_cols: Vec<(String, String, VNodeBlobColumn)>,
    scalars_i64: BTreeMap<String, i64>,
    meta_blobs: BTreeMap<String, Arc<[u8]>>,
}

struct ResolvedSlotCols<'a> {
    f64_arrays: Vec<&'a Float64Array>,
    i64_arrays: Vec<&'a Int64Array>,
    blob_arrays: Vec<&'a BinaryViewArray>,
}

impl SlotBuilder {
    fn from_header(h: ParquetSlotHeaderV1) -> Result<Self, CoreError> {
        if h.high_water_mark > MAX_RESTORE_SLOT_HWM {
            return Err(CoreError::StateStore(format!(
                "vnode {} slot '{}' high_water_mark {} exceeds safe restore limit {}",
                h.vnode_id, h.slot_path, h.high_water_mark, MAX_RESTORE_SLOT_HWM
            )));
        }
        let prefix = slot_prefix(&h.slot_path);
        let meta_blobs = h
            .meta_blobs
            .into_iter()
            .map(|(k, v)| Ok((k, Arc::<[u8]>::from(decode_hex(&v)?))))
            .collect::<Result<BTreeMap<_, _>, CoreError>>()?;
        let mk = |raw: &str| if prefix.is_empty() { raw.to_string() } else { format!("{prefix}{raw}") };
        Ok(Self {
            vnode_id: h.vnode_id, slot_path: h.slot_path, high_water_mark: h.high_water_mark, active_entities: 0,
            occupied_pages: Vec::new(), key_col: VNodePagedColumn::new(), key_arena: ByteArena::new(),
            f64_cols: h.f64_cols.into_iter().map(|c| { let p = mk(&c); (c, p, VNodePagedColumn::new()) }).collect(),
            i64_cols: h.i64_cols.into_iter().map(|c| { let p = mk(&c); (c, p, VNodePagedColumn::new()) }).collect(),
            blob_cols: h.blob_cols.into_iter().map(|c| { let p = mk(&c); (c, p, VNodeBlobColumn::new()) }).collect(),
            scalars_i64: h.scalars_i64, meta_blobs,
        })
    }

    fn resolve_for_batch<'a>(&self, batch: &'a RecordBatch) -> Result<ResolvedSlotCols<'a>, CoreError> {
        let f64_arrays = self.f64_cols.iter().map(|(_, p, _)| require_col::<Float64Array>(batch, p)).collect::<Result<_, _>>()?;
        let i64_arrays = self.i64_cols.iter().map(|(_, p, _)| require_col::<Int64Array>(batch, p)).collect::<Result<_, _>>()?;
        let blob_arrays = self.blob_cols.iter().map(|(_, p, _)| require_col::<BinaryViewArray>(batch, p)).collect::<Result<_, _>>()?;
        Ok(ResolvedSlotCols { f64_arrays, i64_arrays, blob_arrays })
    }

    fn mark_occupied(&mut self, eid: u32) -> Result<(), CoreError> {
        if eid >= self.high_water_mark {
            return Err(CoreError::StateStore(format!("eid {eid} >= hwm {} in vnode {}", self.high_water_mark, self.vnode_id)));
        }
        let page_idx = (eid >> 12) as usize;
        while self.occupied_pages.len() <= page_idx {
            let arc_slice: Arc<[u64]> = vec![0u64; OCCUPIED_WORDS_PER_PAGE].into();
            self.occupied_pages.push(arc_slice.try_into().unwrap_or_else(|_| unreachable!()));
        }
        let word = &mut Arc::make_mut(&mut self.occupied_pages[page_idx])[((eid >> 6) & 63) as usize];
        let bit_mask = 1u64 << (eid & 63);
        if (*word & bit_mask) != 0 {
            return Err(CoreError::StateStore(format!("duplicate eid {eid} in vnode {}", self.vnode_id)));
        }
        *word |= bit_mask;
        self.active_entities += 1;
        Ok(())
    }

    fn into_frozen(self) -> FrozenVNodeSnapshot {
        let (arena_pages, oversized_blobs) = self.key_arena.snapshot_handles();
        FrozenVNodeSnapshot {
            vnode_id: self.vnode_id, high_water_mark: self.high_water_mark,
            active_entities: self.active_entities, occupied_pages: self.occupied_pages,
            key_pages: self.key_col.snapshot_handles(), arena_pages, oversized_blobs,
            f64_pages: self.f64_cols.into_iter().map(|(k, _, c)| (k, c.snapshot_handles())).collect(),
            i64_pages: self.i64_cols.into_iter().map(|(k, _, c)| (k, c.snapshot_handles())).collect(),
            blob_pages: self.blob_cols.into_iter().map(|(k, _, c)| (k, c.snapshot_handles())).collect(),
            scalars_i64: self.scalars_i64, meta_blobs: self.meta_blobs, extra_slots: Vec::new(),
        }
    }
}

fn require_col<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T, CoreError> {
    let col = batch.column_by_name(name).ok_or_else(|| CoreError::StateStore(format!("missing column '{name}'")))?;
    col.as_any().downcast_ref::<T>().ok_or_else(|| CoreError::StateStore(format!("unexpected type {:?} for '{name}'", col.data_type())))
}

fn ingest_batch(
    batch: &RecordBatch,
    builders: &mut [SlotBuilder],
    slot_lookup: &BTreeMap<u16, BTreeMap<String, usize>>,
) -> Result<(), CoreError> {
    let vnodes = require_col::<UInt16Array>(batch, "vnode_id")?;
    let eids = require_col::<UInt32Array>(batch, "entity_id")?;
    let keys = require_col::<BinaryViewArray>(batch, "entity_key")?;
    let slot_paths = batch.column_by_name("slot_path").map(|_| require_col::<StringViewArray>(batch, "slot_path")).transpose()?;
    let op_slots = batch.column_by_name("operator_slot").map(|_| require_col::<UInt16Array>(batch, "operator_slot")).transpose()?;

    let resolved: Vec<ResolvedSlotCols<'_>> =
        builders.iter().map(|b| b.resolve_for_batch(batch)).collect::<Result<_, _>>()?;

    let mut stack_buf = [0u8; 5];
    for r in 0..batch.num_rows() {
        let vid = vnodes.value(r);
        let path_str: &str = match (slot_paths, op_slots) {
            (Some(sp), _) => sp.value(r),
            (None, Some(os)) => format_u16_stack(os.value(r), &mut stack_buf),
            (None, None) => "",
        };
        let slot_idx = *slot_lookup
            .get(&vid)
            .and_then(|m| m.get(path_str))
            .ok_or_else(|| CoreError::StateStore(format!("undeclared slot ({vid}, '{path_str}')")))?;

        let eid = eids.value(r);
        let b = &mut builders[slot_idx];
        let cols = &resolved[slot_idx];
        b.mark_occupied(eid)?;
        let entry = if keys.is_null(r) { KeyEntry::null_key() } else { b.key_arena.alloc_entry(keys.value(r)) };
        b.key_col.write(eid, entry);
        for ((_, _, col), arr) in b.f64_cols.iter_mut().zip(&cols.f64_arrays) { col.write(eid, arr.value(r)); }
        for ((_, _, col), arr) in b.i64_cols.iter_mut().zip(&cols.i64_arrays) { col.write(eid, arr.value(r)); }
        for ((_, _, col), arr) in b.blob_cols.iter_mut().zip(&cols.blob_arrays) {
            if !arr.is_null(r) { col.write_bytes(eid, arr.value(r)); }
        }
    }
    Ok(())
}

fn assemble_slot_tree(path: &str, slots: &mut BTreeMap<String, FrozenVNodeSnapshot>) -> Result<FrozenVNodeSnapshot, CoreError> {
    let mut node = slots.remove(path).ok_or_else(|| CoreError::StateStore(format!("missing slot header '{path}'")))?;
    let mut child_idx = 1usize;
    loop {
        let child_path = if path.is_empty() { child_idx.to_string() } else { format!("{path}_{child_idx}") };
        if slots.contains_key(&child_path) {
            node.extra_slots.push(assemble_slot_tree(&child_path, slots)?);
            child_idx += 1;
        } else {
            break;
        }
    }
    Ok(node)
}

impl FrozenGroupSnapshot {
    /// Restores a [`FrozenGroupSnapshot`] losslessly from Zstd-compressed Apache Parquet bytes.
    pub fn from_parquet_bytes(bytes: &[u8]) -> Result<Self, CoreError> {
        let rb = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(bytes))
            .map_err(|e| CoreError::StateStore(format!("invalid snapshot parquet: {e}")))?;
        let meta_json = rb
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .and_then(|kvs| kvs.iter().find(|kv| kv.key == PARQUET_HEADERS_META_KEY).and_then(|kv| kv.value.as_deref()))
            .ok_or_else(|| CoreError::StateStore(format!("missing '{PARQUET_HEADERS_META_KEY}' metadata")))?;
        let meta: ParquetGroupMetaV1 = serde_json::from_str(meta_json)
            .map_err(|e| CoreError::StateStore(format!("corrupt vnode headers JSON: {e}")))?;
        if meta.group_idx >= SNAPSHOT_GROUPS {
            return Err(CoreError::StateStore(format!("invalid snapshot group_idx {}", meta.group_idx)));
        }

        let mut builders = Vec::with_capacity(meta.slots.len());
        let mut slot_lookup: BTreeMap<u16, BTreeMap<String, usize>> = BTreeMap::new();
        let mut total_hwm = 0u64;
        for h in meta.slots {
            if snapshot_group_of(h.vnode_id) != meta.group_idx {
                return Err(CoreError::StateStore(format!("vnode {} not in group {}", h.vnode_id, meta.group_idx)));
            }
            total_hwm = total_hwm.saturating_add(u64::from(h.high_water_mark));
            if total_hwm > MAX_RESTORE_GROUP_HWM_SUM {
                return Err(CoreError::StateStore(format!(
                    "snapshot group {} cumulative high_water_mark {total_hwm} exceeds limit {MAX_RESTORE_GROUP_HWM_SUM}",
                    meta.group_idx
                )));
            }
            let idx = builders.len();
            if slot_lookup.entry(h.vnode_id).or_default().insert(h.slot_path.clone(), idx).is_some() {
                return Err(CoreError::StateStore(format!("duplicate slot header (vnode={}, path='{}')", h.vnode_id, h.slot_path)));
            }
            builders.push(SlotBuilder::from_header(h)?);
        }

        for batch_res in rb.build().map_err(|e| CoreError::StateStore(format!("build reader failed: {e}")))? {
            let batch = batch_res?;
            if batch.num_rows() > 0 { ingest_batch(&batch, &mut builders, &slot_lookup)?; }
        }

        let mut by_vnode: BTreeMap<u16, BTreeMap<String, FrozenVNodeSnapshot>> = BTreeMap::new();
        for builder in builders {
            let (vid, path) = (builder.vnode_id, builder.slot_path.clone());
            by_vnode.entry(vid).or_default().insert(path, builder.into_frozen());
        }
        let vnodes = by_vnode.into_iter().map(|(vid, mut slot_map)| {
            let root = assemble_slot_tree("", &mut slot_map)?;
            if !slot_map.is_empty() {
                return Err(CoreError::StateStore(format!("non-contiguous extra_slots in vnode {vid}")));
            }
            Ok(root)
        }).collect::<Result<Vec<_>, CoreError>>()?;
        Ok(Self { group_idx: meta.group_idx, epoch_id: meta.epoch_id, vnodes })
    }
}

impl VNodeState {
    /// Restores a [`VNodeState`] losslessly from a [`FrozenVNodeSnapshot`].
    pub fn from_frozen(snap: &FrozenVNodeSnapshot) -> Result<Self, CoreError> {
        Self::from_frozen_with_slot(snap, 0)
    }

    fn from_frozen_with_slot(snap: &FrozenVNodeSnapshot, slot_id: u16) -> Result<Self, CoreError> {
        if snap.high_water_mark > MAX_RESTORE_SLOT_HWM {
            return Err(CoreError::StateStore(format!(
                "vnode {} slot {slot_id} high_water_mark {} exceeds safe restore limit {MAX_RESTORE_SLOT_HWM}",
                snap.vnode_id, snap.high_water_mark
            )));
        }
        let index = VNodeEntityIndex::from_frozen(
            snap.high_water_mark, snap.occupied_pages.clone(), snap.key_pages.clone(),
            snap.arena_pages.clone(), snap.oversized_blobs.clone(),
        )?;
        if index.active_entities() != snap.active_entities {
            return Err(CoreError::StateStore(format!(
                "vnode {} active_entities mismatch: header={}, bitmap={}",
                snap.vnode_id, snap.active_entities, index.active_entities()
            )));
        }
        let extra_slots = snap.extra_slots.iter().enumerate()
            .map(|(i, c)| {
                let child_slot = derive_child_slot_id(slot_id, i + 1).ok_or_else(|| {
                    CoreError::StateStore(format!(
                        "vnode {} nested slot_id overflow: parent_slot_id={slot_id}, child_idx={}",
                        snap.vnode_id, i + 1
                    ))
                })?;
                Self::from_frozen_with_slot(c, child_slot)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut state = Self {
            vnode_id: snap.vnode_id, slot_id, index, extra_slots, mode_b: None, mutation_gen: 0,
            instance_id: next_vnode_instance_id(),
            f64_cols: snap.f64_pages.iter().map(|(k, p)| (k.clone(), VNodePagedColumn::from_pages(p.clone()))).collect(),
            i64_cols: snap.i64_pages.iter().map(|(k, p)| (k.clone(), VNodePagedColumn::from_pages(p.clone()))).collect(),
            blob_cols: snap.blob_pages.iter().map(|(k, b)| (k.clone(), VNodeBlobColumn::from_frozen(b))).collect(),
            scalars_i64: snap.scalars_i64.clone(), meta_blobs: snap.meta_blobs.clone(),
        };
        state.sync_column_capacities();
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_frozen_and_parquet_reject_crafted_huge_high_water_mark_without_oom() {
        let crafted = FrozenVNodeSnapshot {
            vnode_id: 0,
            high_water_mark: u32::MAX,
            active_entities: 0,
            occupied_pages: Vec::new(),
            key_pages: Vec::new(),
            arena_pages: Vec::new(),
            oversized_blobs: Vec::new(),
            f64_pages: BTreeMap::new(),
            i64_pages: BTreeMap::new(),
            blob_pages: BTreeMap::new(),
            scalars_i64: BTreeMap::new(),
            meta_blobs: BTreeMap::new(),
            extra_slots: Vec::new(),
        };
        let err = VNodeState::from_frozen(&crafted).expect_err("u32::MAX hwm must be rejected");
        assert!(err.to_string().contains("high_water_mark"), "unexpected err: {err}");

        let group = FrozenGroupSnapshot {
            group_idx: 0,
            epoch_id: 1,
            vnodes: vec![crafted],
        };
        let pq = group.to_parquet_bytes().expect("serialize crafted header");
        let pq_err = FrozenGroupSnapshot::from_parquet_bytes(&pq)
            .expect_err("crafted parquet u32::MAX hwm must be rejected before allocation");
        assert!(pq_err.to_string().contains("high_water_mark"), "unexpected err: {pq_err}");
    }

    #[test]
    fn r2_p1_4_and_p1_5_state_tag_isolation_and_non_colliding_nested_slot_ids() {
        let mut root = VNodeState::new(9);
        assert_eq!(root.slot_id, 0);
        let tag_before = root.state_tag();
        let total_before = root.total_mutation_gen();

        // P1 #4: mutating child slot 1 MUST NOT invalidate root.state_tag(), while total_mutation_gen changes!
        {
            let s1 = root.slot_mut(1);
            assert_eq!(s1.slot_id, 1, "top-level slot 1 keeps wire-compatible slot_id=1");
            s1.set_scalar_i64("child_counter", 42);
            let s1_sub1 = s1.slot_mut(1);
            let s1_sub1_id = s1_sub1.slot_id;
            assert_ne!(s1_sub1_id, 1, "nested child of slot 1 must not collide with slot 1");
            assert_ne!(s1_sub1_id, 2, "nested child of slot 1 must not collide with top-level slot 2");
            s1_sub1.set_scalar_i64("nested_1_1", 101);
            let s1_sub2 = s1.slot_mut(2);
            assert_ne!(s1_sub2.slot_id, s1_sub1_id);
            assert_ne!(s1_sub2.slot_id, 2);
            s1_sub2.set_scalar_i64("nested_1_2", 102);
            let s1_sub1_deep = s1.slot_mut(1).slot_mut(1);
            s1_sub1_deep.set_scalar_i64("nested_1_1_1", 103);
        }
        assert_eq!(root.state_tag(), tag_before, "child mutations must NOT invalidate parent state_tag()");
        assert_ne!(root.total_mutation_gen(), total_before, "total_mutation_gen() must still reflect child mutations");

        {
            let s2 = root.slot_mut(2);
            assert_eq!(s2.slot_id, 2, "top-level slot 2 keeps wire-compatible slot_id=2");
            let s2_sub1 = s2.slot_mut(1);
            s2_sub1.set_scalar_i64("nested_2_1", 201);
        }

        let ids = [
            root.slot_id,
            root.slot(1).unwrap().slot_id,
            root.slot(1).unwrap().slot(1).unwrap().slot_id,
            root.slot(1).unwrap().slot(2).unwrap().slot_id,
            root.slot(1).unwrap().slot(1).unwrap().slot(1).unwrap().slot_id,
            root.slot(2).unwrap().slot_id,
            root.slot(2).unwrap().slot(1).unwrap().slot_id,
        ];
        let unique: std::collections::BTreeSet<u16> = ids.iter().copied().collect();
        assert_eq!(unique.len(), ids.len(), "all hierarchical slot_ids must be strictly unique: {ids:?}");

        // Roundtrip through Parquet and verify restored slot_ids match pre-freeze slot_ids identically.
        let group = FrozenGroupSnapshot {
            group_idx: snapshot_group_of(9),
            epoch_id: 3,
            vnodes: vec![root.freeze_vnode()],
        };
        let pq = group.to_parquet_bytes().expect("export nested slots");
        let restored_group = FrozenGroupSnapshot::from_parquet_bytes(&pq).expect("import nested slots");
        let restored = VNodeState::from_frozen(&restored_group.vnodes[0]).expect("restore nested slots");
        let restored_ids = [
            restored.slot_id,
            restored.slot(1).unwrap().slot_id,
            restored.slot(1).unwrap().slot(1).unwrap().slot_id,
            restored.slot(1).unwrap().slot(2).unwrap().slot_id,
            restored.slot(1).unwrap().slot(1).unwrap().slot(1).unwrap().slot_id,
            restored.slot(2).unwrap().slot_id,
            restored.slot(2).unwrap().slot(1).unwrap().slot_id,
        ];
        assert_eq!(restored_ids, ids, "restored slot_ids must match live slot_ids deterministically");

        // Overflowing child count (>= CHILD_SLOT_RADIX) rejected cleanly on restore.
        let empty_snap = || FrozenVNodeSnapshot {
            vnode_id: 9, high_water_mark: 0, active_entities: 0,
            occupied_pages: Vec::new(), key_pages: Vec::new(), arena_pages: Vec::new(),
            oversized_blobs: Vec::new(), f64_pages: BTreeMap::new(), i64_pages: BTreeMap::new(),
            blob_pages: BTreeMap::new(), scalars_i64: BTreeMap::new(), meta_blobs: BTreeMap::new(),
            extra_slots: Vec::new(),
        };
        let mut overflow = empty_snap();
        overflow.extra_slots = (0..64).map(|_| empty_snap()).collect();
        assert!(VNodeState::from_frozen(&overflow).is_err(), "slot_id overflow must return Err");
    }
}
