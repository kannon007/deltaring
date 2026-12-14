//! Fugue `65,536` `VNode` sub-millisecond 3-phase live state migration (`deltaring-ring`).
//!
//! Strictly synchronous, `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeMap;

use arrow_schema::SchemaRef;
use deltaring_core::{frame_flags, CoreError, FrameKind, DeltaBatch};
use deltaring_state::{snapshot_group_of, FrozenGroupSnapshot, StateStore, VNodeState, TOTAL_VNODES};

use crate::barriers::SchemaEvolutionAligner;
use crate::executor::DeterministicRingRuntime;

const _: () = assert!(TOTAL_VNODES == (u16::MAX as usize) + 1);

/// Deterministic O(1) routing table over all `65,536` virtual nodes (`VNode`s).
#[derive(Clone, Debug)]
pub struct VNodePartitionRouter {
    routes: Box<[u16; TOTAL_VNODES]>,
    route_epoch: u64,
}

impl VNodePartitionRouter {
    /// Assigns all `65,536` VNodes uniformly via `vnode_id % num_nodes`.
    pub fn uniform(num_nodes: u16) -> Result<Self, CoreError> {
        if num_nodes == 0 {
            return Err(CoreError::StateStore("VNodePartitionRouter requires num_nodes >= 1".into()));
        }
        let vec: Vec<u16> = (0..TOTAL_VNODES).map(|vid| (vid as u16) % num_nodes).collect();
        let routes = vec.into_boxed_slice().try_into().unwrap_or_else(|_| unreachable!());
        Ok(Self { routes, route_epoch: 0 })
    }

    /// Assigns all `65,536` VNodes to a single `node_id`.
    pub fn single_node(node_id: u16) -> Self {
        let routes = vec![node_id; TOTAL_VNODES].into_boxed_slice().try_into().unwrap_or_else(|_| unreachable!());
        Self { routes, route_epoch: 0 }
    }

    #[inline] pub fn node_of(&self, vnode_id: u16) -> u16 { self.routes[vnode_id as usize] }
    #[inline] pub fn route_epoch(&self) -> u64 { self.route_epoch }

    /// Atomically reassigns `vnode_id` to `target_node` and bumps `route_epoch`.
    pub fn reassign(&mut self, vnode_id: u16, target_node: u16) -> u64 {
        self.routes[vnode_id as usize] = target_node;
        self.route_epoch = self.route_epoch.saturating_add(1);
        self.route_epoch
    }

    /// Returns all `vnode_id`s currently assigned to `node_id` in ascending order.
    pub fn vnodes_for_node(&self, node_id: u16) -> Vec<u16> {
        self.routes.iter().enumerate().filter_map(|(vid, &n)| (n == node_id).then_some(vid as u16)).collect()
    }
}

/// Exported `Mode B` key-value entry scoped to `(vnode_id, slot_id)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModeBEntry {
    pub vnode_id: u16,
    pub slot_id: u16,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

/// Live frame captured during pre-copy paired with the exact `effective_watermark_ts` observed on source.
#[derive(Clone, Debug)]
pub struct TailFrame {
    pub frame: DeltaBatch,
    pub effective_watermark_ts: i64,
}

/// Phase-1 Fugue base state package transferred out-of-band from source to target.
#[derive(Clone, Debug)]
pub struct VNodeMigrationPackage {
    pub vnode_id: u16,
    pub target_node: u16,
    pub route_epoch: u64,
    pub source_watermark_ts: i64,
    pub source_schema: Option<(SchemaRef, u32)>,
    pub mode_a_parquet: Option<Vec<u8>>,
    pub mode_b_entries: Vec<ModeBEntry>,
}

/// Phase-2 Fugue sealed tail delta drained at the `FrameKind::VNodeMigration` barrier.
#[derive(Clone, Debug)]
pub struct VNodeTailDelta {
    pub vnode_id: u16,
    pub target_node: u16,
    pub route_epoch: u64,
    pub barrier_epoch_id: u64,
    pub barrier_watermark_ts: i64,
    pub entries: Vec<TailFrame>,
}

pub(crate) struct MigratingTail {
    pub target_node: u16,
    pub route_epoch: u64,
    pub entries: Vec<TailFrame>,
}

fn active_slot_count(rt: &DeterministicRingRuntime, vnode_id: u16) -> u16 {
    let shard_slots = rt.state_shards.shard(vnode_id).map_or(0, VNodeState::slot_count);
    u16::try_from(rt.operator_count().max(shard_slots).max(1)).unwrap_or(u16::MAX)
}

type ModeBMutation<'a> = (&'a [u8], Option<&'a [u8]>);

const FUGUE_SCAN_PAGE_ITEMS: usize = 256;
const FUGUE_SCAN_PAGE_BYTES: usize = 4 * 1024 * 1024;
const MAX_FUGUE_PRECOPY_MODE_B_BYTES: usize = 64 * 1024 * 1024;

fn tombstone_vnode_mode_b(store: &dyn StateStore, vnode_id: u16, slots: u16) -> Result<(), CoreError> {
    for slot_id in 0..slots {
        loop {
            let page = store.scan_prefix_page(
                vnode_id,
                slot_id,
                b"",
                None,
                FUGUE_SCAN_PAGE_ITEMS,
                FUGUE_SCAN_PAGE_BYTES,
            )?;
            if page.items.is_empty() {
                break;
            }
            let tombstones: Vec<ModeBMutation<'_>> =
                page.items.iter().map(|(k, _)| (k.as_slice(), None)).collect();
            store.write_batch(vnode_id, slot_id, &tombstones)?;
        }
    }
    Ok(())
}

impl DeterministicRingRuntime {
    pub(crate) fn record_migrating_tail(&mut self, frame: DeltaBatch) {
        let effective_watermark_ts = self.current_watermark_ts;
        match frame.envelope.kind {
            FrameKind::VNodeMigration | FrameKind::EpochBarrier => {}
            FrameKind::SchemaEvolution => {
                for tail in self.migrating_tails.values_mut() {
                    tail.entries.push(TailFrame { frame: frame.clone(), effective_watermark_ts });
                }
            }
            FrameKind::WatermarkHeartbeat if (frame.envelope.flags & frame_flags::BROADCAST_VNODE) != 0 => {
                for tail in self.migrating_tails.values_mut() {
                    tail.entries.push(TailFrame { frame: frame.clone(), effective_watermark_ts });
                }
            }
            FrameKind::WatermarkHeartbeat => {
                if let Some(tail) = self.migrating_tails.get_mut(&frame.envelope.vnode_id) {
                    tail.entries.push(TailFrame { frame, effective_watermark_ts });
                }
            }
            FrameKind::Data if frame.num_rows() > 0 => {
                if let Some(tail) = self.migrating_tails.get_mut(&frame.envelope.vnode_id) {
                    tail.entries.push(TailFrame { frame, effective_watermark_ts });
                }
            }
            FrameKind::Data => {}
        }
    }

    pub(crate) fn step_frame_vnode_catchup(
        &mut self,
        entry: &TailFrame,
        vnode_id: u16,
    ) -> Result<(), CoreError> {
        self.current_watermark_ts = self.current_watermark_ts.max(entry.effective_watermark_ts);
        match entry.frame.envelope.kind {
            FrameKind::VNodeMigration | FrameKind::EpochBarrier => Ok(()),
            FrameKind::SchemaEvolution => self.apply_schema_evolution(entry.frame.clone()),
            FrameKind::WatermarkHeartbeat => {
                let is_bcast = (entry.frame.envelope.flags & frame_flags::BROADCAST_VNODE) != 0;
                if is_bcast || entry.frame.envelope.vnode_id == vnode_id {
                    self.run_watermark_pipeline(vnode_id, entry.frame.envelope.epoch_id, self.current_watermark_ts)
                        .map(|_| ())
                } else {
                    Ok(())
                }
            }
            FrameKind::Data if entry.frame.envelope.vnode_id == vnode_id && entry.frame.num_rows() > 0 => {
                self.run_data_pipeline(entry.frame.clone(), false, false).map(|_| ())
            }
            FrameKind::Data => Ok(()),
        }
    }
}

/// Stateless coordinator implementing the 3-phase Fugue live `VNode` migration protocol.
#[derive(Default, Debug)]
pub struct FugueMigrationCoordinator;

impl FugueMigrationCoordinator {
    /// **Phase 1**: CoW-freezes `Mode A` (`O(num_pages)`) + exports `Mode B` keys for `vnode_id`,
    /// then registers a live tail delta buffer on `source_rt` so frames keep executing without pause.
    pub fn begin_precopy(
        source_rt: &mut DeterministicRingRuntime,
        vnode_id: u16,
        target_node: u16,
        route_epoch: u64,
    ) -> Result<VNodeMigrationPackage, CoreError> {
        source_rt.check_not_tainted()?;
        if source_rt.migrating_tails.contains_key(&vnode_id) {
            return Err(CoreError::StateStore(format!("vnode {vnode_id} is already in pre-copy migration")));
        }

        let mode_a_parquet = if let Some(shard) = source_rt.state_shards.shard(vnode_id) {
            let frozen = FrozenGroupSnapshot {
                group_idx: snapshot_group_of(vnode_id),
                epoch_id: 0,
                vnodes: vec![shard.freeze_vnode()],
            };
            Some(frozen.to_parquet_bytes()?)
        } else {
            None
        };

        let mut mode_b_entries = Vec::new();
        let mut mode_b_bytes = 0usize;
        if let Some(store) = source_rt.state_shards.mode_b() {
            for slot_id in 0..active_slot_count(source_rt, vnode_id) {
                let mut cursor: Option<Vec<u8>> = None;
                loop {
                    let page = store.scan_prefix_page(
                        vnode_id,
                        slot_id,
                        b"",
                        cursor.as_deref(),
                        FUGUE_SCAN_PAGE_ITEMS,
                        FUGUE_SCAN_PAGE_BYTES,
                    )?;
                    for (key, value) in page.items {
                        mode_b_bytes = mode_b_bytes.saturating_add(key.len()).saturating_add(value.len());
                        if mode_b_bytes > MAX_FUGUE_PRECOPY_MODE_B_BYTES {
                            return Err(CoreError::StateStore(format!(
                                "Fugue precopy Mode-B state for vnode {vnode_id} exceeds {MAX_FUGUE_PRECOPY_MODE_B_BYTES}B budget"
                            )));
                        }
                        mode_b_entries.push(ModeBEntry { vnode_id, slot_id, key, value });
                    }
                    cursor = page.next_cursor;
                    if cursor.is_none() {
                        break;
                    }
                }
            }
        }

        let source_watermark_ts = source_rt.watermark_ts();
        let source_schema = source_rt.schema_aligner.as_ref().map(|a| (a.active_schema().clone(), a.active_schema_ver()));
        source_rt.migrating_tails.insert(vnode_id, MigratingTail { target_node, route_epoch, entries: Vec::new() });

        Ok(VNodeMigrationPackage {
            vnode_id, target_node, route_epoch, source_watermark_ts, source_schema, mode_a_parquet, mode_b_entries,
        })
    }

    /// **Phase 2**: Processes `FrameKind::VNodeMigration` on `source_rt`, tombstones `vnode_id`'s
    /// `Mode B` keys inside a savepoint, and only on success atomically drains `VNodeTailDelta`,
    /// retires `Mode A` from `source_rt`, and flips `router.reassign(vnode_id, target_node)`.
    pub fn cutover_on_barrier(
        source_rt: &mut DeterministicRingRuntime,
        router: &mut VNodePartitionRouter,
        vnode_id: u16,
        target_node: u16,
        barrier_frame: DeltaBatch,
    ) -> Result<VNodeTailDelta, CoreError> {
        source_rt.check_not_tainted()?;
        if barrier_frame.envelope.kind != FrameKind::VNodeMigration {
            return Err(CoreError::StateStore(format!("cutover_on_barrier requires FrameKind::VNodeMigration, got {:?}", barrier_frame.envelope.kind)));
        }
        if barrier_frame.envelope.vnode_id != vnode_id {
            return Err(CoreError::StateStore(format!("cutover barrier vnode {} != migrating vnode {vnode_id}", barrier_frame.envelope.vnode_id)));
        }
        if router.node_of(vnode_id) == target_node {
            return Err(CoreError::StateStore(format!("cutover rejected: vnode {vnode_id} is already owned by target_node {target_node}")));
        }
        let Some(tail_ref) = source_rt.migrating_tails.get(&vnode_id) else {
            return Err(CoreError::StateStore(format!("vnode {vnode_id} is not registered for migration")));
        };
        if tail_ref.target_node != target_node {
            return Err(CoreError::StateStore(format!("cutover target_node mismatch for vnode {vnode_id}: expected {}, got {target_node}", tail_ref.target_node)));
        }

        let barrier_epoch_id = barrier_frame.envelope.epoch_id;
        let slots = active_slot_count(source_rt, vnode_id);
        let saved_wm = source_rt.watermark_ts();
        let cutover_res = source_rt.with_mode_b_savepoint(|rt| {
            rt.step_frame(barrier_frame)?;
            if let Some(store) = rt.state_shards.mode_b() { tombstone_vnode_mode_b(store.as_ref(), vnode_id, slots)?; }
            Ok(())
        });
        if let Err(err) = cutover_res {
            source_rt.current_watermark_ts = saved_wm;
            return Err(err);
        }

        let barrier_watermark_ts = source_rt.watermark_ts();
        let tail = source_rt.migrating_tails.remove(&vnode_id).unwrap_or_else(|| unreachable!());
        source_rt.state_shards.retire_vnode_group(vnode_id);
        router.reassign(vnode_id, target_node);

        Ok(VNodeTailDelta { vnode_id, target_node, route_epoch: tail.route_epoch, barrier_epoch_id, barrier_watermark_ts, entries: tail.entries })
    }

    /// **Phase 3**: Installs `package` (`Mode A` + `Mode B`) onto `target_rt` and synchronously
    /// replays `tail_delta` strictly for `vnode_id` without emitting duplicate sink/DLQ egress.
    /// Rolls back cleanly on error without tainting healthy sibling VNodes on `target_rt`.
    pub fn install_and_catchup(
        target_rt: &mut DeterministicRingRuntime,
        package: &VNodeMigrationPackage,
        tail_delta: &VNodeTailDelta,
    ) -> Result<(), CoreError> {
        target_rt.check_not_tainted()?;
        let vnode_id = package.vnode_id;
        if vnode_id != tail_delta.vnode_id || package.target_node != tail_delta.target_node || package.route_epoch != tail_delta.route_epoch {
            return Err(CoreError::StateStore(format!(
                "package ({vnode_id}, node {}, epoch {}) != tail_delta ({}, node {}, epoch {})",
                package.target_node, package.route_epoch, tail_delta.vnode_id, tail_delta.target_node, tail_delta.route_epoch
            )));
        }
        if target_rt.state_shards.shard(vnode_id).is_some() || target_rt.migrating_tails.contains_key(&vnode_id) {
            return Err(CoreError::StateStore(format!("target runtime already owns or migrates vnode {vnode_id}")));
        }
        if package.mode_b_entries.iter().any(|e| e.vnode_id != vnode_id) {
            return Err(CoreError::StateStore(format!("package Mode-B entry vnode mismatch for {vnode_id}")));
        }
        if !package.mode_b_entries.is_empty() && target_rt.state_shards.mode_b().is_none() {
            return Err(CoreError::StateStore("package has Mode-B entries but target has no Mode-B store".into()));
        }

        let decoded_mode_a = if let Some(ref bytes) = package.mode_a_parquet {
            let group = FrozenGroupSnapshot::from_parquet_bytes(bytes)?;
            if group.vnodes.len() != 1 || group.vnodes[0].vnode_id != vnode_id {
                return Err(CoreError::StateStore(format!(
                    "migration parquet expected single vnode {vnode_id}, got {} vnodes",
                    group.vnodes.len()
                )));
            }
            Some(VNodeState::from_frozen(&group.vnodes[0])?)
        } else {
            None
        };

        let catchup_aligner = match package.source_schema {
            Some((ref schema, ver)) => Some(SchemaEvolutionAligner::new(schema.clone(), ver)?),
            None => None,
        };
        let pkg_slots = package.mode_b_entries.iter().map(|e| e.slot_id.saturating_add(1)).max().unwrap_or(0);
        let dec_slots = decoded_mode_a.as_ref().map_or(0, |s| u16::try_from(s.slot_count()).unwrap_or(u16::MAX));
        let clean_slots = active_slot_count(target_rt, vnode_id).max(pkg_slots).max(dec_slots);
        let saved_wm = target_rt.watermark_ts();
        let saved_aligner = target_rt.schema_aligner.take();
        let saved_dirty = target_rt.state_shards.dirty_groups();

        let res = target_rt.with_mode_b_savepoint(|rt| {
            if let Some(store) = rt.state_shards.mode_b().cloned() {
                tombstone_vnode_mode_b(store.as_ref(), vnode_id, clean_slots)?;
                let mut by_slot: BTreeMap<u16, Vec<ModeBMutation<'_>>> = BTreeMap::new();
                for e in &package.mode_b_entries {
                    by_slot.entry(e.slot_id).or_default().push((e.key.as_slice(), Some(e.value.as_slice())));
                }
                for (slot_id, mutations) in by_slot { store.write_batch(vnode_id, slot_id, &mutations)?; }
            }
            if let Some(state) = decoded_mode_a { rt.state_shards.install_shard(vnode_id, state); }
            rt.current_watermark_ts = package.source_watermark_ts;
            rt.schema_aligner = catchup_aligner;
            for entry in &tail_delta.entries { rt.step_frame_vnode_catchup(entry, vnode_id)?; }
            Ok(())
        });

        match res {
            Ok(()) => {
                target_rt.state_shards.mark_group_dirty(vnode_id);
                let catchup_wm = target_rt.watermark_ts();
                target_rt.current_watermark_ts = saved_wm.max(catchup_wm).max(tail_delta.barrier_watermark_ts);
                let catchup_aligner = target_rt.schema_aligner.take();
                target_rt.schema_aligner = match (saved_aligner, catchup_aligner) {
                    (Some(s), Some(c)) if c.active_schema_ver() > s.active_schema_ver() => Some(c),
                    (Some(s), _) => Some(s),
                    (None, c) => c,
                };
                Ok(())
            }
            Err(err) => {
                target_rt.state_shards.remove_shard(vnode_id);
                target_rt.state_shards.set_dirty_groups(saved_dirty);
                target_rt.current_watermark_ts = saved_wm;
                target_rt.schema_aligner = saved_aligner;
                Err(err)
            }
        }
    }
}
