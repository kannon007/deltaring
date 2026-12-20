//! Regression tests for audit findings #106 P0 #1 (unfrozen staggered group staging across
//! Data + BROADCAST_VNODE WatermarkHeartbeat), #106 P0 #2 (MirroredCheckpointFs + CheckpointCoordinator
//! lagging-mirror manifest withholding & FailClosed), #106 P1 #12b (bounded epoch file GC), and
//! #116 (`drain_aux_dlq_with_codes`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind,
    LazyDlqBuilder,
};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge,
};
use deltaring_state::{
    CheckpointFs, LocalCheckpointFs, MirrorErrorPolicy, MirroredCheckpointFs, ScopedTempDir,
    VNodeState,
};

fn val_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

/// Stateful operator mutating Mode-A on both `process` and `on_watermark`, and emitting typed DLQ
/// error codes (`ConstraintViolation` for negative values) to verify `drain_aux_dlq_with_codes`.
struct StatefulWmOp;

impl OperatorCartridge for StatefulWmOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "stateful_wm_op",
            read_columns: &["v"],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let col = batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().clone();
        let mut dlq = LazyDlqBuilder::new(col.len());
        let mut sum = state.get_scalar_i64("sum").unwrap_or(0);
        for r in 0..col.len() {
            if !batch.is_row_valid(r) {
                continue;
            }
            let v = col.value(r);
            if v < 0 {
                dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
            } else {
                sum += v;
            }
        }
        state.set_scalar_i64("sum", sum);
        let (mask_opt, mut entries) = dlq.finish();
        if let Some(mask) = mask_opt {
            if mask.count_set_bits() > 0 {
                batch.dlq_mask = deltaring_core::dlq::merge_dlq_masks(batch.dlq_mask.as_ref(), Some(&mask))?;
                batch.dlq_entries.append(&mut entries);
                batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
            }
        }
        Ok(batch)
    }

    fn on_watermark(
        &mut self,
        _ctx: &mut EvalContext,
        watermark_ts: i64,
        _vnode_id: u16,
        state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        let closed = state.get_scalar_i64("wm_closed_sum").unwrap_or(0);
        state.set_scalar_i64("wm_closed_sum", closed + watermark_ts);
        Ok(Vec::new())
    }
}

fn data_frame(vnode: u16, epoch: u64, wm: i64, vals: &[i64]) -> DeltaBatch {
    let rb = RecordBatch::try_new(val_schema(), vec![Arc::new(Int64Array::from(vals.to_vec()))]).unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, vnode, epoch, wm, 1, vals.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn barrier_frame(epoch: u64, wm: i64) -> DeltaBatch {
    DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, epoch, wm, 1),
        val_schema(),
    )
}

fn broadcast_wm_frame(epoch: u64, wm: i64) -> DeltaBatch {
    let mut env = FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 1, 1, 0, epoch, wm, 1);
    env.flags |= frame_flags::BROADCAST_VNODE;
    DeltaBatch::new_control(env, val_schema())
}

#[test]
fn p0_1_stage_epoch_preserves_unfrozen_data_and_broadcast_watermark_mutations_across_recovery() {
    let tmp = ScopedTempDir::new("p0_1_staged_unfrozen");
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(StatefulWmOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1);

    // Epoch 1: Write to vnode 5 (group 5) WITHOUT calling mark_group_dirty!
    // Rolling EpochBarrier(1) only freezes group 0 (empty).
    rt.step_frame(data_frame(5, 1, 100, &[10, 20])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();

    // Stage epoch 1, then ABORT before publish: unpersisted tracking MUST remain intact!
    let aborted = coord.stage_epoch(&mut rt, 1, b"e1".to_vec()).unwrap();
    coord.abort_staged_manifest(&aborted).unwrap();
    assert!(rt.state_shards.is_group_unpersisted(5));

    // Re-stage & publish epoch 1 -> group 5 MUST be frozen & persisted (NOT stamped as empty "").
    let s1 = coord.stage_epoch(&mut rt, 1, b"e1".to_vec()).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();
    assert!(!coord.manifest().groups[5].as_ref().unwrap().parquet_file.is_empty());

    // Epoch 2: Data arrives ONLY on vnode 0 (group 0); BROADCAST_VNODE WatermarkHeartbeat mutates
    // vnode 5 (group 5) even though group 5 received ZERO Data frames and no mark_group_dirty!
    // Rolling EpochBarrier(2) only freezes group 1 (empty).
    rt.step_frame(data_frame(0, 2, 200, &[7])).unwrap();
    rt.step_frame(broadcast_wm_frame(2, 250)).unwrap();
    rt.step_frame(barrier_frame(2, 250)).unwrap();

    assert_eq!(rt.state_shards.shard(5).unwrap().get_scalar_i64("wm_closed_sum"), Some(250));
    let s2 = coord.stage_epoch(&mut rt, 2, b"e2".to_vec()).unwrap();
    coord.publish_staged_epoch(&mut rt, s2).unwrap();

    // Crash & recover via reconcile_staged_on_startup (empty replay provider):
    let mut rt_rec = DeterministicRingRuntime::new(None, vec![Box::new(StatefulWmOp)], None);
    let mut coord_rec = CheckpointCoordinator::new(tmp.path(), 1);
    assert_eq!(coord_rec.reconcile_staged_on_startup(&mut rt_rec, 2).unwrap(), 2);
    assert_eq!(rt_rec.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(7));
    assert_eq!(rt_rec.state_shards.shard(0).unwrap().get_scalar_i64("wm_closed_sum"), Some(250));
    assert_eq!(rt_rec.state_shards.shard(5).unwrap().get_scalar_i64("sum"), Some(30));
    assert_eq!(
        rt_rec.state_shards.shard(5).unwrap().get_scalar_i64("wm_closed_sum"),
        Some(250),
        "BROADCAST_VNODE WatermarkHeartbeat mutation on unfrozen group 5 must survive recovery"
    );

    // Direct recover_and_catch_up also yields identical state without losing unfrozen mutations:
    let mut rt_direct = DeterministicRingRuntime::new(None, vec![Box::new(StatefulWmOp)], None);
    let mut coord_direct = CheckpointCoordinator::new(tmp.path(), 1);
    coord_direct.recover_and_catch_up(&mut rt_direct, |_, _| Ok(Vec::new())).unwrap();
    assert_eq!(rt_direct.state_shards.shard(5).unwrap().get_scalar_i64("sum"), Some(30));
    assert_eq!(rt_direct.state_shards.shard(5).unwrap().get_scalar_i64("wm_closed_sum"), Some(250));
}

#[derive(Debug, Default)]
struct MemToggleFs {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    fail_writes: AtomicBool,
}

impl CheckpointFs for MemToggleFs {
    fn exists(&self, rel_path: &str) -> io::Result<bool> {
        Ok(self.files.lock().unwrap().contains_key(rel_path))
    }
    fn read(&self, rel_path: &str) -> io::Result<Vec<u8>> {
        self.files
            .lock()
            .unwrap()
            .get(rel_path)
            .cloned()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, rel_path))
    }
    fn write_atomic(&self, rel_path: &str, bytes: &[u8]) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected write error"));
        }
        self.files.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected rename error"));
        }
        let mut g = self.files.lock().unwrap();
        let v = g.remove(from_rel).ok_or_else(|| io::Error::new(ErrorKind::NotFound, from_rel))?;
        g.insert(to_rel.to_string(), v);
        Ok(())
    }
    fn remove(&self, rel_path: &str) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected remove error"));
        }
        self.files.lock().unwrap().remove(rel_path);
        Ok(())
    }
    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        let g = self.files.lock().unwrap();
        let prefix = if rel_dir.is_empty() { String::new() } else { format!("{rel_dir}/") };
        let mut out: Vec<String> = g
            .keys()
            .filter_map(|k| k.strip_prefix(&prefix))
            .filter(|rest| !rest.contains('/'))
            .map(String::from)
            .collect();
        out.sort();
        Ok(out)
    }
}

#[test]
fn p0_2_coordinator_lagging_mirror_never_publishes_dangling_mirror_manifest() {
    let tmp = ScopedTempDir::new("p0_2_coord_lag");
    let primary = Arc::new(LocalCheckpointFs::new(tmp.path()));
    let mirror = Arc::new(MemToggleFs::default());
    let fs: Arc<dyn CheckpointFs> = Arc::new(MirroredCheckpointFs::new(
        Arc::clone(&primary) as Arc<dyn CheckpointFs>,
        Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
        MirrorErrorPolicy::Warn,
    ));
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(StatefulWmOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 7).with_checkpoint_fs(fs);

    // Epoch 1: healthy dual write.
    rt.step_frame(data_frame(0, 1, 100, &[10])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();
    let m1_mirror = mirror.read("manifest.json").unwrap();

    // Epoch 2: mirror fails during stage_epoch (data parquet missing on mirror -> lagging),
    // then mirror stays down across publish -> mirror manifest MUST stay at epoch 1 (no dangling ref!).
    mirror.fail_writes.store(true, Ordering::Release);
    rt.step_frame(data_frame(0, 2, 200, &[20])).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let s2 = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    coord.publish_staged_epoch(&mut rt, s2).unwrap();
    assert!(coord.mirror_stats().mirror_lagging);
    assert_eq!(mirror.read("manifest.json").unwrap(), m1_mirror);

    // Epoch 3: mirror recovers -> pre-publish catchup syncs data files FIRST, then publishes epoch 3!
    mirror.fail_writes.store(false, Ordering::Release);
    rt.step_frame(data_frame(0, 3, 300, &[30])).unwrap();
    rt.step_frame(barrier_frame(3, 300)).unwrap();
    let s3 = coord.stage_epoch(&mut rt, 3, vec![3]).unwrap();
    coord.publish_staged_epoch(&mut rt, s3).unwrap();
    assert!(!coord.mirror_stats().mirror_lagging);
    let ep3_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();
    assert!(mirror.exists(&ep3_group).unwrap());
    assert!(mirror.exists("manifest.json").unwrap());
}

#[test]
fn p1_12b_bounded_epoch_files_and_gc_prevent_unbounded_manifest_growth() {
    let tmp = ScopedTempDir::new("p1_12b_bounded_epoch_files");
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(StatefulWmOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(1)
        .with_max_retained_epoch_files(3);

    for ep in 1..=10u64 {
        // Include both valid (+ep) and dirty (-1 -> DLQ) rows in every epoch.
        rt.step_frame(data_frame(0, ep, (ep * 100) as i64, &[ep as i64, -1])).unwrap();
        rt.step_frame(barrier_frame(ep, (ep * 100) as i64)).unwrap();
        coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).unwrap();
    }

    assert_eq!(coord.manifest().committed_epoch_files.len(), 3);
    assert_eq!(coord.manifest().dlq_epoch_files.len(), 3);
    let committed_eps: Vec<u64> = coord.manifest().committed_epoch_files.iter().map(|e| e.epoch_id).collect();
    assert_eq!(committed_eps, vec![8, 9, 10]);

    // Old committed & dlq parquet files (epochs 1..=7) must be GC'd from disk!
    assert!(!tmp.join("committed/epoch_00000001.parquet").exists());
    assert!(!tmp.join("dlq/epoch_00000001.parquet").exists());
    assert!(tmp.join("committed/epoch_00000010.parquet").is_file());
    assert!(tmp.join("dlq/epoch_00000010.parquet").is_file());
    assert_eq!(coord.total_dlq_rows(&[]).unwrap(), 3);
}

#[test]
fn drain_aux_dlq_with_codes_preserves_exact_per_row_error_codes() {
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(StatefulWmOp)], None);
    let rb = RecordBatch::try_new(val_schema(), vec![Arc::new(Int64Array::from(vec![10, -5, 20, -9]))]).unwrap();
    let mut frame = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 4),
        rb,
        Some(BooleanBuffer::from(vec![false, false, true, false])),
        None,
    )
    .unwrap();
    frame.dlq_entries.push(deltaring_core::DlqEntry { row_offset: 2, code: DlqErrorCode::ParseError });

    rt.step_frame(frame).unwrap();
    let drained = rt.drain_aux_dlq_with_codes();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].0.num_rows(), 3);
    assert_eq!(
        drained[0].1,
        vec![
            DlqErrorCode::ConstraintViolation, // row 1 (-5)
            DlqErrorCode::ParseError,          // row 2 (pre-existing)
            DlqErrorCode::ConstraintViolation, // row 3 (-9)
        ]
    );
    assert!(rt.aux_dlq_batches().is_empty());
}
