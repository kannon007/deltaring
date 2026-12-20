//! Round-2 audit regressions for `deltaring-ring` (#221 P0 #1):
//! - (A) Transient mirror error during `stage_epoch(2)` + mirror recovery before `manifest_staged_e2.json`
//!   + crash before `publish_staged_epoch(2)` + restart `reconcile_staged_on_startup(&mut rt, 2)`
//!     must NEVER produce a dangling mirror `manifest.json` referencing missing mirror parquet files!
//! - (A2) Even when a pre-existing dangling `manifest_staged_e2.json` exists on mirror while a pinned
//!   group parquet is missing on mirror, `reconcile_staged_on_startup` either repairs the missing
//!   mirror file BEFORE renaming (when mirror is healthy) OR withholds mirror promotion (when mirror
//!   write fails under `Warn`).
//! - (B) Full primary wipe + `reconcile_staged_on_startup` repairs `manifest.json` AND sets
//!   `mirror_gc_pending = true` so mirror-only stray `manifest_staged_e*.json` are discovered and removed.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch, FrameEnvelope, FrameKind};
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

struct SumOp;

impl OperatorCartridge for SumOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "sum_op",
            read_columns: &["v"],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let col = batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let mut sum = state.get_scalar_i64("sum").unwrap_or(0);
        for r in 0..col.len() {
            sum += col.value(r);
        }
        state.set_scalar_i64("sum", sum);
        Ok(batch)
    }
}

fn data_frame(vnode: u16, epoch: u64, wm: i64, val: i64) -> DeltaBatch {
    let rb = RecordBatch::try_new(val_schema(), vec![Arc::new(Int64Array::from(vec![val]))]).unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, vnode, epoch, wm, 1, 1), rb, None, None).unwrap()
}

fn barrier_frame(epoch: u64, wm: i64) -> DeltaBatch {
    DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, epoch, wm, 1),
        val_schema(),
    )
}

#[derive(Debug, Default)]
struct SelectiveFailMirrorFs {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    fail_all_writes: AtomicBool,
    fail_next_group_write: AtomicBool,
}

impl CheckpointFs for SelectiveFailMirrorFs {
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
        if self.fail_all_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror write error"));
        }
        if rel_path.starts_with("groups/")
            && self.fail_next_group_write.swap(false, Ordering::AcqRel)
        {
            return Err(io::Error::other("transient mirror group parquet write error"));
        }
        self.files.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        if self.fail_all_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror rename error"));
        }
        let mut g = self.files.lock().unwrap();
        let v = g.remove(from_rel).ok_or_else(|| io::Error::new(ErrorKind::NotFound, from_rel))?;
        g.insert(to_rel.to_string(), v);
        Ok(())
    }
    fn remove(&self, rel_path: &str) -> io::Result<()> {
        if self.fail_all_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected mirror remove error"));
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
fn r2_p0_1a_transient_mirror_error_during_stage_and_dangling_staged_reconcile() {
    let tmp = ScopedTempDir::new("r2_p0_1a_dangling_mirror");
    let primary = Arc::new(LocalCheckpointFs::new(tmp.path()));
    let mirror = Arc::new(SelectiveFailMirrorFs::default());
    let mk_fs = || -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        ))
    };

    // Epoch 1 clean on primary + mirror.
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(1)
        .with_checkpoint_fs(mk_fs());
    rt.step_frame(data_frame(0, 1, 100, 10)).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();
    let ep1_group = coord.manifest().groups[0].as_ref().unwrap().parquet_file.clone();
    assert!(mirror.exists(&ep1_group).unwrap());

    // Epoch 2: mirror fails transiently ONLY on epoch-2 group parquet, then recovers BEFORE
    // manifest_staged_e2.json is written. Process then crashes BEFORE publish_staged_epoch(2)!
    mirror.fail_next_group_write.store(true, Ordering::Release);
    rt.step_frame(data_frame(0, 2, 200, 25)).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let _s2_crashed = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    let ep2_group = format!("groups/group_00_epoch_{:08}.parquet", 2);
    assert!(primary.exists(&ep2_group).unwrap());
    assert!(primary.exists("manifest_staged_e2.json").unwrap());
    assert!(!mirror.exists(&ep2_group).unwrap(), "injected transient mirror error dropped ep2 group");
    assert!(
        !mirror.exists("manifest_staged_e2.json").unwrap(),
        "lagging mirror MUST withhold manifest_staged_e2.json even after mirror recovers!"
    );

    // Now ALSO simulate the pre-existing dangling staged manifest edge case: plant manifest_staged_e2.json
    // on mirror while ep2_group is STILL missing on mirror, then restart with fresh MirroredCheckpointFs!
    mirror
        .write_atomic("manifest_staged_e2.json", &primary.read("manifest_staged_e2.json").unwrap())
        .unwrap();

    // Subcase A: Mirror is healthy on restart -> reconcile_staged_on_startup MUST sync missing ep2_group
    // to mirror BEFORE renaming manifest_staged_e2.json -> manifest.json!
    let mut rt_rec = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord_rec = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(1)
        .with_checkpoint_fs(mk_fs());
    assert_eq!(coord_rec.reconcile_staged_on_startup(&mut rt_rec, 2).unwrap(), 2);
    assert!(!coord_rec.mirror_stats().mirror_lagging);
    assert!(mirror.exists(&ep2_group).unwrap(), "reconcile must sync missing ep2 group onto mirror");
    assert!(!mirror.exists(&ep1_group).unwrap(), "post-reconcile GC cleans superseded ep1 group");

    // Prove standalone mirror recovery succeeds with exact epoch-2 state (even if primary is wiped!).
    let mut rt_mirror_only = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord_mirror_only = CheckpointCoordinator::new(tmp.path(), 1)
        .with_checkpoint_fs(Arc::clone(&mirror) as Arc<dyn CheckpointFs>);
    assert_eq!(coord_mirror_only.reconcile_staged_on_startup(&mut rt_mirror_only, 2).unwrap(), 2);
    assert_eq!(rt_mirror_only.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(35));

    // Subcase B: Mirror has dangling manifest_staged_e3.json missing ep3_group AND mirror writes fail
    // during restart -> Warn mode advances primary to epoch 3 while WITHHOLDING mirror promotion so
    // mirror remains intact and recoverable at epoch 2!
    rt_rec.step_frame(data_frame(0, 3, 300, 40)).unwrap();
    rt_rec.step_frame(barrier_frame(3, 300)).unwrap();
    let _s3_crashed = coord_rec.stage_epoch(&mut rt_rec, 3, vec![3]).unwrap();
    let ep3_group = format!("groups/group_00_epoch_{:08}.parquet", 3);
    mirror.remove(&ep3_group).unwrap();
    // Mirror still has manifest_staged_e3.json (dangling!), and now mirror writes fail on restart.
    mirror.fail_all_writes.store(true, Ordering::Release);
    let mut rt_rec3 = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord_rec3 = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(1)
        .with_checkpoint_fs(mk_fs());
    assert_eq!(coord_rec3.reconcile_staged_on_startup(&mut rt_rec3, 3).unwrap(), 3);
    assert!(coord_rec3.mirror_stats().mirror_lagging, "failed mirror sync must mark lagging");
    assert_eq!(rt_rec3.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(75));

    // Standalone mirror MUST still be cleanly at epoch 2 (NOT dangling at epoch 3)!
    mirror.fail_all_writes.store(false, Ordering::Release);
    let mut rt_m2 = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord_m2 = CheckpointCoordinator::new(tmp.path(), 1)
        .with_checkpoint_fs(Arc::clone(&mirror) as Arc<dyn CheckpointFs>);
    assert_eq!(coord_m2.reconcile_staged_on_startup(&mut rt_m2, 2).unwrap(), 2);
    assert_eq!(rt_m2.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(35));
}

#[test]
fn r2_p0_1b_full_primary_wipe_discovers_and_removes_mirror_only_staged_manifests() {
    let tmp = ScopedTempDir::new("r2_p0_1b_primary_wipe");
    let primary_dir = tmp.path().join("primary");
    let primary = Arc::new(LocalCheckpointFs::new(&primary_dir));
    let mirror = Arc::new(SelectiveFailMirrorFs::default());
    let mk_fs = || -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        ))
    };

    // Epoch 1 clean on primary + mirror, then plant a stray staged manifest on mirror only.
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord = CheckpointCoordinator::new(&primary_dir, 1).with_checkpoint_fs(mk_fs());
    rt.step_frame(data_frame(0, 1, 100, 19)).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();

    mirror.write_atomic("manifest_staged_e2.json", b"{\"orphan\":true}").unwrap();
    // Wipe primary completely!
    std::fs::remove_dir_all(&primary_dir).unwrap();

    // Restart on wiped primary at target_sync_epoch == 1: load_verified_manifest repairs manifest.json
    // AND sets mirror_gc_pending = true so list_staged_manifest_rels finds & removes mirror-only orphan!
    let mut rt2 = DeterministicRingRuntime::new(None, vec![Box::new(SumOp)], None);
    let mut coord2 = CheckpointCoordinator::new(&primary_dir, 1).with_checkpoint_fs(mk_fs());
    assert_eq!(coord2.reconcile_staged_on_startup(&mut rt2, 1).unwrap(), 1);
    assert_eq!(rt2.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(19));
    assert!(
        !mirror.exists("manifest_staged_e2.json").unwrap(),
        "mirror-only staged manifest must be discovered and removed even after primary repair"
    );
}
