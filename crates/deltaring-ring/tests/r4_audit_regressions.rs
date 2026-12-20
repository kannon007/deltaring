//! Round-4 audit regressions for `deltaring-ring` (#265 P1 #2):
//! - P1 #2a: Mirror-only aborted `manifest_staged_e{E+1}.json` (after primary remove succeeded
//!   but mirror remove failed / crashed before restart) is discovered and cleaned up immediately
//!   on equal-epoch startup (`reconcile_staged_on_startup(E)`), so it can NEVER be promoted as
//!   `E+1` on a subsequent mirror outage + primary loss.
//! - P1 #2b: Pre-crash mirror GC orphans across `groups/`, `committed/`, `dlq/`, `history/`, and
//!   `.tmp` files are swept immediately on equal-epoch restart, and steady-state zero-RPC
//!   `list_dir` short-circuiting resumes immediately after the first clean sweep.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{self, ErrorKind};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{
    CartridgeContract, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind,
    LazyDlqBuilder,
};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge,
};
use deltaring_state::{
    CheckpointFs, MirrorErrorPolicy, MirroredCheckpointFs, ScopedTempDir, VNodeState,
};

fn val_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

struct SumAndDlqNegOp;

impl OperatorCartridge for SumAndDlqNegOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "sum_and_dlq_neg",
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
        let col = batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let mut sum = state.get_scalar_i64("sum").unwrap_or(0);
        let mut dlq = LazyDlqBuilder::new(col.len());
        for r in 0..col.len() {
            let v = col.value(r);
            if v < 0 {
                dlq.mark_dirty(r, DlqErrorCode::ParseError);
            } else {
                sum += v;
            }
        }
        state.set_scalar_i64("sum", sum);
        let (mask, entries) = dlq.finish();
        if let Some(m) = mask {
            batch.dlq_mask = Some(m);
            batch.dlq_entries = entries;
        }
        Ok(batch)
    }
}

fn data_frame(vnode: u16, epoch: u64, wm: i64, vals: &[i64]) -> DeltaBatch {
    let rb = RecordBatch::try_new(val_schema(), vec![Arc::new(Int64Array::from(vals.to_vec()))])
        .unwrap();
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

#[derive(Debug, Default)]
struct CountingFaultMemFs {
    files: Mutex<BTreeMap<String, Vec<u8>>>,
    fail_all_writes: AtomicBool,
    fail_removes: AtomicBool,
    list_dir_calls: AtomicU64,
}

impl CountingFaultMemFs {
    fn wipe(&self) {
        self.files.lock().unwrap().clear();
    }
    fn list_dir_count(&self) -> u64 {
        self.list_dir_calls.load(Ordering::Acquire)
    }
}

impl CheckpointFs for CountingFaultMemFs {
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
            return Err(io::Error::other("injected write error"));
        }
        self.files.lock().unwrap().insert(rel_path.to_string(), bytes.to_vec());
        Ok(())
    }
    fn rename(&self, from_rel: &str, to_rel: &str) -> io::Result<()> {
        if self.fail_all_writes.load(Ordering::Acquire) {
            return Err(io::Error::other("injected rename error"));
        }
        let mut g = self.files.lock().unwrap();
        let v = g.remove(from_rel).ok_or_else(|| io::Error::new(ErrorKind::NotFound, from_rel))?;
        g.insert(to_rel.to_string(), v);
        Ok(())
    }
    fn remove(&self, rel_path: &str) -> io::Result<()> {
        if self.fail_all_writes.load(Ordering::Acquire)
            || self.fail_removes.load(Ordering::Acquire)
        {
            return Err(io::Error::other("injected remove error"));
        }
        self.files.lock().unwrap().remove(rel_path);
        Ok(())
    }
    fn list_dir(&self, rel_dir: &str) -> io::Result<Vec<String>> {
        self.list_dir_calls.fetch_add(1, Ordering::AcqRel);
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
fn r4_p1_2a_mirror_only_aborted_staged_manifest_cleaned_on_equal_epoch_restart() {
    let tmp = ScopedTempDir::new("r4_p1_2a_aborted_staged");
    let primary = Arc::new(CountingFaultMemFs::default());
    let mirror = Arc::new(CountingFaultMemFs::default());
    let mk_fs = || -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        ))
    };

    // 1. Commit epoch 1 cleanly on both primary and mirror (sum = 10).
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());
    rt.step_frame(data_frame(0, 1, 100, &[10])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    let s1 = coord.stage_epoch(&mut rt, 1, vec![1]).unwrap();
    coord.publish_staged_epoch(&mut rt, s1).unwrap();

    // 2. Attempt #1 of epoch 2 (+100 -> sum=110) stages cleanly on both replicas, then aborts while
    //    mirror remove transiently fails -> primary deletes manifest_staged_e2.json, mirror retains it!
    rt.step_frame(data_frame(0, 2, 200, &[100])).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let s2_aborted = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    let aborted_group_rel = format!("groups/group_00_epoch_{:08}.parquet", 2);
    assert!(mirror.exists("manifest_staged_e2.json").unwrap());
    assert!(mirror.exists(&aborted_group_rel).unwrap());

    mirror.fail_removes.store(true, Ordering::Release);
    coord.abort_staged_manifest(&s2_aborted).unwrap();
    assert!(!primary.exists("manifest_staged_e2.json").unwrap());
    assert!(
        mirror.exists("manifest_staged_e2.json").unwrap(),
        "simulated crash/error left aborted manifest_staged_e2.json on mirror"
    );

    // 3. Process restarts with fresh MirroredCheckpointFs; target_sync_epoch == 1 == ring_ep!
    mirror.fail_removes.store(false, Ordering::Release);
    let mut rt_restart = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let restart_fs = mk_fs();
    let mut coord_restart =
        CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(Arc::clone(&restart_fs));
    assert_eq!(coord_restart.reconcile_staged_on_startup(&mut rt_restart, 1).unwrap(), 1);
    assert_eq!(rt_restart.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(10));
    assert!(
        !mirror.exists("manifest_staged_e2.json").unwrap(),
        "equal-epoch startup MUST discover and delete mirror-only aborted manifest_staged_e2.json"
    );
    assert!(
        !mirror.exists(&aborted_group_rel).unwrap(),
        "equal-epoch startup GC MUST sweep unpinned aborted group file from mirror"
    );
    assert!(
        !primary.exists(&aborted_group_rel).unwrap(),
        "equal-epoch startup GC MUST sweep unpinned aborted group file from primary"
    );

    // 4. Attempt #2 of epoch 2 (+5 -> sum=15) stages under Warn during a mirror outage, then primary
    //    is wiped before publish_staged_epoch(2). Mirror MUST NOT promote aborted Attempt #1 (sum=110)!
    mirror.fail_all_writes.store(true, Ordering::Release);
    rt_restart.step_frame(data_frame(0, 2, 200, &[5])).unwrap();
    rt_restart.step_frame(barrier_frame(2, 200)).unwrap();
    let _s2_attempt2 = coord_restart.stage_epoch(&mut rt_restart, 2, vec![22]).unwrap();
    primary.wipe();
    mirror.fail_all_writes.store(false, Ordering::Release);

    let mut rt_loss = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_loss = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());
    assert!(
        coord_loss.reconcile_staged_on_startup(&mut rt_loss, 2).is_err(),
        "aborted Attempt #1 must NEVER be promoted as epoch 2 after primary loss!"
    );

    // Recovering to epoch 1 from mirror restores exact committed state (sum=10).
    let mut rt_ep1 = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord_ep1 = CheckpointCoordinator::new(tmp.path(), 1).with_checkpoint_fs(mk_fs());
    assert_eq!(coord_ep1.reconcile_staged_on_startup(&mut rt_ep1, 1).unwrap(), 1);
    assert_eq!(rt_ep1.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(10));
}

#[test]
fn r4_p1_2b_pre_crash_mirror_orphans_swept_immediately_on_equal_epoch_restart() {
    let tmp = ScopedTempDir::new("r4_p1_2b_mirror_orphans");
    let primary = Arc::new(CountingFaultMemFs::default());
    let mirror = Arc::new(CountingFaultMemFs::default());
    let mk_fs = || -> Arc<dyn CheckpointFs> {
        Arc::new(MirroredCheckpointFs::new(
            Arc::clone(&primary) as Arc<dyn CheckpointFs>,
            Arc::clone(&mirror) as Arc<dyn CheckpointFs>,
            MirrorErrorPolicy::Warn,
        ))
    };

    // 1. Commit epochs 1..3 cleanly (retain_checkpoints=2, max_retained_epoch_files=1) so
    //    history/manifest_e00000002.json pins ep2's group 2 + ep1's committed & dlq files,
    //    while manifest(3) pins ep3's group 2 + ep3's committed & dlq files.
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let mut coord = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(2)
        .with_max_retained_epoch_files(1)
        .with_checkpoint_fs(mk_fs());

    rt.step_frame(data_frame(0, 1, 100, &[10, -1])).unwrap();
    rt.step_frame(barrier_frame(1, 100)).unwrap();
    coord.commit_epoch(&mut rt, 1, vec![1]).unwrap();
    let ep1_comm = coord.manifest().committed_epoch_files[0].parquet_file.clone();
    let ep1_dlq = coord.manifest().dlq_epoch_files[0].parquet_file.clone();

    rt.step_frame(data_frame(0, 2, 200, &[20])).unwrap();
    rt.step_frame(data_frame(2, 2, 200, &[5])).unwrap();
    rt.step_frame(barrier_frame(2, 200)).unwrap();
    let s2 = coord.stage_epoch(&mut rt, 2, vec![2]).unwrap();
    coord.publish_staged_epoch(&mut rt, s2).unwrap();
    let ep2_g2 = coord.manifest().groups[2].as_ref().unwrap().parquet_file.clone();

    // Epoch 3 barrier freezes next_group == 2 -> replaces ep2_g2 with ep3_g2 and writes ep3 comm/dlq.
    rt.step_frame(data_frame(2, 3, 300, &[7, -3])).unwrap();
    rt.step_frame(barrier_frame(3, 300)).unwrap();
    coord.commit_epoch(&mut rt, 3, vec![3]).unwrap();
    let ep2_hist = "history/manifest_e00000002.json";
    assert!(primary.exists(ep2_hist).unwrap() && mirror.exists(ep2_hist).unwrap());
    assert!(primary.exists(&ep2_g2).unwrap() && mirror.exists(&ep2_g2).unwrap());

    // 2. Publish epoch 4 while mirror `remove` fails transiently during finalize_post_publish_gc:
    //    both replicas advance manifest.json cleanly to epoch 4, primary unlinks obsolete
    //    history/e2, ep2_g2, ep1_comm, and ep1_dlq, while mirror leaks all of them (+ stray .tmp).
    rt.step_frame(data_frame(0, 4, 400, &[30])).unwrap();
    rt.step_frame(barrier_frame(4, 400)).unwrap();
    let s4 = coord.stage_epoch(&mut rt, 4, vec![4]).unwrap();
    mirror.fail_removes.store(true, Ordering::Release);
    coord.publish_staged_epoch(&mut rt, s4).unwrap();
    mirror.fail_removes.store(false, Ordering::Release);
    mirror.write_atomic("groups/stray_pre_crash.parquet.tmp", b"TMP").unwrap();

    for orphan in [&ep2_g2, &ep1_comm, &ep1_dlq] {
        assert!(!primary.exists(orphan).unwrap(), "primary already GC'd {orphan}");
        assert!(mirror.exists(orphan).unwrap(), "mirror leaked pre-crash orphan {orphan}");
    }
    assert!(!primary.exists(ep2_hist).unwrap());
    assert!(mirror.exists(ep2_hist).unwrap());

    // 3. Process crashes & restarts before any next publish with fresh MirroredCheckpointFs!
    //    Equal-epoch startup (target_sync_epoch == 4 == ring_ep) MUST sweep ALL mirror orphans immediately!
    let mut rt_restart = DeterministicRingRuntime::new(None, vec![Box::new(SumAndDlqNegOp)], None);
    let restart_fs = mk_fs();
    let mut coord_restart = CheckpointCoordinator::new(tmp.path(), 1)
        .with_retain_checkpoints(2)
        .with_max_retained_epoch_files(1)
        .with_checkpoint_fs(Arc::clone(&restart_fs));
    assert_eq!(coord_restart.reconcile_staged_on_startup(&mut rt_restart, 4).unwrap(), 4);
    assert_eq!(rt_restart.state_shards.shard(0).unwrap().get_scalar_i64("sum"), Some(60));
    assert_eq!(rt_restart.state_shards.shard(2).unwrap().get_scalar_i64("sum"), Some(12));
    assert!(!coord_restart.mirror_stats().mirror_lagging);

    for orphan in [&ep2_g2, &ep1_comm, &ep1_dlq] {
        assert!(
            !mirror.exists(orphan).unwrap(),
            "equal-epoch restart GC MUST remove pre-crash mirror orphan {orphan}"
        );
    }
    assert!(!mirror.exists(ep2_hist).unwrap(), "obsolete mirror history manifest must be removed");
    assert!(
        !mirror.exists("groups/stray_pre_crash.parquet.tmp").unwrap(),
        "mirror stray .tmp orphan must be removed"
    );
    for dir in ["", "groups", "committed", "dlq", "history"] {
        assert_eq!(
            mirror.list_dir(dir).unwrap(),
            primary.list_dir(dir).unwrap(),
            "mirror & primary directory '{dir}' must reach exact parity after startup sweep"
        );
    }

    // 4. Steady-state zero-RPC short-circuiting must now be restored after the clean startup sweep!
    let calls_before = mirror.list_dir_count();
    let _ = restart_fs.list_dir("groups").unwrap();
    let _ = restart_fs.list_dir("").unwrap();
    assert_eq!(
        mirror.list_dir_count(),
        calls_before,
        "after clean startup sweep, non-empty healthy primary list_dir must incur 0 mirror RPCs"
    );
}
