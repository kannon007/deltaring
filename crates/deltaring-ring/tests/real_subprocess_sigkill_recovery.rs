//! Real OS Subprocess Hard-Kill (`Child::kill` = `TerminateProcess` / `SIGKILL`) Crash Recovery Test.
//!
//! Unlike in-process `drop()` crash simulation, this test spawns a genuine OS child process that
//! writes Mode-A Parquet snapshots + Mode-B Fjall LSM state for Epochs 1..=2, begins writing
//! uncommitted Epoch 3 state, and is then abruptly killed by the OS kernel (`Child::kill()`) with
//! zero Drop handlers or buffer flushes. A fresh runtime then opens the same disk directories,
//! recovers, catches up, finishes Epochs 3..=5, and proves 100% byte-for-byte Parquet & Iron Ledger
//! identity against an uninterrupted reference run.

#![forbid(unsafe_code)]

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{CartridgeContract, CoreError, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime, EvalContext,
    OperatorCartridge,
};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore, VNodeState};

/// Deterministic dual-mode operator writing Mode-B audit keys from inside `process()`,
/// guaranteeing bit-exact replay convergence during `recover_and_catch_up`.
struct ModeBAuditCartridge;

impl OperatorCartridge for ModeBAuditCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "mode_b_audit",
            read_columns: &["symbol", "vwap_factor"],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if batch.num_rows() > 0 {
            if let Some(store) = state.mode_b() {
                let k = format!("ep:{}", ctx.epoch_id);
                let v = format!("committed_val_{}", ctx.epoch_id);
                store.write_batch(batch.envelope.vnode_id, 0, &[(k.as_bytes(), Some(v.as_bytes()))])?;
            }
        }
        Ok(batch)
    }
}

fn build_runtime(store: Arc<FjallStateStore>) -> DeterministicRingRuntime {
    DeterministicRingRuntime::new(
        None,
        vec![Box::new(CausalVwapCartridge::new()), Box::new(ModeBAuditCartridge)],
        Some("vwap_factor".into()),
    )
    .with_mode_b(store as Arc<dyn StateStore>)
}

fn make_epoch_frames(epoch_id: u64) -> (DeltaBatch, DeltaBatch) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let base = (epoch_id as f64) * 10.0;
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["BTC", "ETH", "SOL", "BTC"])),
            Arc::new(Float64Array::from(vec![base + 100.5, base + 50.25, base + 20.0, base + 101.5])),
            Arc::new(Float64Array::from(vec![2.0, 4.0, 5.0, 3.0])),
        ],
    )
    .expect("rb");
    let data = DeltaBatch::try_new(
        FrameEnvelope::new_data(99, 1, (epoch_id % 4) as u16, epoch_id, (epoch_id as i64) * 1000, 1, 4),
        rb,
        None,
        None,
    )
    .expect("data");
    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 99, 1, 0, epoch_id, (epoch_id as i64) * 1000 + 500, 1),
        schema,
    );
    (data, barrier)
}

fn step_and_commit_epoch(
    rt: &mut DeterministicRingRuntime,
    coord: &mut CheckpointCoordinator,
    epoch_id: u64,
) {
    let (data, barrier) = make_epoch_frames(epoch_id);
    rt.step_frame(data).expect("step data");
    rt.step_frame(barrier).expect("step barrier");
    coord.commit_epoch(rt, epoch_id, epoch_id.to_le_bytes().to_vec()).expect("commit epoch");
}

fn run_victim_child(base: &Path) {
    let fjall_dir = base.join("fjall");
    let ckpt_dir = base.join("ckpt");
    let store = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024).expect("open fjall"));
    let mut rt = build_runtime(Arc::clone(&store));
    let mut coord = CheckpointCoordinator::new(&ckpt_dir, 99);

    // Commit Epochs 1 and 2 durably.
    step_and_commit_epoch(&mut rt, &mut coord, 1);
    step_and_commit_epoch(&mut rt, &mut coord, 2);

    // Dirty uncommitted Epoch 3 writes (Mode-B + Mode-A) WITHOUT committing manifest!
    store
        .write_batch(3, 0, &[(b"ep:3", Some(b"UNCOMMITTED_DIRTY_TORN"))])
        .expect("dirty mode_b write");
    let (ep3_data, _) = make_epoch_frames(3);
    rt.step_frame(ep3_data).expect("dirty ep3 step");

    // Signal parent that we hold open Fjall handles + dirty uncommitted state and wait to be killed.
    println!("DELTARING_READY_TO_KILL");
    let _ = std::io::stdout().flush();
    std::thread::sleep(Duration::from_secs(60));
}

#[test]
fn real_os_subprocess_kill_recovers_fjall_and_parquet_bit_exact() {
    if let Ok(dir) = std::env::var("DELTARING_SIGKILL_VICTIM_DIR") {
        run_victim_child(&PathBuf::from(dir));
        return;
    }

    // 1. Uninterrupted reference run (Epochs 1..=5)
    let ref_dir = ScopedTempDir::new("sigkill_ref");
    let ref_parquet = {
        let store = Arc::new(FjallStateStore::open(ref_dir.join("fjall"), 4 * 1024 * 1024).unwrap());
        let mut rt = build_runtime(Arc::clone(&store));
        let mut coord = CheckpointCoordinator::new(ref_dir.join("ckpt"), 99);
        for ep in 1..=5 {
            step_and_commit_epoch(&mut rt, &mut coord, ep);
        }
        coord.export_all_committed_parquet(rt.committed_batches()).expect("ref parquet")
    };

    // 2. Spawn real OS victim child process and hard-kill it mid-Epoch-3!
    let crash_dir = ScopedTempDir::new("sigkill_victim");
    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(exe)
        .args(["--exact", "real_os_subprocess_kill_recovers_fjall_and_parquet_bit_exact", "--nocapture"])
        .env("DELTARING_SIGKILL_VICTIM_DIR", crash_dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn victim");

    let stdout = child.stdout.take().expect("stdout");
    let mut reader = BufReader::new(stdout);
    let mut saw_signal = false;
    let mut line = String::new();
    while reader.read_line(&mut line).expect("read line") > 0 {
        if line.trim() == "DELTARING_READY_TO_KILL" {
            saw_signal = true;
            break;
        }
        line.clear();
    }
    assert!(saw_signal, "victim child never signaled DELTARING_READY_TO_KILL");

    // Genuine OS kernel kill (TerminateProcess on Windows / SIGKILL on Unix).
    child.kill().expect("kill victim child");
    let status = child.wait().expect("wait killed child");
    assert!(!status.success(), "hard-killed child must exit non-zero");

    // 3. Fresh recovery process opens the killed child's Fjall & Checkpoint directories.
    let store = Arc::new(FjallStateStore::open(crash_dir.join("fjall"), 4 * 1024 * 1024).expect("reopen fjall"));
    // Uncommitted dirty key from Epoch 3 must NOT survive OS kill!
    assert_eq!(store.get(3, 0, b"ep:3").expect("get dirty ep3"), None);
    assert_eq!(store.get(1, 0, b"ep:1").expect("get ep1").as_deref(), Some(b"committed_val_1".as_slice()));
    assert_eq!(store.get(2, 0, b"ep:2").expect("get ep2").as_deref(), Some(b"committed_val_2".as_slice()));

    let mut rt = build_runtime(Arc::clone(&store));
    let mut coord = CheckpointCoordinator::new(crash_dir.join("ckpt"), 99);
    let manifest = coord
        .recover_and_catch_up(&mut rt, |from_ep, to_ep| {
            let mut replay = Vec::new();
            for ep in from_ep..=to_ep {
                let (d, b) = make_epoch_frames(ep);
                replay.push(d);
                replay.push(b);
            }
            Ok(replay)
        })
        .expect("recover_and_catch_up after OS kill");
    assert_eq!(manifest.committed_epoch, 2);

    // Finish Epochs 3..=5 cleanly after recovery.
    for ep in 3..=5 {
        step_and_commit_epoch(&mut rt, &mut coord, ep);
    }
    let recovered_parquet = coord
        .export_all_committed_parquet(rt.committed_batches())
        .expect("recovered parquet");

    assert_eq!(
        recovered_parquet, ref_parquet,
        "100% bit-exact Parquet match required after genuine OS hard-kill recovery"
    );
    assert_eq!(store.get(3, 0, b"ep:3").unwrap().as_deref(), Some(b"committed_val_3".as_slice()));
    assert_eq!(store.get(1, 0, b"ep:5").unwrap().as_deref(), Some(b"committed_val_5".as_slice()));
}
