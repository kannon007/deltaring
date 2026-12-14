//! Tier-1 Real Zero-Mock Tests for `deltaring-ring` Bounded `sealed_ledgers` + Cumulative Ledger
//! Recovery, Atomic Paired Drain, Streaming 64 KiB File Checksums, File-Backed Parquet Footer
//! Row Counting, and `deltaring_state::fs_atomic` Durability.
//!
//! Uses 100% REAL `FjallStateStore`, REAL Parquet files, and REAL `CheckpointCoordinator` — ZERO mocks.

#![forbid(unsafe_code)]

use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{
    deterministic_hash64, CartridgeContract, CoreError, DeltaBatch, DeterministicHasher64,
    FrameEnvelope, FrameKind,
};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge,
    DEFAULT_MAX_RETAINED_SEALED_LEDGERS,
};
use deltaring_state::{
    sync_parent_dir, write_file_atomic, FjallStateStore, ScopedTempDir, StateStore, VNodeState,
};

struct PassThroughOp;

impl OperatorCartridge for PassThroughOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "pass_through",
            read_columns: &["id"],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let count = state.get_scalar_i64("seen").unwrap_or(0) + batch.num_rows() as i64;
        state.set_scalar_i64("seen", count);
        Ok(batch)
    }
}

fn make_batch(epoch_id: u64, seq: u32, vals: &[i64], dlq_flags: Option<&[bool]>) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vals.to_vec()))]).unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, epoch_id as i64 * 10, seq, vals.len() as u32);
    let mask = dlq_flags.map(|flags| BooleanBuffer::from(flags.to_vec()));
    DeltaBatch::try_new(env, rb, mask, None).unwrap()
}

fn make_barrier(epoch_id: u64) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let env = FrameEnvelope::new_control(
        FrameKind::EpochBarrier,
        1,
        1,
        0,
        epoch_id,
        epoch_id as i64 * 10,
        1,
    );
    DeltaBatch::new_control(env, schema)
}

#[test]
fn real_300_epoch_bounded_sealed_ledgers_cumulative_recovery_and_paired_drain() {
    let tmp = ScopedTempDir::new("real_ring_300_epochs");
    let fjall_dir = tmp.path().join("fjall");
    let ckpt_dir = tmp.path().join("ckpt");
    let store = Arc::new(FjallStateStore::open(&fjall_dir, 8 * 1024 * 1024).unwrap());

    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(PassThroughOp)], None)
        .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut coord = CheckpointCoordinator::new(&ckpt_dir, 1);

    // Run 300 real epochs (exceeding DEFAULT_MAX_RETAINED_SEALED_LEDGERS = 256) and store replay log.
    let mut epoch_log: Vec<Vec<DeltaBatch>> = Vec::with_capacity(300);
    for ep in 1..=300u64 {
        let batch = make_batch(ep, 1, &[ep as i64, ep as i64 + 1000], None);
        let barrier = make_barrier(ep);
        epoch_log.push(vec![batch.clone(), barrier.clone()]);
        rt.step_frame(batch).unwrap();
        rt.step_frame(barrier).unwrap();
        assert!(
            rt.sealed_ledgers().len() <= DEFAULT_MAX_RETAINED_SEALED_LEDGERS,
            "sealed_ledgers len {} exceeded default cap {}",
            rt.sealed_ledgers().len(),
            DEFAULT_MAX_RETAINED_SEALED_LEDGERS
        );
        assert_eq!(rt.last_sealed_epoch_id(), ep);
        assert_eq!(rt.committed_batches().len(), rt.committed_z_weights().len());
        if ep % 50 == 0 {
            coord.commit_epoch(&mut rt, ep, ep.to_le_bytes().to_vec()).unwrap();
            let drained = rt.drain_committed_with_weights();
            assert!(drained.is_empty(), "commit_epoch clears already-persisted committed batches");
            assert!(rt.committed_batches().is_empty());
            assert!(rt.committed_z_weights().is_empty());
        }
    }

    // Verify exact 300-epoch conservation on cumulative_ledger!
    let cum = rt.cumulative_ledger();
    assert_eq!(cum.source_rows, 600);
    assert_eq!(cum.sink_committed_rows, 600);
    assert_eq!(
        cum.source_rows + cum.synthesized_rows,
        cum.sink_committed_rows + cum.filtered_rows + cum.aux_dlq_rows
    );

    // Recover fresh runtime from real disk manifest + FjallStateStore -> exact cumulative_ledger & epoch!
    let mut rt_rec = DeterministicRingRuntime::new(None, vec![Box::new(PassThroughOp)], None)
        .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut coord_rec = CheckpointCoordinator::new(&ckpt_dir, 1);
    let manifest = coord_rec
        .recover_and_catch_up(&mut rt_rec, |from_ep, to_ep| {
            let mut frames = Vec::new();
            for ep in from_ep..=to_ep {
                frames.extend(epoch_log[(ep - 1) as usize].clone());
            }
            Ok(frames)
        })
        .unwrap();
    assert_eq!(manifest.committed_epoch, 300);
    assert_eq!(rt_rec.last_sealed_epoch_id(), 300);
    assert_eq!(rt_rec.cumulative_ledger(), cum);
    assert!(rt_rec.sealed_ledgers().len() <= DEFAULT_MAX_RETAINED_SEALED_LEDGERS);
    assert!(coord_rec.last_gc_error().is_none());

    // Continue for epoch 301 after recovery and test non-empty atomic paired drain!
    rt_rec.step_frame(make_batch(301, 1, &[999], None)).unwrap();
    rt_rec.step_frame(make_barrier(301)).unwrap();
    let drained_301 = rt_rec.drain_committed_with_weights();
    assert_eq!(drained_301.len(), 1);
    assert_eq!(drained_301[0].0.num_rows(), 1);
    assert!(rt_rec.committed_batches().is_empty());
    assert!(rt_rec.committed_z_weights().is_empty());
    coord_rec.commit_epoch(&mut rt_rec, 301, 301u64.to_le_bytes().to_vec()).unwrap();
    assert_eq!(rt_rec.cumulative_ledger().source_rows, 601);
    assert_eq!(rt_rec.cumulative_ledger().sink_committed_rows, 601);
}

#[test]
fn real_parquet_streaming_hash_footer_row_count_and_bitflip_corruption_detection() {
    // 1. Streaming DeterministicHasher64 is bit-identical to deterministic_hash64 across chunk sizes.
    let payload: Vec<u8> = (0..150_000usize).map(|i| ((i * 31 + 7) & 0xFF) as u8).collect();
    let mut hasher = DeterministicHasher64::new();
    for chunk in payload.chunks(4099) {
        hasher.write_all(chunk).unwrap();
    }
    assert_eq!(hasher.finish(), deterministic_hash64(&payload));

    // 2. Real Parquet checkpoint on disk with both clean rows & DLQ rows: verify streaming hash &
    //    File-backed Parquet footer row count (`total_dlq_rows`).
    let tmp = ScopedTempDir::new("real_ring_parquet_verify");
    let ckpt_dir = tmp.path().join("ckpt");
    let store = Arc::new(FjallStateStore::open(tmp.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(PassThroughOp)], None)
        .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut coord = CheckpointCoordinator::new(&ckpt_dir, 1);

    let batch = make_batch(1, 1, &[10, 20, 30, 40, 50], Some(&[false, true, false, true, false]));
    rt.step_frame(batch.clone()).unwrap();
    rt.step_frame(make_barrier(1)).unwrap();
    let manifest = coord.commit_epoch(&mut rt, 1, b"ep1".to_vec()).unwrap().clone();
    assert_eq!(coord.total_dlq_rows(&[]).unwrap(), 2);

    // Clean recovery succeeds via streaming 64 KiB verifier.
    let mut rt_ok = DeterministicRingRuntime::new(None, vec![Box::new(PassThroughOp)], None)
        .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut coord_ok = CheckpointCoordinator::new(&ckpt_dir, 1);
    coord_ok
        .recover_and_catch_up(&mut rt_ok, |_, _| Ok(vec![batch.clone(), make_barrier(1)]))
        .expect("clean parquet verifies");

    // 3. Flip 1 byte in the real on-disk committed Parquet file -> streaming verifier MUST reject!
    let pq_rel = manifest.committed_epoch_files[0].parquet_file.clone();
    let pq_path = ckpt_dir.join(&pq_rel);
    {
        let mut f = OpenOptions::new().read(true).write(true).open(&pq_path).unwrap();
        let mut b = [0u8; 1];
        f.seek(SeekFrom::Start(8)).unwrap();
        f.read_exact(&mut b).unwrap();
        b[0] ^= 0x01;
        f.seek(SeekFrom::Start(8)).unwrap();
        f.write_all(&b).unwrap();
        f.sync_all().unwrap();
    }
    let mut rt_bad = DeterministicRingRuntime::new(None, vec![Box::new(PassThroughOp)], None)
        .with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut coord_bad = CheckpointCoordinator::new(&ckpt_dir, 1);
    let err = coord_bad
        .recover_and_catch_up(&mut rt_bad, |_, _| Ok(Vec::new()))
        .expect_err("corrupted parquet must fail streaming checksum verification");
    assert!(err.to_string().contains("checksum mismatch"), "expected checksum mismatch, got {err}");
}

#[test]
fn real_fs_atomic_write_replace_and_parent_sync() {
    let tmp = ScopedTempDir::new("real_fs_atomic_io");
    let target = tmp.path().join("nested").join("manifest.json");
    write_file_atomic(&target, br#"{"v":1}"#).unwrap();
    assert_eq!(fs::read(&target).unwrap(), br#"{"v":1}"#);

    write_file_atomic(&target, br#"{"v":2,"ok":true}"#).unwrap();
    assert_eq!(fs::read(&target).unwrap(), br#"{"v":2,"ok":true}"#);

    // No leftover temp files in directory.
    let entries: Vec<_> = fs::read_dir(target.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(entries, vec!["manifest.json".to_string()]);

    // Relative filename (empty parent "") maps safely to "." on Unix and succeeds on Windows.
    sync_parent_dir(std::path::Path::new("relative_only.txt")).unwrap();
}
