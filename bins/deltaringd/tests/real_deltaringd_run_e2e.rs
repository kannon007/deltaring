//! 100% REAL Zero-Mock OS Subprocess & On-Disk E2E Tests for `deltaringd run <job.yaml|job.pb>`:
//! 1. `FullSnapshot` + `IncrementalBatch` via real `deltaringd` subprocess on real Local Iceberg v2
//!    + real `.wat` Wasm transform, atomic `status.json`, balanced 5-term Iron Ledger & zero secret leak.
//! 2. Precompiled `b"DRJ1"` `CompiledJob` (`job.pb`) execution resolving `${ENV:VAR}` strictly at runtime.
//! 3. Real OS `Child::kill()` crash recovery in BOTH Window-1 (before `sync_manifest.json`) and Window-2
//!    (after `sync_manifest.json`, before `ring/manifest.json` rename) on stateful `RingTransformStage`.
//! 4. Real graceful stop (`stop.trigger` / exit 130 + restart resume) AND real `< 5ms` live Wasm
//!    hot-reload (`reload.trigger`, including invalid Wasm rollback preserving v1).

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    parse_job_yaml_unexpanded, run_table_snapshot_sync_with_options, BatchTransformStage, CdcEvent,
    ChangelogBatch, ConnectorError, CursorFence, FsSyncCheckpointStore, JobControlSignals,
    JobExitSummary, JobRunState, JobStatus, MultiTableVoqDriver, MultiplexedCdcStream,
    OpaqueCursor, ReadMode, RingTransformStage, SnapshotRunOptions, SourceCapabilities,
    SourceMetadata, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncPhase, SyncRunnerConfig,
    TableId, TableSpec, TableSyncProgress, TablesFilter, TransactionalTableSink, VoqConfig,
    WriteMode,
};
use deltaring_connectors::{
    IcebergCommitRequest, LocalFsBackend, SyncIcebergTransactionalSink, SyncIcebergV2Committer,
    SyncIcebergV2Source,
};
use deltaring_plan::{encode_compiled_job, CompiledJob};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime, OperatorCartridge,
};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};
use deltaring_wasm::{
    HotSwappableWasmCartridge, WasmRuntimeEngine, WasmSandboxConfig, DEFAULT_BASE_FUEL,
};

fn deltaringd_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaringd"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn wat_multiplier(mult: &str) -> String {
    format!(
        r#"(module (memory (export "memory") 2) (global $bump (mut i32) (i32.const 1024))
          (func (export "deltaring_abi_version") (result i32) (i32.const 1))
          (func (export "deltaring_alloc") (param $len i32) (result i32) (local $ptr i32)
            (local.set $ptr (global.get $bump))
            (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
            (local.get $ptr))
          (func (export "deltaring_process_f64") (param $in i32) (param $z i32) (param $valid i32)
            (param $out i32) (param $dlq i32) (param $len i32) (result i32) (local $i i32)
            (block $done (loop $lp (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
              (f64.store (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3)))
                (f64.mul (f64.load (i32.add (local.get $in) (i32.shl (local.get $i) (i32.const 3)))) (f64.const {mult})))
              (local.set $i (i32.add (local.get $i) (i32.const 1))) (br $lp))) (i32.const 0)))"#
    )
}

fn ticks_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]))
}

fn make_ticks_batch(ids: &[i64], syms: &[&str], prices: &[f64], vols: &[f64]) -> RecordBatch {
    RecordBatch::try_new(
        ticks_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(syms.to_vec())),
            Arc::new(Float64Array::from(prices.to_vec())),
            Arc::new(Float64Array::from(vols.to_vec())),
        ],
    )
    .unwrap()
}

fn append_iceberg_snapshot(root: &Path, table_name: &str, epoch_id: u64, ts_ms: i64, batch: RecordBatch) {
    let mut c = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(root).unwrap()),
        table_name,
        Vec::new(),
    )
    .unwrap();
    let batches = [batch];
    c.commit_epoch(&IcebergCommitRequest {
        epoch_id,
        committed_at_ms: ts_ms,
        batches: &batches,
    })
    .unwrap();
}

fn read_all_iceberg_batches(root: &Path, ns: &str, table: &str) -> Vec<RecordBatch> {
    let tid = TableId::new(ns, table);
    let mut src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(root).unwrap()), tid.clone()).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let mut cur = None;
    let mut out = Vec::new();
    while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for item in src.read_split(&spec, &split).unwrap() {
            let db = item.unwrap();
            if db.num_rows() > 0 {
                out.push(db.payload);
            }
        }
        cur = Some(next_cur);
    }
    out
}

#[test]
fn real_deltaringd_full_snapshot_incremental_batch_wasm_and_compiled_job_pb() {
    let dir = ScopedTempDir::new("deltaringd_run_batch_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_full = dir.join("dst_full");
    let ckpt_full = dir.join("ckpt_full");
    let wat_path = dir.join("factor.wat");
    fs::write(&wat_path, wat_multiplier("3.0")).unwrap();

    // Seed 2 Iceberg snapshots (4 rows total)
    append_iceberg_snapshot(
        &src_dir, "default.ticks", 1, 1000,
        make_ticks_batch(&[1, 2], &["BTC", "ETH"], &[100.0, 200.0], &[1.0, 2.0]),
    );
    append_iceberg_snapshot(
        &src_dir, "default.ticks", 2, 2000,
        make_ticks_batch(&[3, 4], &["BTC", "SOL"], &[300.0, 50.0], &[3.0, 4.0]),
    );

    let full_yaml_path = dir.join("full_job.yaml");
    let secret_env_key = "DR_E2E_RUNTIME_DIR_TOKEN";
    let secret_val = "s3cr3t_ephemeral_token_98765";
    let full_yaml = format!(
        r#"version: 1
name: full_wasm_job
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: ticks
  pk_columns: [id]
transform:
  wasm:
    path: "{}"
    input_column: price
    output_column: scaled_px
sink:
  kind: iceberg
  path: "{}"
  table_name: ticks_out
state:
  checkpoint_dir: "{}"
"#,
        yaml_path(&src_dir),
        yaml_path(&wat_path),
        yaml_path(&dst_full),
        yaml_path(&ckpt_full),
    );
    fs::write(&full_yaml_path, &full_yaml).unwrap();

    // 1. Real subprocess `deltaringd run full_job.yaml` -> exit 0, atomic status.json, exact Wasm output
    let out = Command::new(deltaringd_bin())
        .args(["run", full_yaml_path.to_str().unwrap()])
        .output()
        .expect("spawn deltaringd run");
    assert!(
        out.status.success(),
        "deltaringd run failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let summary: JobExitSummary =
        serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).expect("JSON exit summary");
    assert_eq!(summary.exit_code, 0);
    assert_eq!(summary.state, JobRunState::Completed);
    assert_eq!(summary.source_rows, 4);
    assert_eq!(summary.sink_committed_rows, 4);
    assert!(summary.ledger_balanced);

    let status: JobStatus =
        serde_json::from_slice(&fs::read(ckpt_full.join("status.json")).unwrap()).unwrap();
    assert_eq!(status.state, JobRunState::Completed);
    assert!(
        !ckpt_full.join("ring").exists(),
        "stateless Wasm transform MUST NOT create ring/manifest.json!"
    );

    let dst_batches = read_all_iceberg_batches(&dst_full, "default", "ticks_out");
    let mut scaled_vals: Vec<f64> = Vec::new();
    for b in &dst_batches {
        let col = b.column_by_name("scaled_px").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..col.len() {
            scaled_vals.push(col.value(i));
        }
    }
    scaled_vals.sort_by(|a, b| a.total_cmp(b));
    assert_eq!(scaled_vals, vec![150.0, 300.0, 600.0, 900.0]);

    // 2. Real subprocess `IncrementalBatch`: Run 1 -> 4 rows; Run 2 (no-op) -> 0 new; Append snap 3 -> Run 3 -> +2 rows!
    let dst_inc = dir.join("dst_inc");
    let ckpt_inc = dir.join("ckpt_inc");
    let inc_yaml_path = dir.join("inc_job.yaml");
    let inc_yaml = format!(
        r#"version: 1
name: inc_iceberg_job
read_mode: incremental_batch
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: ticks
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: ticks_inc
state:
  checkpoint_dir: "{}"
"#,
        yaml_path(&src_dir),
        yaml_path(&dst_inc),
        yaml_path(&ckpt_inc),
    );
    fs::write(&inc_yaml_path, &inc_yaml).unwrap();

    let run_inc = || -> JobExitSummary {
        let o = Command::new(deltaringd_bin())
            .args(["run", inc_yaml_path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(o.status.success(), "inc run failed: {}", String::from_utf8_lossy(&o.stderr));
        serde_json::from_str(String::from_utf8_lossy(&o.stdout).trim()).unwrap()
    };
    let s1 = run_inc();
    assert_eq!(s1.sink_committed_rows, 4);
    let s2 = run_inc();
    assert_eq!(s2.sink_committed_rows, 4, "no-op incremental run must not re-read old snapshots");
    assert_eq!(s2.epochs_committed, 0);

    append_iceberg_snapshot(
        &src_dir, "default.ticks", 3, 3000,
        make_ticks_batch(&[5, 6], &["ETH", "SOL"], &[400.0, 60.0], &[5.0, 6.0]),
    );
    let s3 = run_inc();
    assert_eq!(s3.sink_committed_rows, 6);
    let inc_rows: usize = read_all_iceberg_batches(&dst_inc, "default", "ticks_inc")
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(inc_rows, 6);

    // 3. Real `DRJ1` `CompiledJob` (`job.pb`) with runtime `${ENV:VAR}` expansion (zero secret inside job.pb!)
    let dst_pb = dir.join("dst_pb");
    let ckpt_pb = dir.join("ckpt_pb");
    let pb_yaml = format!(
        r#"version: 1
name: edge_pb_job
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: ticks
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}/${{ENV:{secret_env_key}}}"
  table_name: ticks_pb
state:
  checkpoint_dir: "{}"
"#,
        yaml_path(&src_dir),
        yaml_path(&dst_pb),
        yaml_path(&ckpt_pb),
    );
    let (_, raw_json) = parse_job_yaml_unexpanded(&pb_yaml).unwrap();
    let pb_bytes = encode_compiled_job(&CompiledJob {
        format_version: 1,
        job_spec_json: raw_json,
        topology: None,
        wasm_module: None,
    });
    assert!(pb_bytes.starts_with(b"DRJ1"));
    assert!(
        !String::from_utf8_lossy(&pb_bytes).contains(secret_val),
        "CompiledJob job.pb must NEVER contain expanded secret values"
    );
    let pb_path = dir.join("edge_job.pb");
    fs::write(&pb_path, &pb_bytes).unwrap();

    // Missing env var -> config error exit code 2
    let missing = Command::new(deltaringd_bin())
        .args(["run", pb_path.to_str().unwrap()])
        .env_remove(secret_env_key)
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(2));

    // Present env var -> runs cleanly and exits 0
    let ok_pb = Command::new(deltaringd_bin())
        .args(["run", pb_path.to_str().unwrap()])
        .env(secret_env_key, secret_val)
        .output()
        .unwrap();
    assert!(ok_pb.status.success(), "job.pb failed: {}", String::from_utf8_lossy(&ok_pb.stderr));
    let pb_sum: JobExitSummary = serde_json::from_str(String::from_utf8_lossy(&ok_pb.stdout).trim()).unwrap();
    assert_eq!(pb_sum.sink_committed_rows, 6);
    assert!(dst_pb.join(secret_val).join("metadata").exists());
}

fn build_stateful_vwap_stage(ckpt_dir: &Path, pipeline_id: u32, table_ord: u32) -> RingTransformStage {
    let ring_dir = ckpt_dir.join("ring").join(format!("t{table_ord}"));
    let fjall_dir = ring_dir.join("fjall");
    let store = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024).unwrap());
    let ops: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(CausalVwapCartridge::new())];
    let rt = DeterministicRingRuntime::new(None, ops, Some("vwap_factor".into())).with_mode_b(store);
    let coord = CheckpointCoordinator::new(&ring_dir, pipeline_id);
    RingTransformStage::new(pipeline_id, table_ord, true, rt, Some(coord)).with_schema_probe(Box::new(|s| {
        let mut fields: Vec<Arc<Field>> = s.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("vwap_factor", DataType::Float64, true)));
        Ok(Arc::new(Schema::new_with_metadata(fields, s.metadata().clone())))
    }))
}

#[test]
fn real_window1_and_window2_child_kill_stateful_ring_recovery() {
    if let Ok(mode) = std::env::var("DR_CRASH_CHILD_MODE") {
        let src_dir = PathBuf::from(std::env::var("DR_CRASH_SRC").unwrap());
        let dst_dir = PathBuf::from(std::env::var("DR_CRASH_DST").unwrap());
        let ckpt_dir = PathBuf::from(std::env::var("DR_CRASH_CKPT").unwrap());
        let tid = TableId::new("default", "ticks");
        let mut src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&src_dir).unwrap()), tid.clone()).unwrap().with_pk_columns(vec!["id".into()]);
        let committer = SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(&dst_dir).unwrap()), "default.ticks", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], committer);
        let mut ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut stage = build_stateful_vwap_stage(&ckpt_dir, 77, 1);

        // Run Epoch 1 cleanly (1st split) via snapshot runner with split_target_rows=1 and CrashAfterSplits(1)
        let cfg = SyncRunnerConfig {
            pipeline_id: 77,
            table_ord: 1,
            read_mode: ReadMode::FullSnapshot,
            write_mode: WriteMode::Append,
            split_target_rows: 1,
            fault_hook: deltaring_connector::SyncFaultHook::CrashAfterSplits(1),
            ..Default::default()
        };
        let _ = run_table_snapshot_sync_with_options(
            &mut src,
            &tid,
            &mut sink,
            &mut ckpt_store,
            None,
            &cfg,
            SnapshotRunOptions { transform: Some(&mut stage), ..Default::default() },
        );

        // Now manually drive Epoch 2 into exact Window-1 or Window-2 and pause for real Child::kill()!
        let mut ckpt = ckpt_store.load().unwrap().unwrap();
        let src_spec = src.table_spec(&tid).unwrap();
        let prev_cur = ckpt.state.table_progress.get(&tid.canonical_key()).unwrap().split_cursor.clone();
        let (split2, cur2) = src.next_split(&src_spec, prev_cur.as_ref(), 1).unwrap().unwrap();
        let qbs: Vec<_> = src.read_split(&src_spec, &split2).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        let cbs: Vec<_> = qbs.into_iter().map(ChangelogBatch::from_deltaring).collect();

        let transformed = stage.transform_and_stage_epoch(&tid, 2, &cbs).unwrap();
        assert!(transformed.staged_ring.is_some(), "stateful stage must write manifest_staged_e2.json");

        if mode == "window1" {
            // Crash BEFORE sync_manifest.json is saved!
            println!("READY_FOR_KILL");
            std::thread::sleep(Duration::from_secs(30));
            return;
        }

        // Window-2: commit sink AND persist sync_manifest.json (table_epoch = 2), crash BEFORE publish_staged_epoch!
        let label = deltaring_connector::deterministic_txn_label(77, 1, 2);
        sink.begin_epoch(&label, 2, WriteMode::Append).unwrap();
        for cb in &transformed.batches {
            sink.write_op(deltaring_connector::SinkWriteOp::Append(&cb.batch.payload)).unwrap();
        }
        let tok = sink.prepare_epoch(&label, 2).unwrap();
        let rec = sink.commit_epoch(&tok).unwrap();
        ckpt.table_epochs.insert(tid.canonical_key(), 2);
        ckpt.iron_ledger.source_rows += transformed.ring_ledger.source_rows;
        ckpt.iron_ledger.sink_committed_rows += rec.physical_rows_written;
        ckpt.state.table_progress.insert(
            tid.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits,
                split_cursor: Some(cur2),
                inflight_splits: vec![split2],
                high_fence: None,
                committed_cursor: None,
            },
        );
        ckpt_store.save(&ckpt).unwrap();
        println!("READY_FOR_KILL");
        std::thread::sleep(Duration::from_secs(30));
        return;
    }

    // Parent orchestrator: seed 2 Iceberg files (2 splits), compute reference, then test Window-1 & Window-2 Child::kill()!
    let base = ScopedTempDir::new("deltaringd_window1_window2_kill");
    let src_dir = base.join("src");
    append_iceberg_snapshot(
        &src_dir, "default.ticks", 1, 1000,
        make_ticks_batch(&[1, 2], &["BTC", "BTC"], &[100.0, 200.0], &[1.0, 3.0]),
    );
    append_iceberg_snapshot(
        &src_dir, "default.ticks", 2, 2000,
        make_ticks_batch(&[3, 4], &["BTC", "BTC"], &[300.0, 500.0], &[4.0, 2.0]),
    );

    let run_to_completion = |dst_dir: &Path, ckpt_dir: &Path| -> Vec<f64> {
        let tid = TableId::new("default", "ticks");
        let mut src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&src_dir).unwrap()), tid.clone()).unwrap().with_pk_columns(vec!["id".into()]);
        let committer = SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(dst_dir).unwrap()), "default.ticks", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], committer);
        let mut ckpt_store = FsSyncCheckpointStore::new(ckpt_dir).unwrap();
        let mut stage = build_stateful_vwap_stage(ckpt_dir, 77, 1);
        let cfg = SyncRunnerConfig {
            pipeline_id: 77,
            table_ord: 1,
            read_mode: ReadMode::FullSnapshot,
            write_mode: WriteMode::Append,
            split_target_rows: 1,
            ..Default::default()
        };
        let (rep, stopped) = run_table_snapshot_sync_with_options(
            &mut src,
            &tid,
            &mut sink,
            &mut ckpt_store,
            None,
            &cfg,
            SnapshotRunOptions { transform: Some(&mut stage), ..Default::default() },
        )
        .unwrap();
        assert!(!stopped);
        assert_eq!(rep.iron_ledger.source_rows, 4);
        assert_eq!(rep.iron_ledger.sink_committed_rows, 4);
        assert!(rep.iron_ledger.verify_conservation().is_ok());

        // Verify staged manifest cleaned up & min_group_epoch() == committed_epoch == 2!
        let ring_dir = ckpt_dir.join("ring").join("t1");
        assert!(!ring_dir.join("manifest_staged_e2.json").exists());
        let m: deltaring_ring::CheckpointManifest =
            serde_json::from_slice(&fs::read(ring_dir.join("manifest.json")).unwrap()).unwrap();
        assert_eq!(m.committed_epoch, 2);
        assert_eq!(m.min_group_epoch(), 2);

        let mut vwaps = Vec::new();
        for b in read_all_iceberg_batches(dst_dir, "default", "ticks") {
            let col = b.column_by_name("vwap_factor").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..col.len() {
                vwaps.push(col.value(i));
            }
        }
        vwaps
    };

    let ref_vwaps = run_to_completion(&base.join("ref_dst"), &base.join("ref_ckpt"));
    assert_eq!(ref_vwaps.len(), 4);

    for mode in ["window1", "window2"] {
        let dst_dir = base.join(format!("{mode}_dst"));
        let ckpt_dir = base.join(format!("{mode}_ckpt"));
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "real_window1_and_window2_child_kill_stateful_ring_recovery", "--nocapture"])
            .env("DR_CRASH_CHILD_MODE", mode)
            .env("DR_CRASH_SRC", &src_dir)
            .env("DR_CRASH_DST", &dst_dir)
            .env("DR_CRASH_CKPT", &ckpt_dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn crash child");

        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).unwrap();
            assert!(n > 0, "crash child ({mode}) exited before READY_FOR_KILL");
            if line.contains("READY_FOR_KILL") {
                break;
            }
        }
        child.kill().expect("OS Child::kill()");
        let _ = child.wait();

        assert!(
            ckpt_dir.join("ring").join("t1").join("manifest_staged_e2.json").exists(),
            "{mode} must leave staged ring manifest on disk at kill point"
        );
        let recovered_vwaps = run_to_completion(&dst_dir, &ckpt_dir);
        let ref_bits: Vec<u64> = ref_vwaps.iter().map(|v| v.to_bits()).collect();
        let rec_bits: Vec<u64> = recovered_vwaps.iter().map(|v| v.to_bits()).collect();
        assert_eq!(rec_bits, ref_bits, "{mode} Child::kill() recovery must be 100% bit-exact");
    }
}

#[test]
fn real_graceful_stop_trigger_resume_and_sub_5ms_wasm_hot_reload_rollback() {
    let dir = ScopedTempDir::new("deltaringd_stop_and_wasm_reload");
    let src_dir = dir.join("src");
    let dst_dir = dir.join("dst");
    let ckpt_dir = dir.join("ckpt");
    fs::create_dir_all(&ckpt_dir).unwrap();

    for i in 1..=6i64 {
        append_iceberg_snapshot(
            &src_dir, "default.ticks", i as u64, i * 1000,
            make_ticks_batch(&[i], &["BTC"], &[10.0 * i as f64], &[1.0]),
        );
    }

    // 1. Pre-drop consume-once `stop.trigger` -> `deltaringd run` cleanly consumes it and exits 130!
    fs::write(ckpt_dir.join("stop.trigger"), b"").unwrap();
    let job_yaml = dir.join("stop_job.yaml");
    fs::write(
        &job_yaml,
        format!(
            r#"version: 1
name: stop_resume_job
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: ticks
  pk_columns: [id]
sink:
  kind: iceberg
  path: "{}"
  table_name: ticks_out
state:
  checkpoint_dir: "{}"
limits:
  split_target_rows: 1
"#,
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    let stopped = Command::new(deltaringd_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(stopped.status.code(), Some(130), "expected exit 130 on stop.trigger");
    assert!(!ckpt_dir.join("stop.trigger").exists(), "stop.trigger must be consume-once");
    let st: JobStatus = serde_json::from_slice(&fs::read(ckpt_dir.join("status.json")).unwrap()).unwrap();
    assert_eq!(st.state, JobRunState::Interrupted);

    // Restart resumes cleanly -> exit 0, all 6 rows committed!
    let resumed = Command::new(deltaringd_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(resumed.status.success(), "resume failed: {}", String::from_utf8_lossy(&resumed.stderr));
    let sum: JobExitSummary = serde_json::from_str(String::from_utf8_lossy(&resumed.stdout).trim()).unwrap();
    assert_eq!(sum.sink_committed_rows, 6);

    // 2. Real `< 5ms` live Wasm hot-reload via `reload.trigger` + invalid Wasm rollback preserving v1!
    let wat_path = dir.join("live_factor.wat");
    fs::write(&wat_path, wat_multiplier("2.0")).unwrap();
    let engine = Arc::new(WasmRuntimeEngine::new().unwrap());
    let v1 = engine.prepare_module(&fs::read(&wat_path).unwrap()).unwrap();
    let cfg = WasmSandboxConfig {
        input_column: "price".into(),
        output_column: "scaled".into(),
        ..Default::default()
    };
    let cart = HotSwappableWasmCartridge::new(cfg, v1).unwrap();
    let handle = cart.hot_swap_handle();
    let rt = DeterministicRingRuntime::new(None, vec![Box::new(cart)], Some("scaled".into()));
    let wat_clone = wat_path.clone();
    let eng_clone = Arc::clone(&engine);
    let handle_clone = handle.clone();
    let mut stage = RingTransformStage::new(9, 1, false, rt, None).with_wasm_reload(
        handle.generation(),
        Box::new(move || {
            let bytes = fs::read(&wat_clone).map_err(deltaring_connector::ConnectorError::Io)?;
            let compiled = eng_clone.prepare_module(&bytes)
                .map_err(|e| deltaring_connector::ConnectorError::InvalidInput(e.to_string()))?;
            eng_clone.validate_plugin(&compiled, 64 * 1024 * 1024, DEFAULT_BASE_FUEL)
                .map_err(|e| deltaring_connector::ConnectorError::InvalidInput(e.to_string()))?;
            let swap_t0 = Instant::now();
            let gen = handle_clone
                .try_hot_swap(compiled)
                .map_err(|e| deltaring_connector::ConnectorError::InvalidInput(e.to_string()))?;
            assert!(swap_t0.elapsed() < Duration::from_millis(5), "atomic hot_swap must be < 5ms");
            Ok(gen)
        }),
    );

    let tid = TableId::new("default", "ticks");
    let make_cb = |px: f64| {
        let rb = make_ticks_batch(&[1], &["BTC"], &[px], &[1.0]);
        let db = deltaring_core::DeltaBatch::try_new(
            deltaring_core::FrameEnvelope::new_data(9, 1, 0, 1, 1000, 1, 1), rb, None, None,
        ).unwrap();
        ChangelogBatch::from_deltaring(db)
    };
    let signals = JobControlSignals::new(Some(ckpt_dir.clone()));

    // Epoch 1: v1 (2.0x)
    let e1 = stage.transform_and_stage_epoch(&tid, 1, &[make_cb(10.0)]).unwrap();
    assert_eq!(e1.batches[0].batch.payload.column_by_name("scaled").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), 20.0);

    // Invalid Wasm + reload.trigger -> reload rejected, v1 preserved!
    fs::write(&wat_path, b"(module (invalid syntax").unwrap();
    fs::write(ckpt_dir.join("reload.trigger"), b"").unwrap();
    assert!(signals.take_reload().unwrap());
    assert!(!ckpt_dir.join("reload.trigger").exists());
    assert!(stage.reload_wasm().is_err(), "corrupt Wasm must fail reload without swapping");
    assert_eq!(stage.wasm_generation(), 1);
    let e2 = stage.transform_and_stage_epoch(&tid, 2, &[make_cb(10.0)]).unwrap();
    assert_eq!(e2.batches[0].batch.payload.column_by_name("scaled").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), 20.0);

    // Valid v2 (10.0x) + reload.trigger -> atomic swap succeeds (< 5ms) -> gen=2!
    fs::write(&wat_path, wat_multiplier("10.0")).unwrap();
    fs::write(ckpt_dir.join("reload.trigger"), b"").unwrap();
    assert!(signals.take_reload().unwrap());
    assert_eq!(stage.reload_wasm().unwrap(), Some(2));
    assert_eq!(stage.wasm_generation(), 2);
    let e3 = stage.transform_and_stage_epoch(&tid, 3, &[make_cb(10.0)]).unwrap();
    assert_eq!(e3.batches[0].batch.payload.column_by_name("scaled").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0), 100.0);
}

struct QueueCdcStream(VecDeque<CdcEvent>);

impl MultiplexedCdcStream for QueueCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.0.pop_front())
    }
    fn ack_cursor(&mut self, _min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        Ok(())
    }
}

#[test]
fn real_multitable_cdc_only_stateful_transform_table2_ordinal_restart_and_live_ddl_transform_schema() {
    // 0. TablesFilter enforces `namespaces` filter cleanly
    let ns_filter = TablesFilter {
        namespaces: Some(vec!["app".into()]),
        include: vec!["*".into()],
        exclude: Vec::new(),
    };
    assert!(ns_filter.matches(&TableId::new("app", "orders")));
    assert!(!ns_filter.matches(&TableId::new("other", "orders")));

    // 1. P0 #1 Regression: Multi-table CdcOnly with stateful transform targeting table #2 across restart!
    let dir = ScopedTempDir::new("deltaringd_p0_regressions");
    let ckpt_dir = dir.join("ckpt_t2");
    let fjall_dir = ckpt_dir.join("fjall");
    let dst_t1 = dir.join("dst_t1");
    let dst_t2 = dir.join("dst_t2");
    let t1 = TableId::new("public", "t1");
    let t2 = TableId::new("public", "t2");
    let spec1 = TableSpec::new(t1.clone(), ticks_schema(), vec!["id".into()]);
    let spec2 = TableSpec::new(t2.clone(), ticks_schema(), vec!["id".into()]);

    let mk_data = |xid: u64, tbl: &TableId, lsn: u64, id: i64, px: f64, vol: f64| {
        let rb = make_ticks_batch(&[id], &["BTC"], &[px], &[vol]);
        let db = deltaring_core::DeltaBatch::try_new(
            deltaring_core::FrameEnvelope::new_data(88, 1, 0, lsn, lsn as i64 * 1000, 1, 1),
            rb, None, None,
        ).unwrap();
        CdcEvent::Data { xid: Some(xid), table: tbl.clone(), cursor: OpaqueCursor::from_u64(lsn), batch: ChangelogBatch::from_deltaring(db) }
    };

    // Session 1: allocate ordinals via driver.allocate_table_ordinal BEFORE building transform on t2!
    {
        let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut driver = MultiTableVoqDriver::new(88, SourceCapabilities::default(), VoqConfig::default(), fjall, ckpt_store).unwrap();

        let ord1 = driver.allocate_table_ordinal(&t1);
        let ord2 = driver.allocate_table_ordinal(&t2);
        assert_eq!((ord1, ord2), (1, 2));

        let sink1 = Box::new(SyncIcebergTransactionalSink::new(
            t1.clone(), vec!["id".into()], SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(&dst_t1).unwrap()), "public.t1", Vec::new()).unwrap(),
        ));
        let sink2 = Box::new(SyncIcebergTransactionalSink::new(
            t2.clone(), vec!["id".into()], SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(&dst_t2).unwrap()), "public.t2", Vec::new()).unwrap(),
        ));
        let stage2 = build_stateful_vwap_stage(&ckpt_dir, 88, ord2);
        driver.register_table_sink_with_transform(spec1.clone(), sink1, WriteMode::Upsert, None).unwrap();
        driver.register_table_sink_with_transform(spec2.clone(), sink2, WriteMode::Upsert, Some(Box::new(stage2))).unwrap();

        let mut cdc = QueueCdcStream(VecDeque::from([
            CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(10), commit_ts_ms: 1000 },
            mk_data(1, &t1, 11, 1, 50.0, 1.0),
            mk_data(1, &t2, 12, 1, 100.0, 1.0),
            CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(13), commit_ts_ms: 1000 },
        ]));
        let rep = driver.step_cdc_round(&mut cdc, 32).unwrap();
        assert_eq!(rep.table_epochs_committed, 2);
        assert!(!ckpt_dir.join("ring").join("t1").exists());
        assert!(ckpt_dir.join("ring").join("t2").join("manifest.json").exists());
    }

    // Session 2 (restart): t2 re-allocates ord=2, reconciles ring/t2/ cleanly, and preserves running VWAP!
    {
        let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024).unwrap());
        let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
        let mut driver = MultiTableVoqDriver::new(88, SourceCapabilities::default(), VoqConfig::default(), fjall, ckpt_store).unwrap();

        let ord1 = driver.allocate_table_ordinal(&t1);
        let ord2 = driver.allocate_table_ordinal(&t2);
        assert_eq!((ord1, ord2), (1, 2));

        let sink1 = Box::new(SyncIcebergTransactionalSink::new(
            t1.clone(), vec!["id".into()], SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(&dst_t1).unwrap()), "public.t1", Vec::new()).unwrap(),
        ));
        let sink2 = Box::new(SyncIcebergTransactionalSink::new(
            t2.clone(), vec!["id".into()], SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(&dst_t2).unwrap()), "public.t2", Vec::new()).unwrap(),
        ));
        let stage2 = build_stateful_vwap_stage(&ckpt_dir, 88, ord2);
        driver.register_table_sink_with_transform(spec1, sink1, WriteMode::Upsert, None).unwrap();
        driver.register_table_sink_with_transform(spec2, sink2, WriteMode::Upsert, Some(Box::new(stage2))).unwrap();

        let mut cdc = QueueCdcStream(VecDeque::from([
            CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(20), commit_ts_ms: 2000 },
            mk_data(2, &t2, 21, 2, 300.0, 3.0),
            CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(22), commit_ts_ms: 2000 },
        ]));
        let rep = driver.step_cdc_round(&mut cdc, 32).unwrap();
        assert_eq!(rep.table_epochs_committed, 1);

        let m: deltaring_ring::CheckpointManifest =
            serde_json::from_slice(&fs::read(ckpt_dir.join("ring").join("t2").join("manifest.json")).unwrap()).unwrap();
        assert_eq!(m.committed_epoch, 2);
        assert_eq!(m.min_group_epoch(), 2);
    }

    // Verify t2 Iceberg output has continuous stateful VWAP across restart: row1=100.0, row2=(100*1+300*3)/4=250.0!
    let mut t2_vwaps = Vec::new();
    for b in read_all_iceberg_batches(&dst_t2, "public", "t2") {
        let col = b.column_by_name("vwap_factor").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..col.len() {
            t2_vwaps.push(col.value(i));
        }
    }
    t2_vwaps.sort_by(|a, b| a.total_cmp(b));
    assert_eq!(t2_vwaps, vec![100.0, 250.0]);

    // 2. P0 #2 Regression: Live `SchemaChanged` & `complete_async_ddl` preserve active Wasm transform column!
    let ddl_ckpt = dir.join("ckpt_ddl");
    let ddl_fjall = ddl_ckpt.join("fjall");
    let ddl_dst = dir.join("dst_ddl");
    let tid = TableId::new("public", "orders");
    let s_v1 = ticks_schema();
    let s_v2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let s_v3 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("note", DataType::Utf8View, true),
        Field::new("region", DataType::Utf8View, true),
    ]));

    let engine = WasmRuntimeEngine::new().unwrap();
    let plugin = engine.prepare_module(wat_multiplier("2.0").as_bytes()).unwrap();
    let wcart = HotSwappableWasmCartridge::new(
        WasmSandboxConfig { input_column: "price".into(), output_column: "scaled".into(), ..Default::default() },
        plugin,
    ).unwrap();
    let rt = DeterministicRingRuntime::new(None, vec![Box::new(wcart)], Some("scaled".into()));
    let wasm_stage = RingTransformStage::new(99, 1, false, rt, None).with_schema_probe(Box::new(|s| {
        let mut fields: Vec<Arc<Field>> = s.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("scaled", DataType::Float64, true)));
        Ok(Arc::new(Schema::new_with_metadata(fields, s.metadata().clone())))
    }));

    let fjall2: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&ddl_fjall, 4 * 1024 * 1024).unwrap());
    let ckpt_store2 = FsSyncCheckpointStore::new(&ddl_ckpt).unwrap();
    let mut driver2 = MultiTableVoqDriver::new(99, SourceCapabilities::default(), VoqConfig::default(), fjall2, ckpt_store2).unwrap();
    let sink_ddl = Box::new(SyncIcebergTransactionalSink::new(
        tid.clone(), vec!["id".into()], SyncIcebergV2Committer::open_or_create(Arc::new(LocalFsBackend::open_or_create(&ddl_dst).unwrap()), "public.orders", Vec::new()).unwrap(),
    ));
    driver2
        .register_table_sink_with_transform(
            TableSpec::new(tid.clone(), Arc::clone(&s_v1), vec!["id".into()]),
            sink_ddl,
            WriteMode::Upsert,
            Some(Box::new(wasm_stage)),
        )
        .unwrap();

    // Live `SchemaChanged` adding `note`, followed by post-DDL Data row!
    let rb_v2 = RecordBatch::try_new(
        Arc::clone(&s_v2),
        vec![
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(StringViewArray::from(vec!["ETH"])),
            Arc::new(Float64Array::from(vec![200.0])),
            Arc::new(Float64Array::from(vec![2.0])),
            Arc::new(StringViewArray::from(vec![Some("evolved")])),
        ],
    ).unwrap();
    let db_v2 = deltaring_core::DeltaBatch::try_new(
        deltaring_core::FrameEnvelope::new_data(99, 1, 0, 2, 2000, 2, 1), rb_v2, None, None,
    ).unwrap();
    let mut cdc2 = QueueCdcStream(VecDeque::from([
        CdcEvent::SchemaChanged {
            xid: None,
            table: tid.clone(),
            new_spec: TableSpec::new(tid.clone(), Arc::clone(&s_v2), vec!["id".into()]),
            cursor: OpaqueCursor::from_u64(100),
        },
        CdcEvent::Begin { xid: 10, cursor: OpaqueCursor::from_u64(101), commit_ts_ms: 2000 },
        CdcEvent::Data { xid: Some(10), table: tid.clone(), cursor: OpaqueCursor::from_u64(102), batch: ChangelogBatch::from_deltaring(db_v2) },
        CdcEvent::Commit { xid: 10, cursor: OpaqueCursor::from_u64(103), commit_ts_ms: 2000 },
    ]));
    let rep2a = driver2.step_cdc_round(&mut cdc2, 32).unwrap();
    assert_eq!(rep2a.ddl_evolutions_applied, 1);
    let rep2b = driver2.step_cdc_round(&mut cdc2, 32).unwrap();
    assert_eq!(rep2b.table_epochs_committed, 1);

    // Live `complete_async_ddl` adding `region`, followed by post-DDL Data row!
    driver2.pause_table_for_async_ddl(&tid).unwrap();
    driver2
        .complete_async_ddl(&tid, TableSpec::new(tid.clone(), Arc::clone(&s_v3), vec!["id".into()]))
        .unwrap();
    let rb_v3 = RecordBatch::try_new(
        Arc::clone(&s_v3),
        vec![
            Arc::new(Int64Array::from(vec![11])),
            Arc::new(StringViewArray::from(vec!["SOL"])),
            Arc::new(Float64Array::from(vec![300.0])),
            Arc::new(Float64Array::from(vec![3.0])),
            Arc::new(StringViewArray::from(vec![Some("async_ok")])),
            Arc::new(StringViewArray::from(vec![Some("us-east")])),
        ],
    ).unwrap();
    let db_v3 = deltaring_core::DeltaBatch::try_new(
        deltaring_core::FrameEnvelope::new_data(99, 1, 0, 3, 3000, 3, 1), rb_v3, None, None,
    ).unwrap();
    let mut cdc3 = QueueCdcStream(VecDeque::from([
        CdcEvent::Begin { xid: 11, cursor: OpaqueCursor::from_u64(200), commit_ts_ms: 3000 },
        CdcEvent::Data { xid: Some(11), table: tid.clone(), cursor: OpaqueCursor::from_u64(201), batch: ChangelogBatch::from_deltaring(db_v3) },
        CdcEvent::Commit { xid: 11, cursor: OpaqueCursor::from_u64(202), commit_ts_ms: 3000 },
    ]));
    let rep3 = driver2.step_cdc_round(&mut cdc3, 32).unwrap();
    assert_eq!(rep3.table_epochs_committed, 1);

    // Read back real SyncIcebergV2Source verifying BOTH evolved DDL columns AND Wasm `scaled` survived!
    let batches = read_all_iceberg_batches(&ddl_dst, "public", "orders");
    let mut seen: Vec<(i64, Option<String>, Option<String>, f64)> = Vec::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let notes = b.column_by_name("note").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let regions = b.column_by_name("region").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let scaled = b.column_by_name("scaled").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..b.num_rows() {
            seen.push((
                ids.value(i),
                (!notes.is_null(i)).then(|| notes.value(i).to_string()),
                (!regions.is_null(i)).then(|| regions.value(i).to_string()),
                scaled.value(i),
            ));
        }
    }
    seen.sort_by_key(|r| r.0);
    assert_eq!(
        seen,
        vec![
            (10, Some("evolved".into()), None, 400.0),
            (11, Some("async_ok".into()), Some("us-east".into()), 600.0),
        ]
    );
}
