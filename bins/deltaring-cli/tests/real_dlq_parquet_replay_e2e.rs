//! 100% REAL Zero-Mock OS Subprocess E2E Tests for Rolling Zstd Parquet DLQ & Replay (`B3.1–B3.2`).
//!
//! Exercises:
//! 1. Real Wasm-trap DLQ routing dirty rows to `<checkpoint_dir>/dlq/dlq_p*_t*_e*.parquet`
//!    with secret redaction via `redact_secrets` before write.
//! 2. Disk-quota rotation (`state.max_dlq_bytes`) proving exact Iron Ledger accounting conservation:
//!    `live_parquet_rows + ckpt.rotated_dlq_rows == ckpt.iron_ledger.aux_dlq_rows`.
//! 3. Real `deltaring dlq list`, `dlq export` (JSONL / CSV / Parquet), live-daemon Fjall OS lock
//!    rejection on `dlq replay`, fixed `--input` replay committing idempotently to sink Iceberg
//!    with balanced 5-term Iron Ledger, and `dlq_index.json` double-replay guard.

#![forbid(unsafe_code)]

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    acquire_daemon_lock, count_parquet_rows, list_dlq_parquet_files, read_dlq_records,
    FsSyncCheckpointStore, JobExitSummary, SourceMetadata, SplitEnumerator, SplitReader,
    SyncCheckpointStore, TableId,
};
use deltaring_connectors::{
    IcebergCommitRequest, LocalFsBackend, SyncIcebergV2Committer, SyncIcebergV2Source,
};
use deltaring_state::ScopedTempDir;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn deltaring_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaring"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn wat_reject_negative_amount() -> &'static str {
    r#"(module (memory (export "memory") 2) (global $bump (mut i32) (i32.const 1024))
      (func (export "deltaring_abi_version") (result i32) (i32.const 1))
      (func (export "deltaring_alloc") (param $len i32) (result i32) (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
        (local.get $ptr))
      (func (export "deltaring_process_f64") (param $in i32) (param $z i32) (param $valid i32)
        (param $out i32) (param $dlq i32) (param $len i32) (result i32) (local $i i32) (local $v f64)
        (block $done (loop $lp (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
          (local.set $v (f64.load (i32.add (local.get $in) (i32.shl (local.get $i) (i32.const 3)))))
          (if (f64.lt (local.get $v) (f64.const 0.0))
            (then (i32.store8 (i32.add (local.get $dlq) (local.get $i)) (i32.const 1)))
            (else (f64.store (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3))) (local.get $v))))
          (local.set $i (i32.add (local.get $i) (i32.const 1))) (br $lp))) (i32.const 0)))"#
}

fn read_iceberg_row_count(root: &Path, ns: &str, name: &str) -> usize {
    let tid = TableId::new(ns, name);
    let mut src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(root).unwrap()), tid.clone()).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let mut cur = None;
    let mut total = 0usize;
    while let Some((split, next)) = src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for item in src.read_split(&spec, &split).unwrap() {
            total += item.unwrap().num_rows();
        }
        cur = Some(next);
    }
    total
}

#[test]
fn real_dlq_parquet_replay_e2e() {
    let dir = ScopedTempDir::new("dlq_parquet_replay_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_dir = dir.join("dst_iceberg");
    let ckpt_dir = dir.join("ckpt_dlq");
    let wat_path = dir.join("guard_positive.wat");
    fs::write(&wat_path, wat_reject_negative_amount()).unwrap();

    // Seed 5 Iceberg source snapshots (5 distinct splits -> 5 epochs -> 5 rolling DLQ Parquet files!).
    // Include an ephemeral secret token inside memo to prove secret redaction before writing Parquet!
    let secret_env = "DR_DLQ_TEST_WEBHOOK_SECRET";
    let secret_val = "tok_ephemeral_secret_never_leak_777";
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("memo", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let mut src_committer = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.ledger",
        Vec::new(),
    )
    .unwrap();
    for ep in 1..=5u64 {
        let base_id = (ep as i64) * 10;
        let b = RecordBatch::try_new(
            Arc::clone(&src_schema),
            vec![
                Arc::new(Int64Array::from(vec![base_id, base_id + 1])),
                Arc::new(StringViewArray::from(vec![
                    format!("good_ep_{ep}"),
                    format!("bad_ep_{ep}_{secret_val}_{}", "X".repeat(256)),
                ])),
                Arc::new(Float64Array::from(vec![100.0, -(ep as f64) * 10.0])),
            ],
        )
        .unwrap();
        let bs = [b];
        src_committer
            .commit_epoch(&IcebergCommitRequest {
                epoch_id: ep,
                committed_at_ms: (ep as i64) * 1_000,
                batches: &bs,
            })
            .unwrap();
    }

    // Set `max_dlq_bytes: 4096` (minimum legal quota) so older Parquet DLQ files rotate out!
    let job_yaml = dir.join("dlq_job.yaml");
    fs::write(
        &job_yaml,
        format!(
            r#"version: 1
name: dlq_rotation_job
pipeline_id: 51
read_mode: full_snapshot
write_mode: append
source:
  kind: iceberg
  path: "{}"
  namespace: default
  table: ledger
  pk_columns: [id]
transform:
  wasm:
    path: "{}"
    input_column: amount
    output_column: checked_amount
sink:
  kind: iceberg
  path: "{}"
  table_name: ledger
limits:
  split_target_rows: 1
observability:
  webhook_auth_header: "${{ENV:{secret_env}}}"
state:
  checkpoint_dir: "{}"
  max_dlq_bytes: 4096
"#,
            yaml_path(&src_dir),
            yaml_path(&wat_path),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    // 1. Run job -> 5 good rows committed + 5 negative-amount rows routed to rolling Zstd Parquet DLQ!
    let run_out = Command::new(deltaring_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .env(secret_env, secret_val)
        .output()
        .expect("run dlq job");
    assert!(
        run_out.status.success(),
        "deltaring run failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&run_out.stdout),
        String::from_utf8_lossy(&run_out.stderr)
    );
    let summary: JobExitSummary = serde_json::from_slice(&run_out.stdout).unwrap();
    assert_eq!(summary.source_rows, 10);
    assert_eq!(summary.sink_committed_rows, 5);
    assert_eq!(summary.aux_dlq_rows, 5);
    assert!(summary.ledger_balanced);

    // 2. Verify rolling Parquet DLQ files, quota rotation, secret redaction, and exact conservation!
    let dlq_dir = ckpt_dir.join("dlq");
    let files = list_dlq_parquet_files(&dlq_dir).unwrap();
    assert!(!files.is_empty(), "must retain at least the newest DLQ Parquet file");
    let live_parquet_rows: u64 = files.iter().map(|f| count_parquet_rows(f).unwrap()).sum();
    let ckpt = FsSyncCheckpointStore::new(&ckpt_dir).unwrap().load().unwrap().unwrap();
    assert_eq!(
        live_parquet_rows + ckpt.rotated_dlq_rows,
        ckpt.iron_ledger.aux_dlq_rows,
        "live_parquet_rows ({live_parquet_rows}) + rotated_dlq_rows ({}) MUST equal aux_dlq_rows ({})",
        ckpt.rotated_dlq_rows,
        ckpt.iron_ledger.aux_dlq_rows
    );
    assert!(
        ckpt.rotated_dlq_rows >= 1,
        "max_dlq_bytes=4096 across 5 Parquet DLQ files must rotate at least 1 oldest file"
    );

    let live_records = read_dlq_records(&dlq_dir, None, None, None, None).unwrap();
    assert_eq!(live_records.len() as u64, live_parquet_rows);
    for rec in &live_records {
        assert_eq!(rec.error_code, "WasmTrap");
        assert!(
            !rec.raw_payload.contains(secret_val),
            "secret MUST be redacted before writing Parquet DLQ: {}",
            rec.raw_payload
        );
        assert!(rec.raw_payload.contains("***"), "expected *** redaction marker in {}", rec.raw_payload);
    }

    // 3. Test real `deltaring dlq list` and `deltaring dlq export` (jsonl, csv, parquet).
    let list_out = Command::new(deltaring_bin())
        .args(["dlq", "list", job_yaml.to_str().unwrap(), "--json"])
        .env(secret_env, secret_val)
        .output()
        .unwrap();
    assert!(list_out.status.success(), "dlq list failed: {}", String::from_utf8_lossy(&list_out.stderr));
    let listed: Vec<serde_json::Value> = serde_json::from_slice(&list_out.stdout).unwrap();
    assert_eq!(listed.len(), live_records.len());

    let out_jsonl = dir.join("export.jsonl");
    let out_csv = dir.join("export.csv");
    let out_pq = dir.join("export.parquet");
    for (fmt, p) in [("jsonl", &out_jsonl), ("csv", &out_csv), ("parquet", &out_pq)] {
        let ex = Command::new(deltaring_bin())
            .args(["dlq", "export", dlq_dir.to_str().unwrap(), "--format", fmt, "-o", p.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(ex.status.success(), "dlq export {fmt} failed: {}", String::from_utf8_lossy(&ex.stderr));
        assert!(p.is_file());
    }
    assert_eq!(fs::read_to_string(&out_jsonl).unwrap().lines().count(), live_records.len());
    assert_eq!(fs::read_to_string(&out_csv).unwrap().lines().count(), live_records.len() + 1);
    let pq_reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&out_pq).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let pq_rows: usize = pq_reader.map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(pq_rows, live_records.len());

    // 4. Live-daemon OS kernel lock check: holding `<ckpt>/daemon.lock` open MUST block `dlq replay`!
    let live_lock = acquire_daemon_lock(&ckpt_dir).unwrap();
    let locked_replay = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", job_yaml.to_str().unwrap(), "--json"])
        .env(secret_env, secret_val)
        .output()
        .unwrap();
    assert!(!locked_replay.status.success(), "dlq replay must reject when live daemon holds Fjall lock");
    let locked_err = String::from_utf8_lossy(&locked_replay.stderr);
    assert!(
        locked_err.contains("locked") || locked_err.contains("already running"),
        "expected lock error, got: {locked_err}"
    );
    drop(live_lock);

    // 5. Fix payload values in JSONL and replay via `--input`!
    let fixed_jsonl = dir.join("fixed_rows.jsonl");
    let fixed_lines: String = live_records
        .iter()
        .map(|r| {
            let mut v: serde_json::Value = serde_json::from_str(&r.raw_payload).unwrap();
            v["amount"] = serde_json::json!(42.0);
            v["checked_amount"] = serde_json::json!(42.0);
            let mut rec = r.clone();
            rec.raw_payload = v.to_string();
            serde_json::to_string(&rec).unwrap()
        })
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(&fixed_jsonl, fixed_lines).unwrap();

    let rows_before = read_iceberg_row_count(&dst_dir, "default", "ledger");
    let rep1 = Command::new(deltaring_bin())
        .args([
            "dlq", "replay",
            "--job", job_yaml.to_str().unwrap(),
            "--input", fixed_jsonl.to_str().unwrap(),
            "--json",
        ])
        .env(secret_env, secret_val)
        .output()
        .unwrap();
    assert!(
        rep1.status.success(),
        "dlq replay --input failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rep1.stdout),
        String::from_utf8_lossy(&rep1.stderr)
    );
    let rep1_json: serde_json::Value = serde_json::from_slice(&rep1.stdout).unwrap();
    assert_eq!(rep1_json["replayed_rows"].as_u64(), Some(live_parquet_rows));
    assert_eq!(rep1_json["remaining_dlq_rows"].as_u64(), Some(0));
    assert_eq!(rep1_json["ledger_balanced"].as_bool(), Some(true));
    assert_eq!(
        read_iceberg_row_count(&dst_dir, "default", "ledger"),
        rows_before + (live_parquet_rows as usize)
    );

    // 6. Direct DLQ-dir replay + `dlq_index.json` double-replay guard!
    let rep2 = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", job_yaml.to_str().unwrap(), "--json"])
        .env(secret_env, secret_val)
        .output()
        .unwrap();
    assert!(rep2.status.success(), "direct replay failed: {}", String::from_utf8_lossy(&rep2.stderr));
    let j2: serde_json::Value = serde_json::from_slice(&rep2.stdout).unwrap();
    assert_eq!(j2["replayed_rows"].as_u64(), Some(live_parquet_rows));
    assert_eq!(j2["skipped_already_replayed"].as_u64(), Some(0));

    // Second direct replay without --force MUST skip all already-replayed epochs via dlq_index.json!
    let rep3 = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", job_yaml.to_str().unwrap(), "--json"])
        .env(secret_env, secret_val)
        .output()
        .unwrap();
    assert!(rep3.status.success(), "second replay failed: {}", String::from_utf8_lossy(&rep3.stderr));
    let j3: serde_json::Value = serde_json::from_slice(&rep3.stdout).unwrap();
    assert_eq!(j3["replayed_rows"].as_u64(), Some(0));
    assert_eq!(j3["skipped_already_replayed"].as_u64(), Some(live_parquet_rows));
}
