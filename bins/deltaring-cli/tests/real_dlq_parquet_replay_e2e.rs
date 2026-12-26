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

fn wat_abs_amount() -> &'static str {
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
          (f64.store (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3))) (f64.abs (local.get $v)))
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

    // 6. E-P1-1: Direct DLQ-dir replay of unfixed PreTransform negative-amount rows MUST re-run
    //    `transform.wasm` and reject them again (zero Wasm bypass!), then succeed after fixing `.wat`
    //    and enforce `dlq_index.json` double-replay guard!
    let rep_unfixed = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", job_yaml.to_str().unwrap(), "--json"])
        .env(secret_env, secret_val)
        .output()
        .unwrap();
    assert!(!rep_unfixed.status.success(), "unfixed PreTransform Wasm DLQ replay must not bypass Wasm");
    let j_unfixed: serde_json::Value = serde_json::from_slice(&rep_unfixed.stdout).unwrap();
    assert_eq!(j_unfixed["replayed_rows"].as_u64(), Some(0));
    assert_eq!(j_unfixed["remaining_dlq_rows"].as_u64(), Some(live_parquet_rows));

    // Hot-fix the Wasm transform to normalize negative amounts (`f64.abs`), then replay directly!
    fs::write(&wat_path, wat_abs_amount()).unwrap();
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

#[test]
fn e_p1_1_mixed_pre_and_post_transform_and_legacy_dlq_replay_e2e() {
    use deltaring_connector::{
        write_structured_dlq_parquet, DlqOriginStage, DlqRecordRow, StructuredDlqBatch,
    };
    use deltaring_core::DlqErrorCode;

    let dir = ScopedTempDir::new("e_p1_1_mixed_replay_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_dir = dir.join("dst_iceberg");
    let ckpt_dir = dir.join("ckpt");
    let key_env = "DR_E_P1_1_MIXED_KEY";
    let key_val = ["ephem", "ep11", "mixed", "0123456789abcdef"].join("_");

    // Source `default.orders`: (id: Int64, amt: Int64).
    // Transform: SQL computes `amt * 2 AS amt`, privacy turns `id: Int64 -> Utf8View` (`hmac_token`)!
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Int64, false),
    ]));
    let seed_rb = RecordBatch::try_new(
        Arc::clone(&src_schema),
        vec![Arc::new(Int64Array::from(vec![10])), Arc::new(Int64Array::from(vec![5]))],
    )
    .unwrap();
    let mut src_committer = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.orders",
        Vec::new(),
    )
    .unwrap();
    src_committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_000,
            batches: std::slice::from_ref(&seed_rb),
        })
        .unwrap();

    let job_yaml = dir.join("mixed_job.yaml");
    fs::write(
        &job_yaml,
        format!(
            "version: 1\nname: e_p1_1_mixed\npipeline_id: 81\nread_mode: full_snapshot\nwrite_mode: append\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: orders\n  pk_columns: [id]\n\
transform:\n  table: default.orders\n  sql: \"SELECT id, amt * 2 AS amt FROM orders\"\n  privacy:\n    key: \"${{ENV:{key_env}}}\"\n    default_domain: pii\n    rules:\n      default.orders:\n        - column: id\n          kind: hmac_token\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  table_name: orders\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    // 1. Live run produces 1 transformed row: (id: Utf8View = HMAC(10), amt = 10).
    let run_out = Command::new(deltaring_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(run_out.status.success(), "live run failed: {}", String::from_utf8_lossy(&run_out.stderr));

    let read_dst_rows = || -> Vec<(String, i64)> {
        let tid = TableId::new("default", "orders");
        let mut s = SyncIcebergV2Source::open(
            Arc::new(LocalFsBackend::open_existing(&dst_dir).unwrap()),
            tid.clone(),
        )
        .unwrap();
        let sp = s.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut out = Vec::new();
        while let Some((spl, next)) = s.next_split(&sp, cur.as_ref(), 4096).unwrap() {
            for b in s.read_split(&sp, &spl).unwrap() {
                let p = b.unwrap().payload;
                let ids = p.column_by_name("id").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                let amts = p.column_by_name("amt").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..p.num_rows() {
                    out.push((ids.value(r).to_string(), amts.value(r)));
                }
            }
            cur = Some(next);
        }
        out
    };
    let live_rows = read_dst_rows();
    assert_eq!(live_rows.len(), 1);
    let masked_id_10 = live_rows[0].0.clone();
    assert_ne!(masked_id_10, "10");
    assert_eq!(live_rows[0].1, 10, "SQL must double amt 5 -> 10");

    // 2. Write MIXED PreTransform (epoch 2: raw id=10, amt=7 -> must run SQL*2=14 & HMAC -> masked_id_10)
    //    + PostTransform (epoch 3: already-masked id="ALREADY_MASKED_99", amt=99 -> MUST decode
    //      against sink_spec.schema Utf8View & commit verbatim with ZERO double-masking or SQL*2!)
    let dlq_dir = ckpt_dir.join("dlq");
    let pre_rb = RecordBatch::try_new(
        Arc::clone(&src_schema),
        vec![Arc::new(Int64Array::from(vec![10])), Arc::new(Int64Array::from(vec![7]))],
    )
    .unwrap();
    let post_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8View, false),
        Field::new("amt", DataType::Int64, false),
    ]));
    let post_rb = RecordBatch::try_new(
        post_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["ALREADY_MASKED_99"])),
            Arc::new(Int64Array::from(vec![99])),
        ],
    )
    .unwrap();
    write_structured_dlq_parquet(
        &dlq_dir, 81, 1, 2,
        &[StructuredDlqBatch {
            table_name: "default.orders".into(), source_cursor: None, ts_unix_ms: 2_000,
            rows: pre_rb, row_codes: vec![DlqErrorCode::WasmTrap], row_columns: vec![None],
            dlq_stage: Some(DlqOriginStage::PreTransform),
        }],
        u64::MAX, &[],
    )
    .unwrap();
    write_structured_dlq_parquet(
        &dlq_dir, 81, 1, 3,
        &[StructuredDlqBatch {
            table_name: "default.orders".into(), source_cursor: None, ts_unix_ms: 3_000,
            rows: post_rb, row_codes: vec![DlqErrorCode::ConstraintViolation], row_columns: vec![None],
            dlq_stage: Some(DlqOriginStage::PostTransform),
        }],
        u64::MAX, &[],
    )
    .unwrap();

    let rep_mixed = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", job_yaml.to_str().unwrap(), "--json"])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(
        rep_mixed.status.success(),
        "mixed PreTransform + PostTransform replay failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rep_mixed.stdout),
        String::from_utf8_lossy(&rep_mixed.stderr)
    );
    let jm: serde_json::Value = serde_json::from_slice(&rep_mixed.stdout).unwrap();
    assert_eq!(jm["replayed_rows"].as_u64(), Some(2));
    assert_eq!(jm["remaining_dlq_rows"].as_u64(), Some(0));
    let after_mixed = read_dst_rows();
    assert_eq!(after_mixed.len(), 3);
    assert!(after_mixed.contains(&(masked_id_10.clone(), 14)), "PreTransform row must run SQL*2 (7->14) + HMAC once");
    assert!(after_mixed.contains(&("ALREADY_MASKED_99".into(), 99)), "PostTransform row must NOT double-mask or double-multiply!");

    // 3. Mixed `--input` JSONL with explicit dlq_stage succeeds identically; legacy None fails closed when transform.is_some()!
    let mixed_jsonl = dir.join("mixed_in.jsonl");
    let r_pre = DlqRecordRow {
        pipeline_id: 81, table_name: "default.orders".into(), table_ord: 1, epoch_id: 4,
        source_cursor: None, error_code: "WasmTrap".into(), error_column: None,
        raw_payload: "{\"id\":10,\"amt\":11}".into(), ts_unix_ms: 4_000,
        dlq_stage: Some("pre_transform".into()),
    };
    let r_post = DlqRecordRow {
        pipeline_id: 81, table_name: "default.orders".into(), table_ord: 1, epoch_id: 5,
        source_cursor: None, error_code: "ConstraintViolation".into(), error_column: None,
        raw_payload: "{\"id\":\"POST_JSONL_88\",\"amt\":88}".into(), ts_unix_ms: 5_000,
        dlq_stage: Some("post_transform".into()),
    };
    fs::write(
        &mixed_jsonl,
        format!("{}\n{}\n", serde_json::to_string(&r_pre).unwrap(), serde_json::to_string(&r_post).unwrap()),
    )
    .unwrap();
    let rep_jsonl = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", job_yaml.to_str().unwrap(), "--input", mixed_jsonl.to_str().unwrap(), "--json"])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(rep_jsonl.status.success(), "mixed JSONL replay failed: {}", String::from_utf8_lossy(&rep_jsonl.stderr));
    let after_jsonl = read_dst_rows();
    assert!(after_jsonl.contains(&(masked_id_10, 22)));
    assert!(after_jsonl.contains(&("POST_JSONL_88".into(), 88)));

    // 4. Legacy untagged (dlq_stage = None) MUST fail closed when transform.is_some(), and pass when transform.is_none()!
    let legacy_jsonl = dir.join("legacy_in.jsonl");
    let r_legacy = DlqRecordRow {
        pipeline_id: 81, table_name: "default.orders".into(), table_ord: 1, epoch_id: 6,
        source_cursor: None, error_code: "ParseError".into(), error_column: None,
        raw_payload: "{\"id\":\"LEG_1\",\"amt\":123}".into(), ts_unix_ms: 6_000,
        dlq_stage: None,
    };
    fs::write(&legacy_jsonl, format!("{}\n", serde_json::to_string(&r_legacy).unwrap())).unwrap();
    let rep_leg_fail = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", job_yaml.to_str().unwrap(), "--input", legacy_jsonl.to_str().unwrap()])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(!rep_leg_fail.status.success(), "legacy untagged DLQ row MUST fail closed when transform is configured");

    // Same ckpt_dir & pipeline_id (81) with transform removed -> next table epoch is fresh in Iceberg!
    let plain_yaml = dir.join("plain_job.yaml");
    fs::write(
        &plain_yaml,
        format!(
            "version: 1\nname: e_p1_1_mixed\npipeline_id: 81\nread_mode: full_snapshot\nwrite_mode: append\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: orders\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  table_name: orders\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&dst_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();
    let rep_leg_ok = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", plain_yaml.to_str().unwrap(), "--input", legacy_jsonl.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(
        rep_leg_ok.status.success(),
        "legacy untagged DLQ row must succeed when transform.is_none(): {}",
        String::from_utf8_lossy(&rep_leg_ok.stderr)
    );
    assert!(read_dst_rows().contains(&("LEG_1".into(), 123)));
}

#[test]
fn r3e_p1_1_live_in_ring_dlq_provenance_no_double_mask_no_4x_and_in_transform_refusal() {
    use arrow_array::Array;
    use deltaring_core::{DlqErrorCode, FrameEnvelope, LazyDlqBuilder};
    use deltaring_plan::{MaskRuleKind, PrivacyColumnRule, PrivacyMaskCartridge, PrivacyMaskConfig};
    use deltaring_ring::{EvalContext, OperatorCartridge};
    use deltaring_state::VNodeState;

    let dir = ScopedTempDir::new("r3e_p1_1_live_dlq_prov");
    let key_env = "DR_R3E_P1_1_PRIV_KEY";
    let key_val = ["ephem", "r3e", "p11", "0123456789abcdef"].join("_");

    // ---------------------------------------------------------------------
    // (a) Multi-column PrivacyMask fault: col1 (`email`) masked, col2 (`payload`) faults ->
    //     DLQ row stores UNMASKED `email` tagged `pre_transform`; replay masks ONCE (no double-mask!).
    // ---------------------------------------------------------------------
    let priv_src_dir = dir.join("priv_src");
    let priv_dst_dir = dir.join("priv_dst");
    let priv_ckpt_dir = dir.join("priv_ckpt");
    let priv_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, false),
        Field::new("payload", DataType::Utf8View, false),
    ]));
    let priv_rb = RecordBatch::try_new(
        Arc::clone(&priv_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringViewArray::from(vec!["alice@test.com", "alice@test.com", "bob@test.com"])),
            Arc::new(StringViewArray::from(vec![
                "{\"ssn\":\"111\"}",
                "{malformed_json",
                "{\"ssn\":\"333\"}",
            ])),
        ],
    )
    .unwrap();
    let mut priv_src_comm = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&priv_src_dir).unwrap()),
        "default.users",
        Vec::new(),
    )
    .unwrap();
    priv_src_comm
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_000,
            batches: std::slice::from_ref(&priv_rb),
        })
        .unwrap();

    let priv_yaml = dir.join("priv_job.yaml");
    fs::write(
        &priv_yaml,
        format!(
            "version: 1\nname: r3e_priv_dlq\npipeline_id: 91\nread_mode: full_snapshot\nwrite_mode: append\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: users\n  pk_columns: [id]\n\
transform:\n  table: default.users\n  privacy:\n    key: \"${{ENV:{key_env}}}\"\n    default_domain: pii\n    rules:\n      default.users:\n        - column: email\n          kind: hmac_token\n        - column: payload\n          kind: json_paths\n          paths:\n            - path: ssn\n              kind:\n                kind: redact_null\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  table_name: users\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&priv_src_dir),
            yaml_path(&priv_dst_dir),
            yaml_path(&priv_ckpt_dir),
        ),
    )
    .unwrap();

    let priv_run = Command::new(deltaring_bin())
        .args(["run", priv_yaml.to_str().unwrap()])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(
        priv_run.status.success(),
        "privacy run failed: {}",
        String::from_utf8_lossy(&priv_run.stderr)
    );
    let priv_dlq = read_dlq_records(&priv_ckpt_dir.join("dlq"), None, None, None, None).unwrap();
    assert_eq!(priv_dlq.len(), 1);
    assert_eq!(priv_dlq[0].dlq_stage.as_deref(), Some("pre_transform"));
    let dlq_json: serde_json::Value = serde_json::from_str(&priv_dlq[0].raw_payload).unwrap();
    assert_eq!(
        dlq_json["email"].as_str(),
        Some("alice@test.com"),
        "DLQ row MUST preserve unmodified raw email (not masked token!) for clean PreTransform replay"
    );

    // Fix malformed JSON payload in --input JSONL and replay; verify row 2 email equals row 1's single-masked token!
    let priv_fix = dir.join("priv_fix.jsonl");
    let mut fixed_rec = priv_dlq[0].clone();
    let mut v_fix = dlq_json;
    v_fix["payload"] = serde_json::json!("{\"ssn\":\"222\"}");
    fixed_rec.raw_payload = v_fix.to_string();
    fs::write(&priv_fix, format!("{}\n", serde_json::to_string(&fixed_rec).unwrap())).unwrap();

    let priv_rep = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", priv_yaml.to_str().unwrap(), "--input", priv_fix.to_str().unwrap(), "--json"])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(
        priv_rep.status.success(),
        "privacy replay failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&priv_rep.stdout),
        String::from_utf8_lossy(&priv_rep.stderr)
    );
    let read_priv_rows = || -> Vec<(i64, String)> {
        let tid = TableId::new("default", "users");
        let mut s = SyncIcebergV2Source::open(
            Arc::new(LocalFsBackend::open_existing(&priv_dst_dir).unwrap()),
            tid.clone(),
        )
        .unwrap();
        let sp = s.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut out = Vec::new();
        while let Some((spl, next)) = s.next_split(&sp, cur.as_ref(), 4096).unwrap() {
            for b in s.read_split(&sp, &spl).unwrap() {
                let p = b.unwrap().payload;
                let ids = p.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                let ems = p.column_by_name("email").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..p.num_rows() {
                    out.push((ids.value(r), ems.value(r).to_string()));
                }
            }
            cur = Some(next);
        }
        out
    };
    let priv_rows = read_priv_rows();
    let r1_email = priv_rows.iter().find(|(id, _)| *id == 1).unwrap().1.clone();
    let r2_email = priv_rows.iter().find(|(id, _)| *id == 2).unwrap().1.clone();
    assert_ne!(r1_email, "alice@test.com");
    assert_eq!(
        r2_email, r1_email,
        "replayed row 2 MUST match row 1's single-masked HMAC token (ZERO double-masking!)"
    );

    // ---------------------------------------------------------------------
    // (b) SQL projection fault (`amount * 2` + bad cast): DLQ stores original `amount=15` tagged
    //     `pre_transform`; replay produces `30` (2x), NEVER `60` (4x)!
    // ---------------------------------------------------------------------
    let sql_src_dir = dir.join("sql_src");
    let sql_dst_dir = dir.join("sql_dst");
    let sql_ckpt_dir = dir.join("sql_ckpt");
    let sql_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("raw_num", DataType::Utf8View, false),
    ]));
    let sql_rb = RecordBatch::try_new(
        Arc::clone(&sql_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![10, 15])),
            Arc::new(StringViewArray::from(vec!["5", "not_an_int"])),
        ],
    )
    .unwrap();
    let mut sql_src_comm = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&sql_src_dir).unwrap()),
        "default.orders",
        Vec::new(),
    )
    .unwrap();
    sql_src_comm
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_000,
            batches: std::slice::from_ref(&sql_rb),
        })
        .unwrap();

    let sql_yaml = dir.join("sql_job.yaml");
    fs::write(
        &sql_yaml,
        format!(
            "version: 1\nname: r3e_sql_dlq\npipeline_id: 92\nread_mode: full_snapshot\nwrite_mode: append\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: orders\n  pk_columns: [id]\n\
transform:\n  table: default.orders\n  sql: \"SELECT id, amount * 2 AS amount, CAST(raw_num AS BIGINT) AS parsed_num FROM orders\"\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  table_name: orders\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&sql_src_dir),
            yaml_path(&sql_dst_dir),
            yaml_path(&sql_ckpt_dir),
        ),
    )
    .unwrap();
    let sql_run = Command::new(deltaring_bin())
        .args(["run", sql_yaml.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(sql_run.status.success(), "sql run failed: {}", String::from_utf8_lossy(&sql_run.stderr));
    let sql_dlq = read_dlq_records(&sql_ckpt_dir.join("dlq"), None, None, None, None).unwrap();
    assert_eq!(sql_dlq.len(), 1);
    assert_eq!(sql_dlq[0].dlq_stage.as_deref(), Some("pre_transform"));
    let sql_dlq_json: serde_json::Value = serde_json::from_str(&sql_dlq[0].raw_payload).unwrap();
    assert_eq!(
        sql_dlq_json["amount"].as_i64(),
        Some(15),
        "DLQ row MUST store unmodified source amount=15 (never pre-doubled 30!)"
    );

    let sql_fix = dir.join("sql_fix.jsonl");
    let mut fixed_sql = sql_dlq[0].clone();
    let mut sv = sql_dlq_json;
    sv["raw_num"] = serde_json::json!("7");
    fixed_sql.raw_payload = sv.to_string();
    fs::write(&sql_fix, format!("{}\n", serde_json::to_string(&fixed_sql).unwrap())).unwrap();

    let sql_rep = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", sql_yaml.to_str().unwrap(), "--input", sql_fix.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(sql_rep.status.success(), "sql replay failed: {}", String::from_utf8_lossy(&sql_rep.stderr));
    let mut sql_out_rows = Vec::new();
    {
        let tid = TableId::new("default", "orders");
        let mut s = SyncIcebergV2Source::open(
            Arc::new(LocalFsBackend::open_existing(&sql_dst_dir).unwrap()),
            tid.clone(),
        )
        .unwrap();
        let sp = s.table_spec(&tid).unwrap();
        let mut cur = None;
        while let Some((spl, next)) = s.next_split(&sp, cur.as_ref(), 4096).unwrap() {
            for b in s.read_split(&sp, &spl).unwrap() {
                let p = b.unwrap().payload;
                let ids = p.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = p.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..p.num_rows() {
                    sql_out_rows.push((ids.value(r), amts.value(r)));
                }
            }
            cur = Some(next);
        }
    }
    assert!(sql_out_rows.contains(&(1, 20)));
    assert!(
        sql_out_rows.contains(&(2, 30)),
        "replayed SQL row 2 MUST have amount=30 (2x), NEVER 60 (4x)! got {sql_out_rows:?}"
    );

    // ---------------------------------------------------------------------
    // (c) SQL WHERE filter + fault (`filtered_rows > 0`) -> tagged `in_transform` & REFUSED fail-closed!
    // ---------------------------------------------------------------------
    let filt_src_dir = dir.join("filt_src");
    let filt_dst_dir = dir.join("filt_dst");
    let filt_ckpt_dir = dir.join("filt_ckpt");
    let filt_rb = RecordBatch::try_new(
        Arc::clone(&sql_schema),
        vec![
            Arc::new(Int64Array::from(vec![-1, 1, 2])),
            Arc::new(Int64Array::from(vec![5, 10, 15])),
            Arc::new(StringViewArray::from(vec!["1", "5", "not_an_int"])),
        ],
    )
    .unwrap();
    let mut filt_src_comm = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&filt_src_dir).unwrap()),
        "default.orders",
        Vec::new(),
    )
    .unwrap();
    filt_src_comm
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_000,
            batches: std::slice::from_ref(&filt_rb),
        })
        .unwrap();
    let filt_yaml = dir.join("filt_job.yaml");
    fs::write(
        &filt_yaml,
        format!(
            "version: 1\nname: r3e_filt_dlq\npipeline_id: 93\nread_mode: full_snapshot\nwrite_mode: append\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: orders\n  pk_columns: [id]\n\
transform:\n  table: default.orders\n  sql: \"SELECT id, amount * 2 AS amount, CAST(raw_num AS BIGINT) AS parsed_num FROM orders WHERE id > 0\"\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  table_name: orders\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&filt_src_dir),
            yaml_path(&filt_dst_dir),
            yaml_path(&filt_ckpt_dir),
        ),
    )
    .unwrap();
    let filt_run = Command::new(deltaring_bin())
        .args(["run", filt_yaml.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(filt_run.status.success(), "filt run failed: {}", String::from_utf8_lossy(&filt_run.stderr));
    let filt_dlq = read_dlq_records(&filt_ckpt_dir.join("dlq"), None, None, None, None).unwrap();
    assert_eq!(filt_dlq.len(), 1);
    assert_eq!(
        filt_dlq[0].dlq_stage.as_deref(),
        Some("in_transform"),
        "filtered batch with in-ring DLQ MUST be tagged 'in_transform'"
    );
    let filt_rep = Command::new(deltaring_bin())
        .args(["dlq", "replay", "--job", filt_yaml.to_str().unwrap(), "--json"])
        .output()
        .unwrap();
    assert!(
        !filt_rep.status.success(),
        "deltaring dlq replay MUST refuse in_transform rows fail-closed!"
    );
    let filt_err = String::from_utf8_lossy(&filt_rep.stderr);
    assert!(
        filt_err.contains("in_transform"),
        "expected explicit in_transform refusal error, got: {filt_err}"
    );
    assert_eq!(read_iceberg_row_count(&filt_dst_dir, "default", "orders"), 1);

    // ---------------------------------------------------------------------
    // (d) Chained PrivacyMaskCartridge with pre-DLQ'd row: HmacInt64 & NumericPerturb(Int64) skip with NULL!
    // ---------------------------------------------------------------------
    let mut cart = PrivacyMaskCartridge::new(PrivacyMaskConfig {
        key: key_val,
        default_domain: "pii".into(),
        rules: vec![
            PrivacyColumnRule { column: "id".into(), kind: MaskRuleKind::HmacInt64 { domain: None } },
            PrivacyColumnRule {
                column: "amount".into(),
                kind: MaskRuleKind::NumericPerturb { max_pct: 0.1, domain: None },
            },
        ],
    })
    .unwrap();
    let mut pre = LazyDlqBuilder::new(2);
    pre.mark_dirty(1, DlqErrorCode::CastOrNumericOverflow);
    let (mask, entries) = pre.finish();
    let mut db = deltaring_core::DeltaBatch::try_new(
        FrameEnvelope::new_data(94, 1, 0, 1, 100, 1, 2),
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("amount", DataType::Int64, false),
            ])),
            vec![Arc::new(Int64Array::from(vec![10, 20])), Arc::new(Int64Array::from(vec![100, 200]))],
        )
        .unwrap(),
        mask,
        None,
    )
    .unwrap();
    db.dlq_entries = entries;
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let mut vs = VNodeState::new(0);
    let masked_db = cart.process(&mut ctx, db, &mut vs).unwrap();
    let id_col = masked_db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let amt_col = masked_db.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert!(!id_col.is_null(0) && id_col.is_null(1), "HmacInt64 must emit NULL on dirty row 1");
    assert!(!amt_col.is_null(0) && amt_col.is_null(1), "NumericPerturb(Int64) must emit NULL on dirty row 1");
}
