//! Round 14 P0-1 & P1-1 Subprocess E2E Regressions for `deltaring dlq replay`.
//!
//! Verifies:
//! 1. Temporal DLQ round-trip (`Date32`, `Timestamp(Microsecond, None)`, `Timestamp(Microsecond, UTC)`,
//!    `Time64(Microsecond)`) succeeds with BOTH raw integer epochs from `record_batch_row_to_json`
//!    AND ISO-8601 strings — zero bounce-back!
//! 2. `transform.privacy` bit-exact parity between live `deltaring run` and `deltaring dlq replay`:
//!    `hmac_int64` on `Int64`/`Int32`, `numeric_perturb` on `Int64`/`Decimal128(10, 2)`, and
//!    `NewColumnPolicy::MaskDefault` on undeclared `Int64`/`Int32`/`Float64`/`Date32`/`Boolean`!
//! 3. P1-1 schema-less `Files` sink (`inspect_table == Ok(None)`) with `transform.privacy`
//!    type-changing (`Int32 -> Int64`, `Int64 -> Utf8View`), nullability-relaxing (`redact_null`
//!    on `NOT NULL`), and non-injective PK mask (`constant` on PK `id`) commits all rows without
//!    bounce-back or PK collapse!

#![forbid(unsafe_code)]

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    record_batch_row_to_json, SourceMetadata, SplitEnumerator, SplitReader, TableId,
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

fn read_all_iceberg_batches(root: &Path, ns: &str, name: &str) -> Vec<RecordBatch> {
    let tid = TableId::new(ns, name);
    let mut src = SyncIcebergV2Source::open(
        Arc::new(LocalFsBackend::open_existing(root).unwrap()),
        tid.clone(),
    )
    .unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let mut cur = None;
    let mut out = Vec::new();
    while let Some((split, next)) = src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for item in src.read_split(&spec, &split).unwrap() {
            out.push(item.unwrap().payload);
        }
        cur = Some(next);
    }
    out
}

fn collect_parquet_files(dir: &Path, out: &mut Vec<PathBuf>) {
    if !dir.is_dir() {
        return;
    }
    for ent in fs::read_dir(dir).unwrap() {
        let p = ent.unwrap().path();
        if p.is_dir() {
            collect_parquet_files(&p, out);
        } else if p.extension().and_then(|e| e.to_str()) == Some("parquet") {
            out.push(p);
        }
    }
}

#[test]
fn r14_p0_1_dlq_replay_roundtrips_temporal_columns_epoch_and_iso8601() {
    let dir = ScopedTempDir::new("r14_p0_1_temporal_e2e");
    let src_dir = dir.join("src_iceberg");
    let dst_dir = dir.join("dst_iceberg");
    let ckpt_dir = dir.join("ckpt");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d32", DataType::Date32, false),
        Field::new("ts_naive", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("ts_utc", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("t64_us", DataType::Time64(TimeUnit::Microsecond), false),
    ]));
    let seed_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Date32Array::from(vec![19723])),
            Arc::new(TimestampMicrosecondArray::from(vec![1_704_067_200_123_456])),
            Arc::new(TimestampMicrosecondArray::from(vec![1_704_067_200_654_321]).with_timezone("UTC")),
            Arc::new(Time64MicrosecondArray::from(vec![45_296_789_123])),
        ],
    )
    .unwrap();
    let mut committer = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.events",
        Vec::new(),
    )
    .unwrap();
    committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_000, batches: std::slice::from_ref(&seed_rb) })
        .unwrap();

    let job_yaml = dir.join("temporal_job.yaml");
    fs::write(
        &job_yaml,
        format!(
            "version: 1\nname: r14_temporal_dlq\npipeline_id: 71\nread_mode: full_snapshot\nwrite_mode: append\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: events\n  pk_columns: [id]\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  table_name: events\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    // 1. Initial live run writes row 1
    let run_out = Command::new(deltaring_bin()).args(["run", job_yaml.to_str().unwrap()]).output().unwrap();
    assert!(run_out.status.success(), "run failed: {}", String::from_utf8_lossy(&run_out.stderr));

    // 2. Build replay JSONL containing BOTH:
    //    - row 2 serialized via real `record_batch_row_to_json` (raw integer epochs for Date32/Timestamp/Time64)
    //    - row 3 hand-authored with ISO-8601 strings
    let row2_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Date32Array::from(vec![19724])),
            Arc::new(TimestampMicrosecondArray::from(vec![1_704_153_600_111_222])),
            Arc::new(TimestampMicrosecondArray::from(vec![1_704_153_600_333_444]).with_timezone("UTC")),
            Arc::new(Time64MicrosecondArray::from(vec![3_661_000_500])),
        ],
    )
    .unwrap();
    let row2_json = record_batch_row_to_json(&row2_rb, 0);
    let row3_json = r#"{"id":3,"d32":"2024-01-03","ts_naive":"2024-01-03T01:02:03.456789","ts_utc":"2024-01-03T00:00:00Z","t64_us":"01:02:03.456789"}"#;
    let replay_jsonl = dir.join("temporal_replay.jsonl");
    fs::write(&replay_jsonl, format!("{row2_json}\n{row3_json}\n")).unwrap();

    let rep = Command::new(deltaring_bin())
        .args([
            "dlq", "replay",
            "--job", job_yaml.to_str().unwrap(),
            "--input", replay_jsonl.to_str().unwrap(),
            "--table", "default.events",
            "--json",
        ])
        .output()
        .unwrap();
    assert!(
        rep.status.success(),
        "temporal dlq replay failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rep.stdout),
        String::from_utf8_lossy(&rep.stderr)
    );
    let rj: serde_json::Value = serde_json::from_slice(&rep.stdout).unwrap();
    assert_eq!(rj["replayed_rows"].as_u64(), Some(2));
    assert_eq!(rj["remaining_dlq_rows"].as_u64(), Some(0));
    assert_eq!(rj["ledger_balanced"].as_bool(), Some(true));

    // Verify all 3 rows landed with bit-exact temporal values!
    let batches = read_all_iceberg_batches(&dst_dir, "default", "events");
    let mut by_id = std::collections::BTreeMap::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let d32 = b.column_by_name("d32").unwrap().as_any().downcast_ref::<Date32Array>().unwrap();
        let tsn = b.column_by_name("ts_naive").unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        let tsu = b.column_by_name("ts_utc").unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        let t64 = b.column_by_name("t64_us").unwrap().as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
        for r in 0..b.num_rows() {
            by_id.insert(ids.value(r), (d32.value(r), tsn.value(r), tsu.value(r), t64.value(r)));
        }
    }
    assert_eq!(by_id.len(), 3);
    assert_eq!(by_id[&2], (19724, 1_704_153_600_111_222, 1_704_153_600_333_444, 3_661_000_500));
    assert_eq!(by_id[&3], (19725, 1_704_243_723_456_789, 1_704_240_000_000_000, 3_723_456_789));
}

#[test]
fn r14_p0_1_dlq_replay_privacy_hmac_int64_perturb_and_mask_default_match_live_run_bit_exact() {
    let dir = ScopedTempDir::new("r14_p0_1_priv_parity");
    let src_dir = dir.join("src_iceberg");
    let dst_dir = dir.join("dst_iceberg");
    let ckpt_dir = dir.join("ckpt");
    let key_env = "DR_R14_PRIV_PARITY_KEY";
    let key_val = ["ephem", "r14", "parity", "0123456789abcdef"].join("_");

    // Declared: [id, k32, score, amt]; Undeclared (MaskDefault!): u_i64, u_i32, u_f64, u_dt, u_bool
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k32", DataType::Int32, false),
        Field::new("score", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(10, 2), false),
        Field::new("u_i64", DataType::Int64, true),
        Field::new("u_i32", DataType::Int32, true),
        Field::new("u_f64", DataType::Float64, true),
        Field::new("u_dt", DataType::Date32, true),
        Field::new("u_bool", DataType::Boolean, true),
    ]));
    let seed_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![42])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(Int64Array::from(vec![10_000])),
            Arc::new(Decimal128Array::from(vec![12345]).with_precision_and_scale(10, 2).unwrap()),
            Arc::new(Int64Array::from(vec![Some(9001)])),
            Arc::new(Int32Array::from(vec![Some(303)])),
            Arc::new(Float64Array::from(vec![Some(99.5)])),
            Arc::new(Date32Array::from(vec![Some(19723)])),
            Arc::new(BooleanArray::from(vec![Some(true)])),
        ],
    )
    .unwrap();
    let mut committer = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.txns",
        Vec::new(),
    )
    .unwrap();
    committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_000, batches: std::slice::from_ref(&seed_rb) })
        .unwrap();

    let job_yaml = dir.join("priv_parity.yaml");
    fs::write(
        &job_yaml,
        format!(
            "version: 1\nname: r14_priv_parity\npipeline_id: 72\nread_mode: full_snapshot\nwrite_mode: append\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: txns\n  pk_columns: [id]\n\
transform:\n  privacy:\n    key: \"${{ENV:{key_env}}}\"\n    default_domain: pii\n    new_column_policy: mask_default\n    declared_columns:\n      default.txns: [id, k32, score, amt]\n    rules:\n      default.txns:\n        - column: id\n          kind: hmac_int64\n        - column: k32\n          kind: hmac_int64\n        - column: score\n          kind: numeric_perturb\n          max_pct: 0.05\n        - column: amt\n          kind: numeric_perturb\n          max_pct: 0.05\n\
sink:\n  kind: iceberg\n  path: \"{}\"\n  table_name: txns\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&src_dir),
            yaml_path(&dst_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    // 1. Live `deltaring run` commits row 0
    let run_out = Command::new(deltaring_bin())
        .args(["run", job_yaml.to_str().unwrap()])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(run_out.status.success(), "live run failed: {}", String::from_utf8_lossy(&run_out.stderr));

    // 2. Replay the EXACT SAME source row JSON via `deltaring dlq replay --input`!
    let replay_jsonl = dir.join("replay_same_row.jsonl");
    fs::write(&replay_jsonl, format!("{}\n", record_batch_row_to_json(&seed_rb, 0))).unwrap();
    let rep_out = Command::new(deltaring_bin())
        .args([
            "dlq", "replay",
            "--job", job_yaml.to_str().unwrap(),
            "--input", replay_jsonl.to_str().unwrap(),
            "--table", "default.txns",
            "--json",
        ])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(
        rep_out.status.success(),
        "privacy dlq replay failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rep_out.stdout),
        String::from_utf8_lossy(&rep_out.stderr)
    );
    let rj: serde_json::Value = serde_json::from_slice(&rep_out.stdout).unwrap();
    assert_eq!(rj["replayed_rows"].as_u64(), Some(1));
    assert_eq!(rj["remaining_dlq_rows"].as_u64(), Some(0));

    // 3. Compare live-run row vs replayed row: EVERY column MUST be 100% BIT-IDENTICAL!
    let batches = read_all_iceberg_batches(&dst_dir, "default", "txns");
    let mut rows = Vec::new();
    for b in batches {
        let id = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let k32 = b.column_by_name("k32").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let score = b.column_by_name("score").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let amt = b.column_by_name("amt").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let u_i64 = b.column_by_name("u_i64").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let u_i32 = b.column_by_name("u_i32").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let u_f64 = b.column_by_name("u_f64").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let u_dt = b.column_by_name("u_dt").unwrap().as_any().downcast_ref::<Date32Array>().unwrap();
        let u_bool = b.column_by_name("u_bool").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
        for r in 0..b.num_rows() {
            rows.push((
                id.value(r),
                k32.value(r),
                score.value(r),
                amt.value(r),
                (!u_i64.is_null(r)).then(|| u_i64.value(r)),
                (!u_i32.is_null(r)).then(|| u_i32.value(r)),
                u_f64.is_null(r),
                u_dt.is_null(r),
                u_bool.is_null(r),
            ));
        }
    }
    assert_eq!(rows.len(), 2, "must have 1 live row + 1 replayed row");
    assert_ne!(rows[0].0, 42, "id must be HMAC-masked");
    assert_ne!(rows[0].1, 7, "k32 must be HMAC-masked");
    assert!(rows[0].4.is_some() && rows[0].4 != Some(9001), "undeclared u_i64 must be HmacInt64-masked");
    assert!(rows[0].5.is_some() && rows[0].5 != Some(303), "undeclared u_i32 must be HmacInt64-masked");
    assert!(rows[0].6 && rows[0].7 && rows[0].8, "undeclared Float64/Date32/Boolean must be RedactNull");
    assert_eq!(
        rows[0], rows[1],
        "replayed privacy row MUST be bit-identical to live deltaring run (no HMAC/perturb/MaskDefault drift!)"
    );
}

#[test]
fn r14_p1_1_dlq_replay_schemaless_files_sink_applies_output_table_spec_and_strips_non_injective_pk() {
    let dir = ScopedTempDir::new("r14_p1_1_files_sink");
    let src_dir = dir.join("src_iceberg");
    let out_dir = dir.join("out_files");
    let ckpt_dir = dir.join("ckpt");
    let key_env = "DR_R14_P1_1_PRIV_KEY";
    let key_val = ["ephem", "r14", "p11", "fedcba9876543210"].join("_");

    // Source has NOT NULL PK `id: Int64`, NOT NULL `code: Int32`, NOT NULL `note: Utf8View`.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("code", DataType::Int32, false),
        Field::new("note", DataType::Utf8View, false),
    ]));
    let seed_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(Int32Array::from(vec![100, 200])),
            Arc::new(StringViewArray::from(vec!["secret_a", "secret_b"])),
        ],
    )
    .unwrap();
    let mut committer = SyncIcebergV2Committer::open_or_create(
        Arc::new(LocalFsBackend::open_or_create(&src_dir).unwrap()),
        "default.items",
        Vec::new(),
    )
    .unwrap();
    committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_000, batches: std::slice::from_ref(&seed_rb) })
        .unwrap();

    // Privacy rules:
    // - `id` (PK, Int64 -> Utf8View via `constant: "ANON"`, non-injective -> PK MUST be stripped!)
    // - `code` (Int32 -> Int64 via `hmac_int64`, type-changing!)
    // - `note` (NOT NULL -> nullable via `redact_null`!)
    // Target: schema-less `files` sink where `inspect_table` returns `Ok(None)`, under `write_mode: upsert`!
    let job_yaml = dir.join("files_priv.yaml");
    fs::write(
        &job_yaml,
        format!(
            "version: 1\nname: r14_p1_1_files\npipeline_id: 73\nread_mode: full_snapshot\nwrite_mode: upsert\n\
source:\n  kind: iceberg\n  path: \"{}\"\n  namespace: default\n  table: items\n  pk_columns: [id]\n\
transform:\n  privacy:\n    key: \"${{ENV:{key_env}}}\"\n    default_domain: pii\n    rules:\n      default.items:\n        - column: id\n          kind: constant\n          value: \"ANON\"\n        - column: code\n          kind: hmac_int64\n        - column: note\n          kind: redact_null\n\
sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
state:\n  checkpoint_dir: \"{}\"\n",
            yaml_path(&src_dir),
            yaml_path(&out_dir),
            yaml_path(&ckpt_dir),
        ),
    )
    .unwrap();

    let replay_jsonl = dir.join("items_replay.jsonl");
    fs::write(
        &replay_jsonl,
        format!("{}\n{}\n", record_batch_row_to_json(&seed_rb, 0), record_batch_row_to_json(&seed_rb, 1)),
    )
    .unwrap();

    let rep = Command::new(deltaring_bin())
        .args([
            "dlq", "replay",
            "--job", job_yaml.to_str().unwrap(),
            "--input", replay_jsonl.to_str().unwrap(),
            "--table", "default.items",
            "--json",
        ])
        .env(key_env, &key_val)
        .output()
        .unwrap();
    assert!(
        rep.status.success(),
        "schemaless files dlq replay failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&rep.stdout),
        String::from_utf8_lossy(&rep.stderr)
    );
    let rj: serde_json::Value = serde_json::from_slice(&rep.stdout).unwrap();
    assert_eq!(rj["replayed_rows"].as_u64(), Some(2), "both rows must commit (no PK collapse or DLQ bounce!)");
    assert_eq!(rj["remaining_dlq_rows"].as_u64(), Some(0));
    assert_eq!(rj["ledger_balanced"].as_bool(), Some(true));

    // Read written Parquet output and verify transformed types, nullability, and zero PK collapse!
    let mut pq_files = Vec::new();
    collect_parquet_files(&out_dir, &mut pq_files);
    assert!(!pq_files.is_empty(), "expected output Parquet files in {}", out_dir.display());
    let mut total_rows = 0usize;
    for p in pq_files {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&p).unwrap())
            .unwrap()
            .build()
            .unwrap();
        for batch in reader {
            let b = batch.unwrap();
            let id_col = b.column_by_name("id").unwrap();
            assert!(
                matches!(id_col.data_type(), DataType::Utf8 | DataType::Utf8View),
                "masked id must be string, got {:?}",
                id_col.data_type()
            );
            let code_col = b.column_by_name("code").unwrap();
            assert_eq!(code_col.data_type(), &DataType::Int64, "hmac_int64 must widen Int32 -> Int64");
            let code_arr = code_col.as_any().downcast_ref::<Int64Array>().unwrap();
            let note_col = b.column_by_name("note").unwrap();
            for r in 0..b.num_rows() {
                assert_ne!(code_arr.value(r), 100);
                assert_ne!(code_arr.value(r), 200);
                assert!(note_col.is_null(r), "redact_null on NOT NULL note must produce NULL");
            }
            total_rows += b.num_rows();
        }
    }
    assert_eq!(total_rows, 2, "non-injective constant PK mask MUST strip PK so both rows survive Upsert!");
}
