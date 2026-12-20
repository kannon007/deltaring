//! Tier-1 Real `deltaring shadow-diff` CLI OS Subprocess E2E Suite (Commercial `C3`).
//!
//! Zero mocks:
//! 1. Runs real `deltaring run baseline.yaml` with stateful SQL (`ROW_NUMBER() = 1` dedup ->
//!    real Parquet + Fjall checkpoint) + Wasm + real loopback HTTP callout (`callout_l0.bin`);
//! 2. Snapshots EVERY byte of prod checkpoint dir and prod sink dir;
//! 3. Invokes real `deltaring shadow-diff` OS subprocesses proving:
//!    - Identical candidate -> exit `0`, `identical=true`, `0` drift;
//!    - Modified candidate (altered Wasm multiplier + SQL filter) -> exit `3` (`--fail-on-diff`),
//!      exact `row_count_delta`, `removed/changed` PK samples, numeric `min/max/sum` drift,
//!      `dlq_delta`, balanced 5-term Iron Ledgers;
//!    - Prod checkpoint byte-identical untouched, `0` prod sink writes, `0` HTTP requests;
//!    - Keyless `multiset_hash` mode (65,536-bucket fingerprint drift detection);
//!    - Live `daemon.lock` fail-fast (exit `2` without `--allow-live-snapshot-copy`, OK with it).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::acquire_daemon_lock;
use deltaring_state::ScopedTempDir;
use parquet::arrow::ArrowWriter;
use serde_json::Value;

fn deltaring_bin() -> &'static str {
    env!("CARGO_BIN_EXE_deltaring")
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

struct ScoringServer {
    addr: SocketAddr,
    requests: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl ScoringServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let (rq, st) = (Arc::clone(&requests), Arc::clone(&stop));
        let handle = thread::spawn(move || {
            while !st.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = Vec::new();
                        let mut tmp = [0u8; 4096];
                        let hdr_end = loop {
                            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") { break p; }
                            match s.read(&mut tmp) {
                                Ok(0) | Err(_) => break usize::MAX,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        };
                        if hdr_end == usize::MAX { continue; }
                        let head = String::from_utf8_lossy(&buf[..hdr_end]);
                        let cl: usize = head.lines().find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim().eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok()).flatten()
                        }).unwrap_or(0);
                        let mut body = buf[hdr_end + 4..].to_vec();
                        while body.len() < cl {
                            match s.read(&mut tmp) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => body.extend_from_slice(&tmp[..n]),
                            }
                        }
                        body.truncate(cl);
                        rq.fetch_add(1, Ordering::SeqCst);
                        let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                        let items = parsed.get("items").and_then(Value::as_array).cloned().unwrap_or_default();
                        let vals: Vec<f64> = items
                            .iter()
                            .map(|it| match it.get("sym").and_then(Value::as_str) {
                                Some("AAPL") => 2.0,
                                Some("NVDA") => 3.0,
                                _ => 1.5,
                            })
                            .collect();
                        let rb = serde_json::to_vec(&serde_json::json!({ "values": vals })).unwrap();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            rb.len()
                        );
                        let _ = s.write_all(resp.as_bytes());
                        let _ = s.write_all(&rb);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(2)),
                    Err(_) => break,
                }
            }
        });
        Self { addr, requests, stop, handle: Some(handle) }
    }

    fn url(&self) -> String { format!("http://{}/score", self.addr) }
}

impl Drop for ScoringServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn write_orders_parquet(path: &Path, ids: &[i64], syms: &[&str], ts: &[i64], prices: &[f64]) {
    if let Some(p) = path.parent() { fs::create_dir_all(p).unwrap(); }
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(syms.to_vec())),
            Arc::new(Int64Array::from(ts.to_vec())),
            Arc::new(Float64Array::from(prices.to_vec())),
        ],
    )
    .unwrap();
    let f = File::create(path).unwrap();
    let mut w = ArrowWriter::try_new(f, schema, None).unwrap();
    w.write(&rb).unwrap();
    w.close().unwrap();
}

fn wat_multiplier(mult: &str, trap_below: Option<&str>) -> String {
    let trap_check = match trap_below {
        Some(lim) => format!(
            "(if (f64.lt (local.get $v) (f64.const {lim})) (then (i32.store8 (i32.add (local.get $dlq) (local.get $i)) (i32.const 1))))"
        ),
        None => String::new(),
    };
    format!(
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
              {trap_check}
              (f64.store (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3)))
                (f64.mul (local.get $v) (f64.const {mult})))
              (local.set $i (i32.add (local.get $i) (i32.const 1))) (br $lp))) (i32.const 0)))"#
    )
}

fn snapshot_dir_bytes(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
        if !cur.exists() { return; }
        for ent in fs::read_dir(cur).unwrap() {
            let ent = ent.unwrap();
            let p = ent.path();
            if p.is_dir() {
                walk(base, &p, out);
            } else if p.is_file() {
                let rel = p.strip_prefix(base).unwrap().to_string_lossy().replace('\\', "/");
                out.insert(rel, fs::read(&p).unwrap());
            }
        }
    }
    let mut map = BTreeMap::new();
    walk(root, root, &mut map);
    map
}

#[test]
fn real_c3_shadow_diff_cli_subprocess_e2e() {
    let dir = ScopedTempDir::new("real_c3_shadow_diff_e2e");
    let srv = ScoringServer::start();

    let src_dir = dir.join("src_orders");
    let sink_dir = dir.join("prod_sink");
    let ckpt_dir = dir.join("prod_ckpt");
    let wat_v1 = dir.join("v1.wat");
    let wat_v2 = dir.join("v2.wat");
    fs::write(&wat_v1, wat_multiplier("2.0", None)).unwrap();
    fs::write(&wat_v2, wat_multiplier("3.0", Some("150.0"))).unwrap();

    // Seed production source parquet (includes duplicate id=1 so stateful ROW_NUMBER()=1 deduplicates!)
    write_orders_parquet(
        &src_dir.join("orders_01.parquet"),
        &[1, 1, 2, 3],
        &["AAPL", "AAPL", "NVDA", "MSFT"],
        &[100, 200, 250, 300],
        &[90.0, 100.0, 200.0, 300.0],
    );

    let make_job_yaml = |name: &str, wat_path: &Path| {
        format!(
            r#"version: 1
name: {name}
read_mode: full_snapshot
write_mode: upsert
source:
  kind: files
  path: "{}"
  format: parquet
  table: orders
  pk_columns: [id]
transform:
  sql: "SELECT id, sym, ts, price, risk_mult FROM (SELECT id, sym, ts, price, risk_mult, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM orders) WHERE rn = 1"
  callout:
    url: "{}"
    input_columns: [sym]
    output_column: risk_mult
    output_type: float64
  wasm:
    path: "{}"
    input_column: price
    output_column: wasm_out
sink:
  kind: files
  path: "{}"
  format: parquet
state:
  checkpoint_dir: "{}"
"#,
            yaml_path(&src_dir),
            srv.url(),
            yaml_path(wat_path),
            yaml_path(&sink_dir),
            yaml_path(&ckpt_dir),
        )
    };

    let base_yaml = dir.join("baseline.yaml");
    let cand_yaml = dir.join("candidate.yaml");
    fs::write(&base_yaml, make_job_yaml("prod_baseline", &wat_v1)).unwrap();
    fs::write(&cand_yaml, make_job_yaml("prod_candidate", &wat_v2)).unwrap();

    // 1. Run real baseline `deltaring run` -> creates real prod checkpoint (Parquet + Fjall) + callout_l0.bin
    let run_out = Command::new(deltaring_bin())
        .args(["run", base_yaml.to_str().unwrap()])
        .output()
        .expect("spawn deltaring run");
    assert!(
        run_out.status.success(),
        "baseline deltaring run failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&run_out.stdout),
        String::from_utf8_lossy(&run_out.stderr)
    );
    assert!(ckpt_dir.join("sync_manifest.json").is_file());
    assert!(ckpt_dir.join("ring").join("t1").join("manifest.json").is_file());
    assert!(ckpt_dir.join("callout_l0.bin").is_file());
    assert!(srv.requests.load(Ordering::SeqCst) >= 1);

    // Snapshot prod checkpoint & prod sink byte-for-byte BEFORE shadow-diff; reset HTTP counter to 0!
    let prod_ckpt_before = snapshot_dir_bytes(&ckpt_dir);
    let prod_sink_before = snapshot_dir_bytes(&sink_dir);
    srv.requests.store(0, Ordering::SeqCst);

    // Write fresh replay sample parquet (ts > baseline so stateful ROW_NUMBER() updates id=1,2, adds id=4)
    let sample_pq = dir.join("sample.parquet");
    write_orders_parquet(
        &sample_pq,
        &[1, 2, 4],
        &["AAPL", "NVDA", "MSFT"],
        &[400, 450, 500],
        &[120.0, 220.0, 320.0],
    );

    // 2. Identical candidate -> exit 0, identical=true, 0 drift, 0 HTTP calls, 0 prod writes
    let id_out = Command::new(deltaring_bin())
        .args([
            "shadow-diff",
            "--baseline", base_yaml.to_str().unwrap(),
            "--candidate", base_yaml.to_str().unwrap(),
            "--snapshot-dir", ckpt_dir.to_str().unwrap(),
            "--sample-source", sample_pq.to_str().unwrap(),
            "--format", "json",
            "--fail-on-diff",
        ])
        .output()
        .expect("spawn identical shadow-diff");
    assert_eq!(
        id_out.status.code(), Some(0),
        "identical shadow-diff must exit 0:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&id_out.stdout), String::from_utf8_lossy(&id_out.stderr)
    );
    let id_rep: Value = serde_json::from_slice(&id_out.stdout).expect("parse identical JSON");
    assert_eq!(id_rep["identical"], true);
    assert_eq!(id_rep["key_diff_mode"], "primary_key");
    assert_eq!(id_rep["row_count_delta"], 0);
    assert_eq!(id_rep["added_keys_count"], 0);
    assert_eq!(id_rep["removed_keys_count"], 0);
    assert_eq!(id_rep["changed_keys_count"], 0);
    assert_eq!(id_rep["dlq_delta"], 0);
    assert_eq!(id_rep["ledgers_balanced"], true);
    assert_eq!(id_rep["guarantees"]["prod_sink_writes"], 0);
    assert_eq!(id_rep["guarantees"]["external_http_calls"], 0);
    assert_eq!(id_rep["guarantees"]["snapshot_mutated"], false);

    // 3. Modified candidate (`wat_v2`: 3x multiplier + DLQ trap on price < 150 -> id=1 trapped, id=2,4 drifted!)
    let report_file = dir.join("diff_report.json");
    let mod_out = Command::new(deltaring_bin())
        .args([
            "shadow-diff",
            "--baseline", base_yaml.to_str().unwrap(),
            "--candidate", cand_yaml.to_str().unwrap(),
            "--snapshot-dir", ckpt_dir.to_str().unwrap(),
            "--sample-source", sample_pq.to_str().unwrap(),
            "--format", "json",
            "--out", report_file.to_str().unwrap(),
            "--fail-on-diff",
        ])
        .output()
        .expect("spawn modified shadow-diff");
    assert_eq!(
        mod_out.status.code(), Some(3),
        "modified candidate with --fail-on-diff MUST exit 3:\nstderr={}",
        String::from_utf8_lossy(&mod_out.stderr)
    );
    let mod_rep: Value = serde_json::from_slice(&fs::read(&report_file).unwrap()).unwrap();
    assert_eq!(mod_rep["identical"], false);
    assert_eq!(mod_rep["row_count_baseline"], 3);
    assert_eq!(mod_rep["row_count_candidate"], 2);
    assert_eq!(mod_rep["row_count_delta"], -1);
    assert_eq!(mod_rep["removed_keys_count"], 1, "id=1 trapped to DLQ in candidate");
    assert_eq!(mod_rep["changed_keys_count"], 2, "id=2 & id=4 wasm_out changed 2x -> 3x");
    assert_eq!(mod_rep["dlq_baseline"], 0);
    // Stateful ROW_NUMBER()=1 restored (id=1, price=100.0) from forked prod checkpoint and emitted
    // both its (-1) retraction (100.0 < 150.0) and the new (+1) row (120.0 < 150.0) -> 2 Wasm DLQ rows!
    assert_eq!(mod_rep["dlq_candidate"], 2);
    assert_eq!(mod_rep["dlq_delta"], 2);
    assert_eq!(mod_rep["ledgers_balanced"], true);
    let wasm_drift = mod_rep["numeric_drifts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["column"] == "wasm_out")
        .expect("wasm_out numeric drift");
    assert_eq!(wasm_drift["has_drift"], true);

    // Text format smoke check
    let txt_out = Command::new(deltaring_bin())
        .args([
            "shadow-diff", "--baseline", base_yaml.to_str().unwrap(), "--candidate", cand_yaml.to_str().unwrap(),
            "--snapshot-dir", ckpt_dir.to_str().unwrap(), "--sample-source", sample_pq.to_str().unwrap(),
            "--format", "text",
        ])
        .output()
        .unwrap();
    assert_eq!(txt_out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&txt_out.stdout).contains("Shadow Diff:"));

    // 4. Prove prod checkpoint BYTE-IDENTICAL, prod sink UNTOUCHED, and 0 HTTP requests!
    assert_eq!(snapshot_dir_bytes(&ckpt_dir), prod_ckpt_before, "prod checkpoint MUST stay 100% byte-identical");
    assert_eq!(snapshot_dir_bytes(&sink_dir), prod_sink_before, "prod sink MUST have 0 writes");
    assert_eq!(srv.requests.load(Ordering::SeqCst), 0, "shadow-diff MUST make 0 real HTTP calls");

    // 5. Keyless `multiset_hash` mode (no PK -> 65,536-bucket VNodeFingerprintTracker)
    let keyless_base = dir.join("keyless_base.yaml");
    let keyless_cand = dir.join("keyless_cand.yaml");
    let mk_keyless = |name: &str, wat_p: &Path| format!(
        "version: 1\nname: {name}\nread_mode: full_snapshot\nwrite_mode: append\nsource:\n  kind: files\n  path: \"{}\"\n  format: parquet\ntransform:\n  wasm:\n    path: \"{}\"\n    input_column: price\n    output_column: wasm_out\nsink:\n  kind: files\n  path: \"{}\"\n  format: parquet\nstate:\n  checkpoint_dir: \"{}\"\n",
        yaml_path(&src_dir), yaml_path(wat_p), yaml_path(&sink_dir), yaml_path(&dir.join("keyless_ckpt")),
    );
    fs::write(&keyless_base, mk_keyless("kl_base", &wat_v1)).unwrap();
    fs::write(&keyless_cand, mk_keyless("kl_cand", &wat_v2)).unwrap();

    let kl_same = Command::new(deltaring_bin())
        .args([
            "shadow-diff", "--baseline", keyless_base.to_str().unwrap(), "--candidate", keyless_base.to_str().unwrap(),
            "--sample-source", sample_pq.to_str().unwrap(), "--format", "json", "--fail-on-diff",
        ])
        .output()
        .unwrap();
    assert_eq!(kl_same.status.code(), Some(0));
    let kl_same_rep: Value = serde_json::from_slice(&kl_same.stdout).unwrap();
    assert_eq!(kl_same_rep["key_diff_mode"], "multiset_hash");
    assert_eq!(kl_same_rep["identical"], true);
    assert_eq!(kl_same_rep["drifted_vnode_buckets_count"], 0);

    let kl_diff = Command::new(deltaring_bin())
        .args([
            "shadow-diff", "--baseline", keyless_base.to_str().unwrap(), "--candidate", keyless_cand.to_str().unwrap(),
            "--sample-source", sample_pq.to_str().unwrap(), "--format", "json", "--fail-on-diff",
        ])
        .output()
        .unwrap();
    assert_eq!(kl_diff.status.code(), Some(3));
    let kl_diff_rep: Value = serde_json::from_slice(&kl_diff.stdout).unwrap();
    assert_eq!(kl_diff_rep["key_diff_mode"], "multiset_hash");
    assert!(kl_diff_rep["drifted_vnode_buckets_count"].as_u64().unwrap() > 0);

    // 6. Live `daemon.lock` non-blocking fail-fast (and `--allow-live-snapshot-copy` override)
    let _live_lock = acquire_daemon_lock(&ckpt_dir).expect("acquire live daemon.lock");
    let blocked = Command::new(deltaring_bin())
        .args([
            "shadow-diff", "--baseline", base_yaml.to_str().unwrap(), "--candidate", base_yaml.to_str().unwrap(),
            "--snapshot-dir", ckpt_dir.to_str().unwrap(), "--sample-source", sample_pq.to_str().unwrap(),
            "--format", "json",
        ])
        .output()
        .unwrap();
    assert_eq!(blocked.status.code(), Some(2), "active daemon.lock must fail fast with exit code 2");
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("daemon.lock"));

    let allowed = Command::new(deltaring_bin())
        .args([
            "shadow-diff", "--baseline", base_yaml.to_str().unwrap(), "--candidate", base_yaml.to_str().unwrap(),
            "--snapshot-dir", ckpt_dir.to_str().unwrap(), "--sample-source", sample_pq.to_str().unwrap(),
            "--allow-live-snapshot-copy", "--format", "json",
        ])
        .output()
        .unwrap();
    assert_eq!(
        allowed.status.code(), Some(0),
        "--allow-live-snapshot-copy must override live lock:\nstderr={}",
        String::from_utf8_lossy(&allowed.stderr)
    );

    // 7. Standalone CDC DELETE regression (`_z_weight: -1` in JSONL sample):
    //    proves JSONL infers `pk_columns` from baseline.source AND ShadowDiffSink tracks
    //    unseen-key delete tombstones + Iron Ledger parity across BOTH `DeleteByKey` (postgres sink)
    //    AND `OrderedChangelog` (`UInt8Array` `__deltaring_op`, clickhouse replacing_merge_tree sink)
    //    with unreachable sink ports (proving 0 real sink connections)!
    let del_jsonl = dir.join("standalone_delete.jsonl");
    fs::write(&del_jsonl, "{\"id\": 99, \"sym\": \"AAPL\", \"price\": 50.0, \"_z_weight\": -1}\n").unwrap();
    let del_base_yaml = dir.join("del_base.yaml");
    let del_cand_yaml = dir.join("del_cand.yaml");
    let mk_del_job = |name: &str, sql: &str, sink_block: &str| format!(
        "version: 1\nname: {name}\nread_mode: full_snapshot\nwrite_mode: upsert\nsource:\n  kind: files\n  path: \"{}\"\n  format: parquet\n  table: orders\n  pk_columns: [id]\ntransform:\n  sql: \"{sql}\"\n{sink_block}state:\n  checkpoint_dir: \"{}\"\n",
        yaml_path(&src_dir), yaml_path(&dir.join("del_ckpt")),
    );
    let pg_sink = "sink:\n  kind: postgres\n  host: \"127.0.0.1\"\n  port: 1\n  user: \"u\"\n  database: \"db\"\n";
    let ch_sink = "sink:\n  kind: clickhouse\n  endpoints: [\"http://127.0.0.1:1\"]\n  database: default\n  engine: replacing_merge_tree\n";

    for (tag, sink_block) in [("postgres_delete_by_key", pg_sink), ("clickhouse_ordered_op", ch_sink)] {
        fs::write(&del_base_yaml, mk_del_job("del_base", "SELECT id, sym, price FROM orders", sink_block)).unwrap();
        fs::write(&del_cand_yaml, mk_del_job("del_cand", "SELECT id, sym, price FROM orders WHERE price > 100.0", sink_block)).unwrap();

        let del_diff = Command::new(deltaring_bin())
            .args([
                "shadow-diff", "--baseline", del_base_yaml.to_str().unwrap(),
                "--candidate", del_cand_yaml.to_str().unwrap(),
                "--sample-source", del_jsonl.to_str().unwrap(),
                "--format", "json", "--fail-on-diff",
            ])
            .output()
            .unwrap();
        assert_eq!(
            del_diff.status.code(), Some(3),
            "{tag}: dropped standalone CDC delete must fail with exit 3:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&del_diff.stdout), String::from_utf8_lossy(&del_diff.stderr)
        );
        let del_rep: Value = serde_json::from_slice(&del_diff.stdout).unwrap();
        assert_eq!(del_rep["identical"], false, "{tag}");
        assert_eq!(del_rep["key_diff_mode"], "primary_key", "{tag}: JSONL must infer pk_columns");
        assert_eq!(del_rep["removed_keys_count"], 1, "{tag}");
        assert_eq!(del_rep["removed_key_samples"], serde_json::json!(["id=99"]), "{tag}");
        assert_eq!(del_rep["baseline_ledger"]["sink_committed_rows"], 1, "{tag}");
        assert_eq!(del_rep["candidate_ledger"]["sink_committed_rows"], 0, "{tag}");
        assert_eq!(del_rep["candidate_ledger"]["filtered_rows"], 1, "{tag}");
        assert_eq!(del_rep["ledgers_balanced"], true, "{tag}");

        let del_same = Command::new(deltaring_bin())
            .args([
                "shadow-diff", "--baseline", del_base_yaml.to_str().unwrap(),
                "--candidate", del_base_yaml.to_str().unwrap(),
                "--sample-source", del_jsonl.to_str().unwrap(),
                "--format", "json", "--fail-on-diff",
            ])
            .output()
            .unwrap();
        assert_eq!(del_same.status.code(), Some(0), "{tag}: identical delete must exit 0");
        let del_same_rep: Value = serde_json::from_slice(&del_same.stdout).unwrap();
        assert_eq!(del_same_rep["identical"], true, "{tag}");
        assert_eq!(del_same_rep["key_diff_mode"], "primary_key", "{tag}");
        assert_eq!(del_same_rep["removed_keys_count"], 0, "{tag}");
        assert_eq!(del_same_rep["ledgers_balanced"], true, "{tag}");
    }

    // 8. Round 3 P0 #1: Stateful SQL shadow-diff with prod `state.checkpoint_mirror` MUST NOT
    //    write or delete any files inside the production S2 mirror directory!
    let prod_mirror = dir.join("prod_s2_mirror");
    fs::create_dir_all(&prod_mirror).unwrap();
    fs::write(prod_mirror.join("sentinel.json"), b"{\"keep\":true}").unwrap();
    let mirror_before = snapshot_dir_bytes(&prod_mirror);
    let mir_yaml = dir.join("stateful_mirror.yaml");
    fs::write(
        &mir_yaml,
        format!(
            "version: 1\nname: r3_stateful_mirror\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  path: \"{}\"\n  format: parquet\n  table: orders\n  pk_columns: [\"id\"]\n\
             transform:\n  sql: \"SELECT id, sym, ts, price FROM (SELECT id, sym, ts, price, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM orders) WHERE rn = 1\"\n\
             sink:\n  kind: files\n  path: \"{}\"\n  format: parquet\n\
             state:\n  checkpoint_dir: \"{}\"\n  checkpoint_mirror:\n    dir: \"{}\"\n",
            yaml_path(&src_dir), yaml_path(&sink_dir), yaml_path(&dir.join("mir_ckpt")), yaml_path(&prod_mirror),
        ),
    ).unwrap();
    let mir_out = Command::new(deltaring_bin())
        .args([
            "shadow-diff", "--baseline", mir_yaml.to_str().unwrap(),
            "--candidate", mir_yaml.to_str().unwrap(),
            "--sample-source", sample_pq.to_str().unwrap(),
            "--format", "json", "--fail-on-diff",
        ])
        .output()
        .unwrap();
    assert_eq!(
        mir_out.status.code(), Some(0),
        "stateful shadow-diff with checkpoint_mirror must exit 0:\nstderr={}",
        String::from_utf8_lossy(&mir_out.stderr)
    );
    assert_eq!(
        snapshot_dir_bytes(&prod_mirror), mirror_before,
        "shadow-diff MUST leave production S2 checkpoint_mirror 100% byte-identical"
    );
}
