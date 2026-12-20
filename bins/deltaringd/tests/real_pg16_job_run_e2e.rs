//! Tier-2 Ephemeral Docker PostgreSQL 16 Single-Job E2E Suite (`#[ignore]`):
//! - Ephemeral `--rm --tmpfs /var/lib/postgresql/data:rw,size=384m --label deltaring.ephemeral=true`
//!   with RAII `Drop` running `docker rm -f -v` (zero persistent volumes).
//! - Verifies real `deltaringd run <job.yaml>`:
//!   1. `create_slot: false` default rejects missing replication slot cleanly (exit code 2).
//!   2. `IncrementalBatch` PG16 -> PG16 (`Prepared2Pc`) + tail pickup.
//!   3. `SnapshotThenCdc` PG16 -> Local Iceberg v2 + live `INSERT`/`UPDATE`/`ALTER TABLE`
//!      + live `reload.trigger` Wasm hot-reload + graceful `stop.trigger` (`exit(0)`)
//!      + real `SyncIcebergV2Source` readback verifying live rows, evolved `note` column, Wasm v2 `5.0x`, and balanced 5-term Iron Ledger!

#![forbid(unsafe_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, Float64Array, Int64Array, StringViewArray};
use deltaring_connector::{
    JobExitSummary, JobRunState, JobStatus, SourceMetadata, SplitEnumerator, SplitReader, TableId,
};
use deltaring_connectors::{
    LocalFsBackend, PgQueryClient, PgReplicationClientConfig, SyncIcebergV2Source,
};
use deltaring_state::ScopedTempDir;

const PG_IMAGE: &str = "postgres:16-alpine";

fn deltaringd_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaringd"))
}

fn yaml_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

fn wait_for_status<F>(
    child: &mut Child,
    ckpt_dir: &Path,
    timeout: Duration,
    label: &str,
    pred: F,
) -> JobStatus
where
    F: Fn(&JobStatus) -> bool,
{
    let deadline = Instant::now() + timeout;
    let status_path = ckpt_dir.join("status.json");
    while Instant::now() < deadline {
        if let Ok(bytes) = fs::read(&status_path) {
            if let Ok(st) = serde_json::from_slice::<JobStatus>(&bytes) {
                if pred(&st) {
                    return st;
                }
            }
        }
        if let Ok(Some(ex)) = child.try_wait() {
            let last = fs::read_to_string(&status_path).unwrap_or_else(|_| "<missing>".into());
            let mut err_buf = String::new();
            if let Some(mut se) = child.stderr.take() {
                let _ = std::io::Read::read_to_string(&mut se, &mut err_buf);
            }
            panic!("deltaringd exited prematurely ({ex}) while waiting for {label}; status.json={last}; stderr={err_buf}");
        }
        thread::sleep(Duration::from_millis(25));
    }
    let last = fs::read_to_string(&status_path).unwrap_or_else(|_| "<missing>".into());
    panic!("timed out after {timeout:?} waiting for {label}; last status.json={last}");
}

struct EphemeralPg16 {
    container_id: String,
    host_port: u16,
}

impl EphemeralPg16 {
    fn start() -> Self {
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm",
                "--label", "deltaring.ephemeral=true",
                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "--tmpfs", "/var/lib/postgresql/data:rw,size=384m",
                "-p", "127.0.0.1::5432",
                PG_IMAGE,
                "-c", "wal_level=logical",
                "-c", "max_replication_slots=8",
                "-c", "max_wal_senders=8",
                "-c", "max_prepared_transactions=32",
                "-c", "timezone=UTC",
                "-c", "datestyle=ISO, MDY",
            ])
            .output()
            .expect("spawn docker postgres:16-alpine");
        assert!(out.status.success(), "docker run pg16 failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let port_out = Command::new("docker").args(["port", &container_id, "5432/tcp"]).output().unwrap();
        assert!(port_out.status.success());
        let host_port: u16 = String::from_utf8_lossy(&port_out.stdout)
            .lines()
            .next()
            .unwrap()
            .trim()
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let guard = Self { container_id, host_port };
        let cfg = PgReplicationClientConfig::new("127.0.0.1", host_port, "postgres", "postgres");
        let deadline = Instant::now() + Duration::from_secs(45);
        while Instant::now() < deadline {
            if let Ok(mut c) = PgQueryClient::connect(&cfg) {
                if c.query_rows("SELECT 1").is_ok() {
                    return guard;
                }
            }
            thread::sleep(Duration::from_millis(250));
        }
        panic!("PostgreSQL 16 container did not become ready within 45s");
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

fn wat_mult(mult: &str) -> String {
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

#[test]
#[ignore = "requires local Docker daemon with postgres:16-alpine"]
fn real_pg16_full_incremental_cdc_hotswap_and_graceful_stop() {
    let pg = EphemeralPg16::start();
    let cfg = PgReplicationClientConfig::new("127.0.0.1", pg.host_port, "postgres", "postgres");
    let mut admin = PgQueryClient::connect(&cfg).unwrap();
    admin.execute("CREATE SCHEMA dst;").unwrap();
    admin.execute("CREATE TABLE public.orders (id BIGINT PRIMARY KEY, sym TEXT NOT NULL, price DOUBLE PRECISION NOT NULL);").unwrap();
    admin.execute("INSERT INTO public.orders VALUES (1, 'BTC', 100.0), (2, 'ETH', 200.0), (3, 'SOL', 50.0);").unwrap();
    admin.execute("CREATE PUBLICATION dr_pub FOR TABLE public.orders;").unwrap();

    let dir = ScopedTempDir::new("pg16_job_run_e2e");

    // 1. `create_slot: false` default rejects missing slot cleanly (exit 2)
    let missing_slot_yaml = dir.join("missing_slot.yaml");
    let ckpt_missing = dir.join("ckpt_missing");
    fs::write(
        &missing_slot_yaml,
        format!(
            r#"version: 1
name: pg_missing_slot
read_mode: cdc_only
source:
  kind: postgres
  host: 127.0.0.1
  port: {}
  user: postgres
  database: postgres
  slot_name: nonexistent_slot
  publication: dr_pub
tables:
  include: ["public.orders"]
sink:
  kind: iceberg
  path: "{}"
  table_name: orders
state:
  checkpoint_dir: "{}"
"#,
            pg.host_port, yaml_path(&dir.join("ice_missing")), yaml_path(&ckpt_missing),
        ),
    ).unwrap();
    let bad = Command::new(deltaringd_bin()).args(["run", missing_slot_yaml.to_str().unwrap()]).output().unwrap();
    assert_eq!(bad.status.code(), Some(2), "missing PG slot with create_slot:false must fail with exit 2");

    // 2. `IncrementalBatch` PG16 -> PG16 (`prepared_2pc`) + tail pickup
    let ckpt_batch = dir.join("ckpt_batch");
    let batch_yaml = dir.join("pg_to_pg_inc.yaml");
    fs::write(
        &batch_yaml,
        format!(
            r#"version: 1
name: pg_to_pg_inc
read_mode: incremental_batch
write_mode: upsert
source:
  kind: postgres
  host: 127.0.0.1
  port: {}
  user: postgres
  database: postgres
tables:
  include: ["public.orders"]
sink:
  kind: postgres
  host: 127.0.0.1
  port: {}
  user: postgres
  database: postgres
  target_namespace: dst
  commit_mode: prepared_2pc
state:
  checkpoint_dir: "{}"
"#,
            pg.host_port, pg.host_port, yaml_path(&ckpt_batch),
        ),
    ).unwrap();
    let r1 = Command::new(deltaringd_bin()).args(["run", batch_yaml.to_str().unwrap()]).output().unwrap();
    assert!(r1.status.success(), "PG inc run1 failed: {}", String::from_utf8_lossy(&r1.stderr));
    let s1: JobExitSummary = serde_json::from_str(String::from_utf8_lossy(&r1.stdout).trim()).unwrap();
    assert_eq!(s1.sink_committed_rows, 3);
    assert!(s1.ledger_balanced);

    admin.execute("INSERT INTO public.orders VALUES (4, 'NVDA', 900.0);").unwrap();
    let r2 = Command::new(deltaringd_bin()).args(["run", batch_yaml.to_str().unwrap()]).output().unwrap();
    assert!(r2.status.success(), "PG inc run2 failed: {}", String::from_utf8_lossy(&r2.stderr));
    let cnt = admin.query_rows("SELECT COUNT(*) FROM dst.orders;").unwrap();
    assert_eq!(std::str::from_utf8(cnt.rows[0][0].as_deref().unwrap()).unwrap(), "4");

    // 3. `SnapshotThenCdc` PG16 -> Iceberg v2 + live Wasm hot-reload + live DML + DDL + graceful stop (`exit(0)`)!
    let wat_path = dir.join("live.wat");
    fs::write(&wat_path, wat_mult("2.0")).unwrap();
    let ckpt_cdc = dir.join("ckpt_cdc");
    let ice_cdc = dir.join("ice_cdc");
    let cdc_yaml = dir.join("pg_cdc.yaml");
    fs::write(
        &cdc_yaml,
        format!(
            r#"version: 1
name: pg_cdc_live
read_mode: snapshot_then_cdc
write_mode: upsert
source:
  kind: postgres
  host: 127.0.0.1
  port: {}
  user: postgres
  database: postgres
  slot_name: dr_live_slot
  publication: dr_pub
  create_slot: true
tables:
  include: ["public.orders"]
transform:
  table: public.orders
  wasm:
    path: "{}"
    input_column: price
    output_column: scaled
sink:
  kind: iceberg
  path: "{}"
  table_name: orders
state:
  checkpoint_dir: "{}"
  poll_interval_ms: 25
  checkpoint_interval_ms: 100
"#,
            pg.host_port, yaml_path(&wat_path), yaml_path(&ice_cdc), yaml_path(&ckpt_cdc),
        ),
    ).unwrap();

    // 3a. Without REPLICA IDENTITY FULL, PG16 -> Iceberg CDC must fail preflight cleanly (exit 2)
    let rej_toast = Command::new(deltaringd_bin()).args(["run", cdc_yaml.to_str().unwrap()]).output().unwrap();
    assert_eq!(rej_toast.status.code(), Some(2), "PG -> Iceberg CDC without REPLICA IDENTITY FULL must reject");
    assert!(
        String::from_utf8_lossy(&rej_toast.stderr).contains("REPLICA IDENTITY FULL"),
        "expected REPLICA IDENTITY FULL guidance, got: {}",
        String::from_utf8_lossy(&rej_toast.stderr)
    );

    // 3b. Enable REPLICA IDENTITY FULL and run live SnapshotThenCdc PG16 -> Iceberg v2!
    admin.execute("ALTER TABLE public.orders REPLICA IDENTITY FULL;").unwrap();
    let mut child = Command::new(deltaringd_bin())
        .args(["run", cdc_yaml.to_str().unwrap()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn pg_cdc_live");

    // Wait deterministically for Streaming state
    let st_stream = wait_for_status(&mut child, &ckpt_cdc, Duration::from_secs(20), "Streaming", |s| {
        s.state == JobRunState::Streaming
    });
    assert_eq!(st_stream.wasm_generation, 1);

    // Trigger live Wasm v1 -> v2 hot-reload and wait deterministically for wasm_generation >= 2 BEFORE row 5!
    fs::write(&wat_path, wat_mult("5.0")).unwrap();
    fs::write(ckpt_cdc.join("reload.trigger"), b"").unwrap();
    let st_reloaded = wait_for_status(&mut child, &ckpt_cdc, Duration::from_secs(10), "wasm_generation >= 2", |s| {
        s.wasm_generation >= 2
    });
    assert!(st_reloaded.last_reload_error.is_none());
    let pre_dml_epoch = st_reloaded.committed_epoch;
    let pre_dml_rows = st_reloaded.iron_ledger.sink_committed_rows;

    // Live INSERT + ALTER TABLE ADD COLUMN + UPDATE
    admin.execute("INSERT INTO public.orders VALUES (5, 'AAPL', 200.0);").unwrap();
    admin.execute("ALTER TABLE public.orders ADD COLUMN note TEXT;").unwrap();
    admin.execute("UPDATE public.orders SET note = 'evolved' WHERE id = 5;").unwrap();
    let _ = wait_for_status(&mut child, &ckpt_cdc, Duration::from_secs(15), "post-DDL UPDATE commit", |s| {
        s.committed_epoch >= pre_dml_epoch + 2 && s.iron_ledger.sink_committed_rows >= pre_dml_rows + 2
    });

    // Graceful stop via consume-once stop.trigger -> clean streaming exit(0)!
    fs::write(ckpt_cdc.join("stop.trigger"), b"").unwrap();
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0), "streaming stop must exit(0); stderr={}", String::from_utf8_lossy(&out.stderr));
    let summary: JobExitSummary = serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap();
    assert_eq!(summary.state, JobRunState::Stopped);
    assert!(summary.ledger_balanced);
    let final_st: JobStatus = serde_json::from_slice(&fs::read(ckpt_cdc.join("status.json")).unwrap()).unwrap();
    assert_eq!(final_st.state, JobRunState::Stopped);
    assert!(final_st.wasm_generation >= 2);
    assert!(final_st.iron_ledger.verify_conservation().is_ok());

    // Read back real SyncIcebergV2Source to verify live row 5, evolved `note`, and Wasm v2 5.0x (`scaled == 1000.0`)!
    let tid = TableId::new("public", "orders");
    let mut ice_src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_cdc).unwrap()), tid.clone()).unwrap();
    let spec = ice_src.table_spec(&tid).unwrap();
    assert!(spec.schema.column_with_name("note").is_some(), "Iceberg sink must have evolved 'note' column");
    assert!(spec.schema.column_with_name("scaled").is_some(), "Iceberg sink must retain Wasm 'scaled' column");
    let mut found_row5 = None;
    let mut cur = None;
    while let Some((sp, nc)) = ice_src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for item in ice_src.read_split(&spec, &sp).unwrap() {
            let b = item.unwrap().payload;
            let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let notes = b.column_by_name("note").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            let scaled = b.column_by_name("scaled").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..b.num_rows() {
                if ids.value(i) == 5 {
                    found_row5 = Some((
                        (!notes.is_null(i)).then(|| notes.value(i).to_string()),
                        scaled.value(i),
                    ));
                }
            }
        }
        cur = Some(nc);
    }
    assert_eq!(found_row5, Some((Some("evolved".into()), 1000.0)));
}
