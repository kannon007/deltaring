//! Tier-2 Ephemeral Docker MySQL 8.0 Single-Job E2E Suite (`#[ignore]`):
//! - Ephemeral `--rm --tmpfs /var/lib/mysql:rw,size=512m --label deltaring.ephemeral=true`
//!   with RAII `Drop` running `docker rm -f -v` (zero persistent volumes).
//! - Verifies real `deltaringd run <job.yaml>`:
//!   1. `IncrementalBatch` MySQL8 -> MySQL8 (`Xa2Pc`) + tail pickup.
//!   2. `SnapshotThenCdc` MySQL8 -> Local Iceberg v2 + live binlog DML + `ALTER TABLE ADD COLUMN`
//!      + graceful `stop.trigger` (`exit(0)`) + real `SyncIcebergV2Source` readback verifying evolved `tag` column, live row 4, and balanced 5-term Iron Ledger!

#![forbid(unsafe_code)]

use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, StringViewArray};
use deltaring_connector::{
    JobExitSummary, JobRunState, JobStatus, SourceMetadata, SplitEnumerator, SplitReader, TableId,
};
use deltaring_connectors::{
    LocalFsBackend, MysqlClientConfig, MysqlWireClient, SyncIcebergV2Source,
};
use deltaring_state::ScopedTempDir;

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

struct EphemeralMysql8 {
    container_name: String,
    host_port: u16,
}

impl EphemeralMysql8 {
    fn start() -> Self {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let name = format!("deltaring_job_mysql8_{}_{}", std::process::id(), port);
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm",
                "--label", "deltaring.ephemeral=true",
                "--name", &name,
                "-e", "MYSQL_ALLOW_EMPTY_PASSWORD=yes",
                "-e", "MYSQL_DATABASE=qsrc",
                "--tmpfs", "/var/lib/mysql:rw,size=512m",
                "-p", &format!("127.0.0.1:{port}:3306"),
                "mysql:8.0",
                "--server-id=1",
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
                "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON",
            ])
            .output()
            .expect("spawn docker mysql:8.0");
        assert!(out.status.success(), "docker run mysql:8.0 failed: {}", String::from_utf8_lossy(&out.stderr));
        let me = Self { container_name: name, host_port: port };
        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", Some("qsrc".into()));
        let deadline = Instant::now() + Duration::from_secs(90);
        while Instant::now() < deadline {
            if let Ok(mut c) = MysqlWireClient::connect(&cfg) {
                if c.query("SELECT 1").is_ok() {
                    return me;
                }
            }
            thread::sleep(Duration::from_millis(500));
        }
        panic!("MySQL 8.0 container did not become ready within 90s");
    }
}

impl Drop for EphemeralMysql8 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_name]).output();
    }
}

#[test]
#[ignore = "requires local Docker daemon with mysql:8.0"]
fn real_mysql8_incremental_xa2pc_and_snapshot_then_cdc_graceful_stop() {
    let my = EphemeralMysql8::start();
    let cfg = MysqlClientConfig::new("127.0.0.1", my.host_port, "root", Some("qsrc".into()));
    let mut admin = MysqlWireClient::connect(&cfg).unwrap();
    admin.execute("CREATE DATABASE qdst").unwrap();
    admin.execute("CREATE TABLE qsrc.items (id BIGINT NOT NULL PRIMARY KEY, sku VARCHAR(64) NOT NULL, qty INT NOT NULL) ENGINE=InnoDB").unwrap();
    admin.execute("INSERT INTO qsrc.items VALUES (1, 'A', 10), (2, 'B', 20)").unwrap();

    let dir = ScopedTempDir::new("mysql8_job_run_e2e");

    // 1. `IncrementalBatch` MySQL8 -> MySQL8 (`xa_2pc`) + tail pickup
    let ckpt_inc = dir.join("ckpt_inc");
    let inc_yaml = dir.join("my_inc.yaml");
    fs::write(
        &inc_yaml,
        format!(
            r#"version: 1
name: mysql_inc_xa
read_mode: incremental_batch
write_mode: upsert
source:
  kind: mysql
  host: 127.0.0.1
  port: {}
  user: root
  database: qsrc
tables:
  include: ["qsrc.items"]
sink:
  kind: mysql
  host: 127.0.0.1
  port: {}
  user: root
  database: qdst
  target_namespace: qdst
  commit_mode: xa_2pc
state:
  checkpoint_dir: "{}"
"#,
            my.host_port, my.host_port, yaml_path(&ckpt_inc),
        ),
    ).unwrap();
    let r1 = Command::new(deltaringd_bin()).args(["run", inc_yaml.to_str().unwrap()]).output().unwrap();
    assert!(r1.status.success(), "MySQL inc run1 failed: {}", String::from_utf8_lossy(&r1.stderr));
    let s1: JobExitSummary = serde_json::from_str(String::from_utf8_lossy(&r1.stdout).trim()).unwrap();
    assert_eq!(s1.sink_committed_rows, 2);
    assert!(s1.ledger_balanced);

    admin.execute("INSERT INTO qsrc.items VALUES (3, 'C', 30)").unwrap();
    let r2 = Command::new(deltaringd_bin()).args(["run", inc_yaml.to_str().unwrap()]).output().unwrap();
    assert!(r2.status.success(), "MySQL inc run2 failed: {}", String::from_utf8_lossy(&r2.stderr));
    let cnt = admin.query("SELECT COUNT(*) FROM qdst.items").unwrap();
    assert_eq!(std::str::from_utf8(cnt.rows[0][0].as_deref().unwrap()).unwrap(), "3");

    // 2. `SnapshotThenCdc` MySQL8 -> Local Iceberg v2 + live binlog DML + ALTER TABLE + graceful stop (`exit(0)`)
    let ckpt_cdc = dir.join("ckpt_cdc");
    let ice_cdc = dir.join("ice_cdc");
    let cdc_yaml = dir.join("my_cdc.yaml");
    fs::write(
        &cdc_yaml,
        format!(
            r#"version: 1
name: mysql_cdc_live
read_mode: snapshot_then_cdc
write_mode: upsert
source:
  kind: mysql
  host: 127.0.0.1
  port: {}
  user: root
  database: qsrc
  server_id: 2026
tables:
  include: ["qsrc.items"]
sink:
  kind: iceberg
  path: "{}"
  table_name: items
state:
  checkpoint_dir: "{}"
  poll_interval_ms: 25
  checkpoint_interval_ms: 100
"#,
            my.host_port, yaml_path(&ice_cdc), yaml_path(&ckpt_cdc),
        ),
    ).unwrap();

    let mut child = Command::new(deltaringd_bin())
        .args(["run", cdc_yaml.to_str().unwrap()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn mysql_cdc_live");

    let st_stream = wait_for_status(&mut child, &ckpt_cdc, Duration::from_secs(20), "Streaming", |s| {
        s.state == JobRunState::Streaming
    });
    let pre_dml_epoch = st_stream.committed_epoch;
    let pre_dml_rows = st_stream.iron_ledger.sink_committed_rows;

    admin.execute("INSERT INTO qsrc.items VALUES (4, 'D', 40)").unwrap();
    admin.execute("ALTER TABLE qsrc.items ADD COLUMN tag VARCHAR(32) NULL").unwrap();
    admin.execute("UPDATE qsrc.items SET tag = 'live' WHERE id = 4").unwrap();
    let _ = wait_for_status(&mut child, &ckpt_cdc, Duration::from_secs(15), "post-DDL UPDATE commit", |s| {
        s.committed_epoch >= pre_dml_epoch + 2 && s.iron_ledger.sink_committed_rows >= pre_dml_rows + 2
    });

    fs::write(ckpt_cdc.join("stop.trigger"), b"").unwrap();
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0), "streaming stop must exit(0); stderr={}", String::from_utf8_lossy(&out.stderr));
    let summary: JobExitSummary = serde_json::from_str(String::from_utf8_lossy(&out.stdout).trim()).unwrap();
    assert_eq!(summary.state, JobRunState::Stopped);
    assert!(summary.ledger_balanced);
    let final_st: JobStatus = serde_json::from_slice(&fs::read(ckpt_cdc.join("status.json")).unwrap()).unwrap();
    assert_eq!(final_st.state, JobRunState::Stopped);
    assert!(final_st.iron_ledger.verify_conservation().is_ok());

    // Read back real SyncIcebergV2Source verifying live row 4 and evolved `tag` column!
    let tid = TableId::new("qsrc", "items");
    let mut ice_src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_cdc).unwrap()), tid.clone()).unwrap();
    let spec = ice_src.table_spec(&tid).unwrap();
    assert!(spec.schema.column_with_name("tag").is_some(), "Iceberg sink must have evolved 'tag' column");
    let mut found_row4 = None;
    let mut cur = None;
    while let Some((sp, nc)) = ice_src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        for item in ice_src.read_split(&spec, &sp).unwrap() {
            let b = item.unwrap().payload;
            let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let tags = b.column_by_name("tag").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            for i in 0..b.num_rows() {
                if ids.value(i) == 4 {
                    found_row4 = (!tags.is_null(i)).then(|| tags.value(i).to_string());
                }
            }
        }
        cur = Some(nc);
    }
    assert_eq!(found_row4.as_deref(), Some("live"));
}
