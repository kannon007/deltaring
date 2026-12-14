//! Live Tier-2 Docker E2E Suite for MySQL 8.0 & MariaDB Production Edge Items (`P2.4`).
//!
//! Spins up an ephemeral in-memory `mysql:8.0` container (`--rm --tmpfs /var/lib/mysql:rw,size=512m
//! --label deltaring.ephemeral=true` + RAII `Drop` `docker rm -f -v`), proving:
//! 1. Both `caching_sha2_password` (RSA-OAEP) AND `mysql_native_password` authentication
//! 2. MySQL 8.0 Zstd-compressed Binlog `Transaction_payload_event (type = 40)` true streaming decode
//! 3. Configurable shadow-table noise filter (`_*_gho` / `_*_del`) + atomic online-DDL `RENAME TABLE`
//! 4. Primary/replica failover GTID re-seek (`COM_BINLOG_DUMP_GTID 0x1E`, commit-only GTID merge)
//!    + `PURGE BINARY LOGS` fast-fail `ConnectorError::PreflightRejected`
//! 5. MariaDB GTID wire handshake (`@mariadb_slave_capability=4`, `@slave_connect_state`) +
//!    `GTID_EVENT (0xA2)` / `GTID_LIST_EVENT (0xA3)` decoding
//! 6. Live `deltaring doctor` (`run_doctor_checks`) & C1 `run_job_reconcile` (`--repair`)
//!
//! Run serially:
//! `cargo test -p deltaring-connectors --test real_mysql8_prod_edge_e2e -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, Int32Array, Int64Array, StringViewArray};
use deltaring_connector::{
    parse_job_yaml_expanded, run_job_reconcile, BatchTransformStage, CdcEvent, ConnectorError,
    JobConnectorHost, JobSpec, ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream,
    NamespaceFilter, OpaqueCursor, ReconcileMode, ReconcileOptions, SinkConfig, SourceConfig,
    SourceMetadata, TableId, TableSpec,
};
use deltaring_connectors::{
    open_batch_source, open_cdc_stream, open_sink_as_batch_source, open_table_sink,
    run_doctor_checks, MysqlBinlogCursor, MysqlBinlogStream, MysqlCatalogSplitAdapter,
    MysqlClientConfig, MysqlWireClient,
};

const MYSQL_IMAGE: &str = "mysql:8.0";

fn ephemeral_token(prefix: &str) -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), ns % 1_000_000_000)
}

fn reserve_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").expect("bind port");
    l.local_addr().unwrap().port()
}

struct EphemeralMysql8 {
    container_id: String,
    host_port: u16,
    root_pass: String,
}

impl EphemeralMysql8 {
    fn start() -> Self {
        let host_port = reserve_port();
        let root_pass = ephemeral_token("myroot");
        let port_map = format!("127.0.0.1:{host_port}:3306");
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "--tmpfs", "/var/lib/mysql:rw,size=512m",
                "-p", &port_map,
                "-e", &format!("MYSQL_ROOT_PASSWORD={root_pass}"),
                "-e", "MYSQL_DATABASE=shop",
                MYSQL_IMAGE,
                "--server-id=1",
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
                "--gtid-mode=ON",
                "--enforce-gtid-consistency=ON",
                "--binlog-transaction-compression=ON",
            ])
            .output()
            .expect("docker run mysql:8.0");
        assert!(out.status.success(), "docker run mysql8 failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let guard = Self { container_id, host_port, root_pass };
        guard.wait_ready();
        guard
    }

    fn cfg(&self, user: &str, pass: &str, db: Option<&str>) -> MysqlClientConfig {
        let mut c = MysqlClientConfig::new("127.0.0.1", self.host_port, user, db.map(str::to_string));
        c.auth_credential = Some(pass.to_string());
        c.connect_timeout = Duration::from_secs(5);
        c.io_timeout = Duration::from_secs(10);
        c
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(75);
        let cfg = self.cfg("root", &self.root_pass, Some("shop"));
        while Instant::now() < deadline {
            if let Ok(mut c) = MysqlWireClient::connect(&cfg) {
                if c.query("SELECT 1").is_ok() {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(500));
        }
        let logs = Command::new("docker")
            .args(["logs", "--tail", "40", &self.container_id])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).to_string() + &String::from_utf8_lossy(&o.stderr))
            .unwrap_or_default();
        panic!("ephemeral MySQL 8.0 {} not ready on port {}:\n{logs}", self.container_id, self.host_port);
    }
}

impl Drop for EphemeralMysql8 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

struct LiveMysqlHost;
impl JobConnectorHost for LiveMysqlHost {
    fn open_batch_source(&mut self, cfg: &SourceConfig, pid: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        open_batch_source(cfg, pid)
    }
    fn open_cdc_stream(
        &mut self, cfg: &SourceConfig, pid: u32, tables: &[TableSpec], cur: Option<&OpaqueCursor>, poll: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        open_cdc_stream(cfg, pid, tables, cur, poll)
    }
    fn open_table_sink(
        &mut self, cfg: &SinkConfig, tbl: &TableId, pks: &[String], pid: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        open_table_sink(cfg, tbl, pks, pid)
    }
    fn open_sink_as_batch_source(
        &mut self, cfg: &SinkConfig, tbl: &TableId, pks: &[String], pid: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        open_sink_as_batch_source(cfg, tbl, pks, pid)
    }
    fn build_table_transform(
        &mut self, _spec: &JobSpec, _table: &TableSpec, _table_ord: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

#[test]
#[ignore = "requires Docker daemon for ephemeral mysql:8.0"]
fn mysql8_auth_zstd_shadow_rename_failover_purge_doctor_reconcile_e2e() {
    let my = EphemeralMysql8::start();
    let root_cfg = my.cfg("root", &my.root_pass, Some("shop"));

    // 1. Verify caching_sha2_password (root) AND mysql_native_password (native_u) + wrong password reject
    let mut admin = MysqlWireClient::connect(&root_cfg).expect("caching_sha2_password connect");
    let native_pass = ephemeral_token("mynat");
    admin
        .execute(&format!(
            "CREATE USER 'native_u'@'%' IDENTIFIED WITH mysql_native_password BY '{native_pass}'"
        ))
        .unwrap();
    admin.execute("GRANT ALL PRIVILEGES ON *.* TO 'native_u'@'%'").unwrap();
    admin.execute("FLUSH PRIVILEGES").unwrap();

    let native_cfg = my.cfg("native_u", &native_pass, Some("shop"));
    let mut nat_client = MysqlWireClient::connect(&native_cfg).expect("mysql_native_password connect");
    assert_eq!(nat_client.query("SELECT 7").unwrap().rows.len(), 1);
    assert!(MysqlWireClient::connect(&my.cfg("native_u", "bad_pass_999", Some("shop"))).is_err());

    // 2. Zstd Transaction_payload_event (type = 40) + Shadow-table filter + atomic RENAME TABLE swap
    admin
        .execute("CREATE TABLE shop.items (id BIGINT PRIMARY KEY, name VARCHAR(64) NOT NULL)")
        .unwrap();
    let mut cat = MysqlCatalogSplitAdapter::new(MysqlWireClient::connect(&native_cfg).unwrap(), 1, 1)
        .with_shadow_patterns(vec!["_*_gho".into(), "_*_del".into()]);
    let items_spec = cat.table_spec(&TableId::new("shop", "items")).unwrap();

    let mut cdc = MysqlBinlogStream::new(
        MysqlWireClient::connect(&native_cfg).unwrap(),
        202,
        MysqlBinlogCursor::default(),
    )
    .with_metadata_client(MysqlWireClient::connect(&native_cfg).unwrap())
    .with_edge_options(
        vec![format!("127.0.0.1:{}", my.host_port)],
        true,
        vec!["_*_gho".into(), "_*_del".into()],
        3,
        Duration::from_millis(100),
    );
    MultiplexedCdcStream::register_table_schema(&mut cdc, &items_spec).unwrap();
    let _fence = cdc.fence_cursor().unwrap();

    // Write a Zstd-compressed transaction (binlog_transaction_compression=ON!)
    admin.execute("INSERT INTO shop.items VALUES (1, 'zstd_alpha'), (2, 'zstd_beta')").unwrap();
    // gh-ost style shadow table creation + noise writes + atomic RENAME TABLE adding `qty INT`
    admin
        .execute("CREATE TABLE shop._items_gho (id BIGINT PRIMARY KEY, name VARCHAR(64) NOT NULL, qty INT NOT NULL DEFAULT 0)")
        .unwrap();
    // Verify catalog hides shadow table `_items_gho`
    let visible = cat.list_tables(&NamespaceFilter { catalog: None, namespaces: Some(vec!["shop".into()]) }).unwrap();
    assert!(!visible.iter().any(|t| t.name == "_items_gho"), "shadow table must be filtered from discovery");

    admin.execute("INSERT INTO shop._items_gho VALUES (1, 'zstd_alpha', 10), (2, 'zstd_beta', 20)").unwrap();
    admin.execute("RENAME TABLE shop.items TO shop._items_del, shop._items_gho TO shop.items").unwrap();
    admin.execute("INSERT INTO shop.items (id, name, qty) VALUES (3, 'post_swap', 77)").unwrap();

    let mut pre_swap = BTreeMap::new();
    let mut saw_rename_ddl = false;
    let mut post_swap_qty = None;
    let mut post_swap_committed = false;
    let dl = Instant::now() + Duration::from_secs(15);
    while !post_swap_committed && Instant::now() < dl {
        if let Some(ev) = cdc.next_event().unwrap() {
            match ev {
                CdcEvent::SchemaChanged { table, new_spec, .. } => {
                    assert_eq!(table, TableId::new("shop", "items"));
                    if new_spec.schema.fields().len() == 3 {
                        saw_rename_ddl = true;
                    }
                }
                CdcEvent::Data { table, batch, .. } => {
                    assert_eq!(table, TableId::new("shop", "items"), "shadow table events must never leak");
                    let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let names = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                    for r in 0..ids.len() {
                        if batch.batch.payload.num_columns() == 3 {
                            let qty = batch.batch.payload.column(2).as_any().downcast_ref::<Int32Array>().unwrap().value(r);
                            post_swap_qty = Some((ids.value(r), names.value(r).to_string(), qty));
                        } else {
                            pre_swap.insert(ids.value(r), names.value(r).to_string());
                        }
                    }
                }
                CdcEvent::Commit { .. } if post_swap_qty.is_some() => {
                    post_swap_committed = true;
                }
                _ => {}
            }
        }
    }
    assert_eq!(pre_swap.get(&1).map(String::as_str), Some("zstd_alpha"));
    assert_eq!(pre_swap.get(&2).map(String::as_str), Some("zstd_beta"));
    assert!(saw_rename_ddl, "RENAME TABLE swap must trigger SchemaChanged refresh for items");
    assert_eq!(post_swap_qty, Some((3, "post_swap".to_string(), 77)));
    assert!(cdc.cursor().gtid.is_some(), "committed GTID set must be recorded");

    // 3. GTID Failover Re-Seek: kill live binlog dump session -> reconnect via COM_BINLOG_DUMP_GTID!
    // Force a new write after re-entering failover cycling with dead_port + live_port
    let dead_port = reserve_port();
    let saved_gtid_cur = cdc.cursor().clone();
    drop(cdc);

    let mut failover_cdc = MysqlBinlogStream::new(
        MysqlWireClient::connect(&native_cfg).unwrap(),
        203,
        saved_gtid_cur.clone(),
    )
    .with_metadata_client(MysqlWireClient::connect(&native_cfg).unwrap())
    .with_edge_options(
        vec![format!("127.0.0.1:{dead_port}"), format!("127.0.0.1:{}", my.host_port)],
        true,
        vec!["_*_gho".into(), "_*_del".into()],
        4,
        Duration::from_millis(80),
    );
    let post_spec = cat.table_spec(&TableId::new("shop", "items")).unwrap();
    MultiplexedCdcStream::register_table_schema(&mut failover_cdc, &post_spec).unwrap();

    admin.execute("INSERT INTO shop.items (id, name, qty) VALUES (4, 'after_gtid_seek', 88)").unwrap();
    let mut gtid_seek_ids = Vec::new();
    let mut gtid_seek_committed = false;
    let dl2 = Instant::now() + Duration::from_secs(10);
    while !gtid_seek_committed && Instant::now() < dl2 {
        if let Some(ev) = failover_cdc.next_event().unwrap() {
            match ev {
                CdcEvent::Data { batch, .. } => {
                    let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    for r in 0..ids.len() { gtid_seek_ids.push(ids.value(r)); }
                }
                CdcEvent::Commit { .. } if !gtid_seek_ids.is_empty() => gtid_seek_committed = true,
                _ => {}
            }
        }
    }
    assert_eq!(gtid_seek_ids, vec![4], "COM_BINLOG_DUMP_GTID re-seek must deliver ONLY id=4 with ZERO duplicates of 1..3");

    // Live mid-stream failover: kill active dump connection on server -> cycles past dead_port -> live_port via GTID!
    let pl = admin
        .query("SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%'")
        .unwrap();
    for row in &pl.rows {
        if let Some(id_b) = row[0].as_deref() {
            let pid = std::str::from_utf8(id_b).unwrap();
            let _ = admin.execute(&format!("KILL CONNECTION {pid}"));
        }
    }
    thread::sleep(Duration::from_millis(100));
    admin.execute("INSERT INTO shop.items (id, name, qty) VALUES (44, 'after_live_kill_failover', 91)").unwrap();
    let mut after_kill_ids = Vec::new();
    let dl_kill = Instant::now() + Duration::from_secs(12);
    while after_kill_ids.is_empty() && Instant::now() < dl_kill {
        if let Some(CdcEvent::Data { batch, .. }) = failover_cdc.next_event().unwrap() {
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..ids.len() { after_kill_ids.push(ids.value(r)); }
        }
    }
    assert_eq!(after_kill_ids, vec![44], "live KILL CONNECTION failover must cycle past dead_port and resume via GTID");
    drop(failover_cdc);

    // 4. Purged binlog fast-fail -> ConnectorError::PreflightRejected!
    admin.execute("FLUSH BINARY LOGS").unwrap();
    admin.execute("INSERT INTO shop.items (id, name, qty) VALUES (5, 'new_log', 99)").unwrap();
    admin.execute("FLUSH BINARY LOGS").unwrap();
    let logs_qr = admin.query("SHOW BINARY LOGS").unwrap();
    let latest_log = std::str::from_utf8(logs_qr.rows.last().unwrap()[0].as_deref().unwrap()).unwrap().to_string();
    admin.execute(&format!("PURGE BINARY LOGS TO '{latest_log}'")).unwrap();

    let mut purged_cdc = MysqlBinlogStream::new(
        MysqlWireClient::connect(&native_cfg).unwrap(),
        204,
        MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
    )
    .with_edge_options(Vec::new(), false, Vec::new(), 0, Duration::from_millis(50));
    let purge_err = purged_cdc.next_event().expect_err("purged binlog MUST fail fast");
    assert!(
        matches!(purge_err, ConnectorError::PreflightRejected(_)),
        "purged binlog must return PreflightRejected, got {purge_err:?}"
    );

    // 5. Live `deltaring doctor` & C1 `run_job_reconcile --repair`
    admin.execute("CREATE DATABASE IF NOT EXISTS dst_shop").unwrap();
    admin.execute("CREATE TABLE shop.rec_my (id BIGINT PRIMARY KEY, val INT NOT NULL)").unwrap();
    admin.execute("INSERT INTO shop.rec_my VALUES (1, 10), (2, 20), (3, 30)").unwrap();
    admin.execute("CREATE TABLE dst_shop.rec_my (id BIGINT PRIMARY KEY, val INT NOT NULL)").unwrap();
    admin.execute("INSERT INTO dst_shop.rec_my VALUES (1, 10), (2, 999)").unwrap();

    let rec_ckpt = std::env::temp_dir().join(ephemeral_token("dr_my_rec"));
    let yaml = format!(
        r#"version: 1
name: mysql8_e2e_rec
read_mode: snapshot_then_cdc
write_mode: upsert
source:
  kind: mysql
  host: 127.0.0.1
  port: {}
  user: native_u
  password: "{}"
  database: shop
tables:
  namespaces: ["shop"]
  include: ["shop.rec_my"]
sink:
  kind: mysql
  host: 127.0.0.1
  port: {}
  user: native_u
  password: "{}"
  database: dst_shop
  target_namespace: dst_shop
state:
  checkpoint_dir: "{}"
"#,
        my.host_port,
        native_pass,
        my.host_port,
        native_pass,
        rec_ckpt.display().to_string().replace('\\', "/"),
    );
    let job = parse_job_yaml_expanded(&yaml).unwrap();
    let doc = run_doctor_checks(&job);
    assert!(doc.healthy, "MySQL 8.0 live doctor failed: {doc:#?}");

    let mut host = LiveMysqlHost;
    let rep0 = run_job_reconcile(
        &job,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: false, ..Default::default() },
    )
    .expect("MySQL C1 drift check");
    assert!(!rep0.all_matched, "initial reconcile must detect intentional drift");

    let rep1 = run_job_reconcile(
        &job,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    )
    .expect("MySQL C1 live reconcile --repair");
    assert!(rep1.all_matched, "post-repair MySQL report must match: {rep1:#?}");
    assert!(rep1.tables[0].repair.as_ref().is_some_and(|r| r.upserts_applied >= 2));

    let rep2 = run_job_reconcile(
        &job,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: false, ..Default::default() },
    )
    .expect("MySQL post-repair verify");
    assert!(rep2.all_matched, "post-repair MySQL tables must match 100%: {rep2:#?}");
    let _ = std::fs::remove_dir_all(&rec_ckpt);
    println!("REAL_MYSQL8_PROD_EDGE_E2E=PASS");
}

fn write_my_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let n = payload.len();
    let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq];
    s.write_all(&hdr).unwrap();
    s.write_all(payload).unwrap();
    s.flush().unwrap();
}

fn read_my_pkt(s: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).unwrap();
    let n = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut buf = vec![0u8; n];
    s.read_exact(&mut buf).unwrap();
    (hdr[3], buf)
}

#[test]
#[ignore = "runs alongside Tier-2 MySQL/MariaDB suite to verify MariaDB GTID wire handshake & 0xA2/0xA3 decoding"]
fn mariadb_gtid_handshake_and_events_wire_e2e() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        // Send MariaDB 10.11 HandshakeV10
        let mut hs = vec![10u8];
        hs.extend_from_slice(b"10.11.6-MariaDB\0");
        hs.extend_from_slice(&1u32.to_le_bytes()); // conn_id
        hs.extend_from_slice(b"12345678\0"); // seed part 1 + filler
        hs.extend_from_slice(&0xF7FFu16.to_le_bytes()); // cap_lo
        hs.push(45); // utf8mb4
        hs.extend_from_slice(&0x0002u16.to_le_bytes()); // status
        hs.extend_from_slice(&0x0008u16.to_le_bytes()); // cap_hi (CLIENT_PLUGIN_AUTH)
        hs.push(21); // auth_len
        hs.extend_from_slice(&[0u8; 10]);
        hs.extend_from_slice(b"123456789012\0"); // seed part 2
        hs.extend_from_slice(b"mysql_native_password\0");
        write_my_pkt(&mut s, 0, &hs);
        let (cseq, _resp) = read_my_pkt(&mut s);
        write_my_pkt(&mut s, cseq.wrapping_add(1), &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]); // OK

        // Expect SET NAMES, SET @source_binlog_checksum, SET @mariadb_slave_capability=4, SET @slave_connect_state, COM_BINLOG_DUMP
        let mut saw_cap = false;
        let mut saw_state = false;
        loop {
            let (_qseq, pkt) = read_my_pkt(&mut s);
            if pkt[0] == 0x03 {
                let sql = std::str::from_utf8(&pkt[1..]).unwrap();
                if sql.contains("@mariadb_slave_capability = 4") { saw_cap = true; }
                if sql.contains("@slave_connect_state = '0-1-10'") { saw_state = true; }
                write_my_pkt(&mut s, 1, &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]);
            } else if pkt[0] == 0x12 {
                // COM_BINLOG_DUMP: send GTID_LIST_EVENT (0xA3) + transactional GTID_EVENT (0xA2) + XID (16) + EOF
                let wrap_ev = |etype: u8, body: &[u8]| -> Vec<u8> {
                    let total = (19 + body.len() + 4) as u32;
                    let mut p = vec![0x00]; // binlog OK marker
                    p.extend_from_slice(&1700000000u32.to_le_bytes());
                    p.push(etype);
                    p.extend_from_slice(&7u32.to_le_bytes()); // server_id=7
                    p.extend_from_slice(&total.to_le_bytes());
                    p.extend_from_slice(&100u32.to_le_bytes());
                    p.extend_from_slice(&0u16.to_le_bytes());
                    p.extend_from_slice(body);
                    let crc = deltaring_connectors::auth_crypto::crc32_ieee(&p[1..]);
                    p.extend_from_slice(&crc.to_le_bytes());
                    p
                };
                // 0xA3 GTID_LIST_EVENT: 0-1-10
                let mut gl = Vec::new();
                gl.extend_from_slice(&1u32.to_le_bytes());
                gl.extend_from_slice(&0u32.to_le_bytes());
                gl.extend_from_slice(&1u32.to_le_bytes());
                gl.extend_from_slice(&10u64.to_le_bytes());
                write_my_pkt(&mut s, 1, &wrap_ev(0xA3, &gl));

                // 0xA2 GTID_EVENT: domain=0, seq=11, flags=0 (transactional -> emits Begin!)
                let mut ge = Vec::new();
                ge.extend_from_slice(&11u64.to_le_bytes());
                ge.extend_from_slice(&0u32.to_le_bytes());
                ge.push(0x00);
                write_my_pkt(&mut s, 2, &wrap_ev(0xA2, &ge));

                // Subsequent QUERY_EVENT("BEGIN") MUST NOT emit a duplicate Begin!
                let mut qbegin = vec![0u8; 13];
                qbegin.push(0); // empty default_db NUL
                qbegin.extend_from_slice(b"BEGIN");
                write_my_pkt(&mut s, 3, &wrap_ev(2, &qbegin));

                // XID_EVENT (16) -> commits MariaDB GTID 0-7-11!
                write_my_pkt(&mut s, 4, &wrap_ev(16, &55u64.to_le_bytes()));
                write_my_pkt(&mut s, 5, &[0xFE, 0x00, 0x00, 0x02, 0x00]); // EOF
                break;
            }
        }
        assert!(saw_cap, "MariaDB stream must set @mariadb_slave_capability = 4");
        assert!(saw_state, "MariaDB stream must set @slave_connect_state");
    });

    let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
    let client = MysqlWireClient::connect(&cfg).expect("connect MariaDB wire server");
    assert!(client.is_mariadb());
    let mut stream = MysqlBinlogStream::new(
        client,
        99,
        MysqlBinlogCursor { file: String::new(), pos: 4, gtid: Some("0-1-10".into()) },
    )
    .with_edge_options(Vec::new(), true, Vec::new(), 0, Duration::from_millis(50));

    let ev1 = stream.next_event().unwrap();
    assert!(matches!(ev1, Some(CdcEvent::Begin { .. })), "MariaDB transactional 0xA2 must emit Begin");
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-1-10"), "uncommitted MariaDB GTID 11 must NOT merge before XID");
    let ev2 = stream.next_event().unwrap();
    assert!(matches!(ev2, Some(CdcEvent::Commit { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-7-11"), "committed MariaDB GTID must merge on XID");
    srv.join().unwrap();
    println!("REAL_MARIADB_GTID_WIRE_E2E=PASS");
}
