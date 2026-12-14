//! Live Tier-2 Docker E2E Suite for PostgreSQL 16 Production Edge Items (`P2.3`).
//!
//! Spins up an ephemeral in-memory `postgres:16-alpine` container (`--rm --tmpfs ...
//! --label deltaring.ephemeral=true` + RAII `Drop` `docker rm -f -v`), proving:
//! 1. Pure Safe-Rust `SCRAM-SHA-256` & `MD5` auth in BOTH `PgQueryClient` & `PgReplicationClient`
//! 2. `pgoutput` v2 streaming of large in-progress uncommitted transactions (`logical_decoding_work_mem=64kB`)
//!    with `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` spilling to real `FjallStateStore` (`scratch_*`)
//! 3. Partitioned table (`relkind == 'p'`) parent/child routing fold with reordered-column `ATTACH PARTITION`,
//!    zero spurious child DDL, and both `pubviaroot = false` & `pubviaroot = true`
//! 4. Idle database logical heartbeat advancing `pg_replication_slots.confirmed_flush_lsn`
//! 5. Live `deltaring doctor` (`run_doctor_checks`) & C1 `run_job_reconcile` (`--repair`) over SCRAM-SHA-256
//!
//! Run serially:
//! `cargo test -p deltaring-connectors --test real_pg16_prod_edge_e2e -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, Int32Array, Int64Array, StringViewArray};
use deltaring_connector::{
    parse_job_yaml_expanded, run_job_reconcile, BatchTransformStage, CdcEvent, ConnectorError,
    JobConnectorHost, JobSpec, ManagedBatchSource, ManagedTableSink, MultiplexedCdcStream,
    NamespaceFilter, OpaqueCursor, ReconcileMode, ReconcileOptions, SinkConfig, SourceConfig,
    SourceMetadata, TableId, TableSpec, TableVoqSegment, VoqConfig, VoqCoordinator,
};
use deltaring_connectors::{
    open_batch_source, open_cdc_stream, open_sink_as_batch_source, open_table_sink, parse_pg_lsn,
    run_doctor_checks, PgCatalogSplitAdapter, PgMultiplexedCdcStream, PgQueryClient,
    PgReplicationClient, PgReplicationClientConfig,
};
use deltaring_state::FjallStateStore;

const PG_IMAGE: &str = "postgres:16-alpine";

fn ephemeral_token(prefix: &str) -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), ns % 1_000_000_000)
}

fn reserve_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind port");
    l.local_addr().unwrap().port()
}

struct EphemeralPg16 {
    container_id: String,
    host_port: u16,
    scram_pass: String,
}

impl EphemeralPg16 {
    fn start() -> Self {
        let host_port = reserve_port();
        let scram_pass = ephemeral_token("pgscram");
        let port_map = format!("127.0.0.1:{host_port}:5432");
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "--tmpfs", "/var/lib/postgresql/data:rw,size=256m",
                "-p", &port_map,
                "-e", "POSTGRES_USER=postgres",
                "-e", &format!("POSTGRES_PASSWORD={scram_pass}"),
                "-e", "POSTGRES_DB=testdb",
                "-e", "POSTGRES_HOST_AUTH_METHOD=scram-sha-256",
                PG_IMAGE,
                "-c", "wal_level=logical",
                "-c", "max_replication_slots=8",
                "-c", "max_wal_senders=8",
                "-c", "logical_decoding_work_mem=64kB",
            ])
            .output()
            .expect("docker run postgres:16-alpine");
        assert!(out.status.success(), "docker run pg16 failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let guard = Self { container_id, host_port, scram_pass };
        guard.wait_ready();
        guard
    }

    fn cfg(&self, user: &str, pass: &str) -> PgReplicationClientConfig {
        let mut c = PgReplicationClientConfig::new("127.0.0.1", self.host_port, user, "testdb");
        c.auth_credential = Some(pass.to_string());
        c.connect_timeout = Duration::from_secs(5);
        c.io_timeout = Duration::from_secs(10);
        c
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(40);
        let cfg = self.cfg("postgres", &self.scram_pass);
        while Instant::now() < deadline {
            if let Ok(mut q) = PgQueryClient::connect(&cfg) {
                if q.query_rows("SELECT 1").is_ok() {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(300));
        }
        panic!("ephemeral PG16 {} did not become ready on port {}", self.container_id, self.host_port);
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

struct LivePgHost;
impl JobConnectorHost for LivePgHost {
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

fn query_slot_flush_lsn(q: &mut PgQueryClient, slot: &str) -> u64 {
    let res = q
        .query_rows(&format!(
            "SELECT COALESCE(confirmed_flush_lsn::text, '0/0') FROM pg_replication_slots WHERE slot_name = '{slot}'"
        ))
        .unwrap();
    let s = std::str::from_utf8(res.rows[0][0].as_deref().unwrap()).unwrap();
    parse_pg_lsn(s).unwrap()
}

#[test]
#[ignore = "requires Docker daemon for ephemeral postgres:16-alpine"]
fn pg16_scram_md5_streaming_v2_partitions_heartbeat_doctor_and_reconcile_e2e() {
    let pg = EphemeralPg16::start();
    let scram_cfg = pg.cfg("postgres", &pg.scram_pass);

    // 1. Verify SCRAM-SHA-256 auth on BOTH PgQueryClient & PgReplicationClient + wrong-password rejection
    let mut admin = PgQueryClient::connect(&scram_cfg).expect("SCRAM-SHA-256 PgQueryClient");
    let mut repl_scram = PgReplicationClient::connect(&scram_cfg).expect("SCRAM-SHA-256 PgReplicationClient");
    let sys = repl_scram.identify_system().expect("IDENTIFY_SYSTEM over SCRAM");
    assert!(!sys.system_id.is_empty());
    repl_scram.close().unwrap();
    assert!(PgQueryClient::connect(&pg.cfg("postgres", "wrong_pw_000")).is_err());

    // Provision MD5 user + pg_hba.conf rule and verify MD5 auth on BOTH query & replication clients!
    let md5_pass = ephemeral_token("pgmd5");
    admin.execute("SET password_encryption = 'md5'").unwrap();
    admin
        .execute(&format!("CREATE ROLE md5_tester WITH LOGIN REPLICATION SUPERUSER PASSWORD '{md5_pass}'"))
        .unwrap();
    admin.execute("SET password_encryption = 'scram-sha-256'").unwrap();
    let hba_patch = Command::new("docker")
        .args([
            "exec", &pg.container_id, "sh", "-c",
            "sed -i '1i host all md5_tester all md5\\nhost replication md5_tester all md5' /var/lib/postgresql/data/pg_hba.conf",
        ])
        .output()
        .expect("patch pg_hba.conf");
    assert!(hba_patch.status.success());
    admin.execute("SELECT pg_reload_conf()").unwrap();
    thread::sleep(Duration::from_millis(200));

    let md5_cfg = pg.cfg("md5_tester", &md5_pass);
    let mut q_md5 = PgQueryClient::connect(&md5_cfg).expect("MD5 PgQueryClient");
    assert_eq!(q_md5.query_rows("SELECT 42").unwrap().rows.len(), 1);
    q_md5.close().unwrap();
    let mut r_md5 = PgReplicationClient::connect(&md5_cfg).expect("MD5 PgReplicationClient");
    assert!(!r_md5.identify_system().unwrap().system_id.is_empty());
    r_md5.close().unwrap();

    // 2. pgoutput v2 streaming large uncommitted txn + SAVEPOINT / ROLLBACK TO SAVEPOINT -> real Fjall spill!
    admin
        .execute("CREATE TABLE public.big_stream (id BIGINT PRIMARY KEY, payload TEXT NOT NULL)")
        .unwrap();
    admin
        .execute("ALTER TABLE public.big_stream ALTER COLUMN payload SET STORAGE EXTERNAL")
        .unwrap();
    admin.execute("CREATE PUBLICATION pub_v2 FOR TABLE public.big_stream").unwrap();
    let mut catalog = PgCatalogSplitAdapter::new(PgQueryClient::connect(&scram_cfg).unwrap(), 1, false);
    let big_spec = catalog.table_spec(&TableId::new("public", "big_stream")).unwrap();

    let mut v2_stream = PgMultiplexedCdcStream::connect(
        &scram_cfg, "slot_v2", "pub_v2", true, 1, std::slice::from_ref(&big_spec), None, Duration::from_millis(100),
    )
    .unwrap()
    .with_edge_options(true, Duration::from_millis(200), true);
    let _fence = v2_stream.fence_cursor().unwrap();

    // Start streaming (enters CopyBoth with proto_version='2', streaming='on')
    assert!(v2_stream.next_event().unwrap().is_none());

    // Execute a >250KB uncompressed transaction with a >120KB rolled-back SAVEPOINT
    // (`logical_decoding_work_mem=64kB` + `STORAGE EXTERNAL` forces real PG16 v2 streaming & StreamAbort!)
    let mut writer = PgQueryClient::connect(&scram_cfg).unwrap();
    writer.execute("BEGIN").unwrap();
    writer
        .execute("INSERT INTO public.big_stream SELECT g, 'K' || repeat(md5(g::text), 50) FROM generate_series(1, 50) g")
        .unwrap();
    writer.execute("SAVEPOINT sp_abort").unwrap();
    writer
        .execute("INSERT INTO public.big_stream SELECT g, 'R' || repeat(md5(g::text), 50) FROM generate_series(1001, 1080) g")
        .unwrap();
    writer.execute("ROLLBACK TO SAVEPOINT sp_abort").unwrap();
    writer
        .execute("INSERT INTO public.big_stream SELECT g, 'S' || repeat(md5(g::text), 50) FROM generate_series(51, 80) g")
        .unwrap();
    writer.execute("COMMIT").unwrap();

    // Also run a second large streaming txn that ends in full ROLLBACK (`StreamAbort { xid, subxid: xid }`)
    writer.execute("BEGIN").unwrap();
    writer
        .execute("INSERT INTO public.big_stream SELECT g, 'X' || repeat(md5(g::text), 50) FROM generate_series(2001, 2080) g")
        .unwrap();
    writer.execute("ROLLBACK").unwrap();
    writer.close().unwrap();

    let fjall_dir = std::env::temp_dir().join(ephemeral_token("dr_pg_v2_fjall"));
    let store = Arc::new(FjallStateStore::open(&fjall_dir, 8 * 1024 * 1024).expect("open FjallStateStore"));
    let mut voq = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: 8 * 1024, max_consecutive_table_errors: 3 },
        store,
    )
    .unwrap();
    voq.register_table(big_spec.id.clone(), None);

    let mut saw_sub_abort = false;
    let mut saw_full_abort = false;
    let mut committed_ids = BTreeMap::new();
    let dl = Instant::now() + Duration::from_secs(15);
    while Instant::now() < dl && (committed_ids.len() < 80 || !saw_full_abort) {
        if let Some(ev) = v2_stream.next_event().unwrap() {
            if matches!(ev, CdcEvent::SubAbort { .. }) { saw_sub_abort = true; }
            if matches!(ev, CdcEvent::Abort { .. }) { saw_full_abort = true; }
            voq.ingest_event(ev).unwrap();
            while voq.has_pending_spilled_commits() {
                voq.pump_spilled_commits(16 * 1024).unwrap();
            }
            while let Some(seg) = voq.pop_next_segment(&big_spec.id) {
                if let TableVoqSegment::Data(items) = seg {
                    for (c, cb) in items {
                        let ids = cb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                        let txt = cb.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                        for r in 0..ids.len() {
                            committed_ids.insert(ids.value(r), txt.value(r).chars().next().unwrap());
                        }
                        voq.mark_table_committed(&big_spec.id, c);
                    }
                }
            }
        }
    }
    assert!(saw_sub_abort, "must observe real PG16 pgoutput v2 StreamAbort for rolled-back SAVEPOINT");
    assert!(saw_full_abort, "must observe real PG16 pgoutput v2 StreamAbort for full ROLLBACK");
    assert_eq!(committed_ids.len(), 80, "must commit exact 80 surviving rows (0 rolled-back savepoint/txn leaks)");
    assert!(committed_ids.keys().all(|&id| (1..=80).contains(&id)));
    assert_eq!(voq.total_staged_txn_bytes(), 0);
    drop(voq);
    let _ = std::fs::remove_dir_all(&fjall_dir);

    // 3. Idle database logical heartbeat advancing `pg_replication_slots.confirmed_flush_lsn`
    let before_hb_lsn = query_slot_flush_lsn(&mut admin, "slot_v2");
    thread::sleep(Duration::from_millis(300));
    let mut hb_advanced = false;
    let hb_dl = Instant::now() + Duration::from_secs(8);
    while !hb_advanced && Instant::now() < hb_dl {
        if let Some(CdcEvent::Commit { cursor, .. }) = v2_stream.next_event().unwrap() {
            v2_stream.ack_cursor(&cursor).unwrap();
            thread::sleep(Duration::from_millis(150));
            if query_slot_flush_lsn(&mut admin, "slot_v2") > before_hb_lsn {
                hb_advanced = true;
            }
        }
    }
    assert!(hb_advanced, "idle logical heartbeat must advance confirmed_flush_lsn beyond {before_hb_lsn:#x}");
    drop(v2_stream);

    // 4. Partitioned table (`relkind == 'p'`) parent/child routing fold + reordered ATTACH PARTITION + DDL dedup
    admin
        .execute("CREATE TABLE public.orders_part (id BIGINT NOT NULL, region TEXT NOT NULL, amt INT NOT NULL, PRIMARY KEY (id, region)) PARTITION BY LIST (region)")
        .unwrap();
    admin
        .execute("CREATE TABLE public.orders_us PARTITION OF public.orders_part FOR VALUES IN ('US')")
        .unwrap();
    admin
        .execute("CREATE PUBLICATION pub_part FOR TABLE public.orders_part WITH (publish_via_partition_root = false)")
        .unwrap();

    let mut fold_cat = PgCatalogSplitAdapter::new(PgQueryClient::connect(&scram_cfg).unwrap(), 2, false)
        .with_fold_partitioned_tables(true);
    let listed = fold_cat.list_tables(&NamespaceFilter { catalog: None, namespaces: Some(vec!["public".into()]) }).unwrap();
    assert!(listed.iter().any(|t| t.name == "orders_part"), "must discover partitioned parent orders_part");
    assert!(!listed.iter().any(|t| t.name == "orders_us"), "must hide child partition orders_us when folding");
    let part_spec = fold_cat.table_spec(&TableId::new("public", "orders_part")).unwrap();

    let mut part_stream = PgMultiplexedCdcStream::connect(
        &scram_cfg, "slot_part", "pub_part", true, 2, std::slice::from_ref(&part_spec), None, Duration::from_millis(100),
    )
    .unwrap()
    .with_edge_options(true, Duration::from_secs(30), true);
    let _ = part_stream.fence_cursor().unwrap();
    assert!(part_stream.next_event().unwrap().is_none());

    // Dynamically ATTACH a child table whose physical column order is REORDERED (amt, id, region)!
    admin
        .execute("CREATE TABLE public.orders_eu (amt INT NOT NULL, id BIGINT NOT NULL, region TEXT NOT NULL)")
        .unwrap();
    admin
        .execute("ALTER TABLE public.orders_part ATTACH PARTITION public.orders_eu FOR VALUES IN ('EU')")
        .unwrap();
    admin.execute("INSERT INTO public.orders_part (id, region, amt) VALUES (10, 'US', 500), (20, 'EU', 900)").unwrap();

    let mut folded_rows = BTreeMap::new();
    let mut ddl_events = 0usize;
    let pdl = Instant::now() + Duration::from_secs(10);
    while folded_rows.len() < 2 && Instant::now() < pdl {
        if let Some(ev) = part_stream.next_event().unwrap() {
            match ev {
                CdcEvent::SchemaChanged { .. } => ddl_events += 1,
                CdcEvent::Data { table, batch, .. } => {
                    assert_eq!(table, TableId::new("public", "orders_part"), "child row must fold to logical parent");
                    let id = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                    let reg = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string();
                    let amt = batch.batch.payload.column(2).as_any().downcast_ref::<Int32Array>().unwrap().value(0);
                    folded_rows.insert(id, (reg, amt));
                }
                _ => {}
            }
        }
    }
    assert_eq!(ddl_events, 0, "reordered child partition must NOT trigger spurious SchemaChanged DDL");
    assert_eq!(folded_rows.get(&10), Some(&("US".to_string(), 500)));
    assert_eq!(folded_rows.get(&20), Some(&("EU".to_string(), 900)));

    // Single child-partition TRUNCATE must NOT emit full-parent Truncate!
    admin.execute("TRUNCATE public.orders_us").unwrap();
    admin.execute("INSERT INTO public.orders_part (id, region, amt) VALUES (21, 'US', 550)").unwrap();
    let mut saw_trunc = false;
    let mut saw_post_trunc = false;
    let tdl = Instant::now() + Duration::from_secs(8);
    while !saw_post_trunc && Instant::now() < tdl {
        if let Some(ev) = part_stream.next_event().unwrap() {
            match ev {
                CdcEvent::Truncate { .. } => saw_trunc = true,
                CdcEvent::Data { batch, .. } => {
                    let id = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                    if id == 21 { saw_post_trunc = true; }
                }
                _ => {}
            }
        }
    }
    assert!(!saw_trunc, "single child-partition TRUNCATE must NOT wipe folded parent");
    assert!(saw_post_trunc);
    drop(part_stream);

    // Also verify publish_via_partition_root = true routes child inserts natively to parent!
    admin
        .execute("CREATE PUBLICATION pub_part_root FOR TABLE public.orders_part WITH (publish_via_partition_root = true)")
        .unwrap();
    let mut root_stream = PgMultiplexedCdcStream::connect(
        &scram_cfg, "slot_part_root", "pub_part_root", true, 3, std::slice::from_ref(&part_spec), None, Duration::from_millis(100),
    )
    .unwrap()
    .with_edge_options(true, Duration::from_secs(30), true);
    let _ = root_stream.fence_cursor().unwrap();
    assert!(root_stream.next_event().unwrap().is_none());
    admin.execute("INSERT INTO public.orders_part (id, region, amt) VALUES (30, 'EU', 1200)").unwrap();
    let mut root_row = None;
    let rdl = Instant::now() + Duration::from_secs(8);
    while root_row.is_none() && Instant::now() < rdl {
        if let Some(CdcEvent::Data { table, batch, .. }) = root_stream.next_event().unwrap() {
            assert_eq!(table, TableId::new("public", "orders_part"));
            let id = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            let reg = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string();
            let amt = batch.batch.payload.column(2).as_any().downcast_ref::<Int32Array>().unwrap().value(0);
            root_row = Some((id, reg, amt));
        }
    }
    assert_eq!(root_row, Some((30, "EU".to_string(), 1200)), "pubviaroot=true must fold reordered child partition");
    drop(root_stream);

    // 5. Live `deltaring doctor` & C1 `run_job_reconcile --repair` over SCRAM-SHA-256
    admin.execute("CREATE SCHEMA IF NOT EXISTS dst").unwrap();
    admin.execute("CREATE TABLE public.rec_tbl (id BIGINT PRIMARY KEY, val INT NOT NULL)").unwrap();
    admin.execute("INSERT INTO public.rec_tbl VALUES (1, 100), (2, 200), (3, 300)").unwrap();
    admin.execute("CREATE TABLE dst.rec_tbl (id BIGINT PRIMARY KEY, val INT NOT NULL)").unwrap();
    // Intentionally drift row 2 (val=999) and omit row 3!
    admin.execute("INSERT INTO dst.rec_tbl VALUES (1, 100), (2, 999)").unwrap();
    admin.execute("CREATE PUBLICATION pub_rec FOR TABLE public.rec_tbl").unwrap();

    let rec_ckpt = std::env::temp_dir().join(ephemeral_token("dr_pg_rec"));
    let yaml = format!(
        r#"version: 1
name: pg16_e2e_rec
read_mode: snapshot_then_cdc
write_mode: upsert
source:
  kind: postgres
  host: 127.0.0.1
  port: {}
  user: postgres
  password: "{}"
  database: testdb
  slot_name: slot_rec
  publication: pub_rec
  create_slot: true
tables:
  namespaces: ["public"]
  include: ["public.rec_tbl"]
sink:
  kind: postgres
  host: 127.0.0.1
  port: {}
  user: postgres
  password: "{}"
  database: testdb
  target_namespace: dst
state:
  checkpoint_dir: "{}"
"#,
        pg.host_port,
        pg.scram_pass,
        pg.host_port,
        pg.scram_pass,
        rec_ckpt.display().to_string().replace('\\', "/"),
    );
    let job = parse_job_yaml_expanded(&yaml).unwrap();
    let doc = run_doctor_checks(&job);
    assert!(doc.healthy, "PG16 live doctor failed: {doc:#?}");

    let mut host = LivePgHost;
    let rep0 = run_job_reconcile(
        &job,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: false, ..Default::default() },
    )
    .expect("C1 live drift check");
    assert!(!rep0.all_matched, "initial reconcile must detect intentional drift");

    let rep1 = run_job_reconcile(
        &job,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    )
    .expect("C1 live reconcile --repair");
    assert!(rep1.all_matched, "post-repair PG16 report must match: {rep1:#?}");
    assert!(rep1.tables[0].repair.as_ref().is_some_and(|r| r.upserts_applied >= 2));

    let rep2 = run_job_reconcile(
        &job,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: false, ..Default::default() },
    )
    .expect("post-repair verify");
    assert!(rep2.all_matched, "post-repair PG16 tables must match 100%: {rep2:#?}");
    let _ = std::fs::remove_dir_all(&rec_ckpt);
    println!("REAL_PG16_PROD_EDGE_E2E=PASS");
}
