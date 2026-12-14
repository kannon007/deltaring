//! Live Tier-2 Docker PG16 E2E Suite for M2 Slice-1 `B5.1` Orphan Staging Table GC &
//! Commercial `C2` New-Column DDL Guard (`allow | mask_default | pause_table`) Across Restarts.
//!
//! Spins up an ephemeral in-memory `postgres:16-alpine` container (`--rm --tmpfs ...
//! --label deltaring.ephemeral=true` + RAII `Drop` `docker rm -f -v`), proving:
//! 1. `PgTransactionalSink::cleanup_orphan_staging_tables(pid)` drops unlocked orphan unlogged
//!    `_qst_p{pid}_*` tables, SKIPS locked active tables held by a concurrent session, and SKIPS
//!    other pipelines' `_qst_p{other}_*` tables!
//! 2. Real PG16 logical replication (`pgoutput`) + `MultiTableVoqDriver` + `PrivacyMaskCartridge`
//!    across restart after `ALTER TABLE ADD COLUMN`:
//!    - `allow`: sink evolves and receives plaintext.
//!    - `mask_default`: persisted `baseline_declared_columns` survives restart, evolves sink, and
//!      immediately fail-closed HMAC-tokenizes the new column with ZERO plaintext leak!
//!    - `pause_table`: persisted baseline detects offline DDL on restart BEFORE `sink.apply_plan`,
//!      quarantines ONLY that table with ZERO plaintext leak while sibling table keeps replicating!
//!
//! Run serially:
//! `cargo test -p deltaringd --all-features --test real_pg16_m2_gc_and_c2_guard -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use deltaring_connector::{
    FsSyncCheckpointStore, MultiTableVoqDriver, MultiplexedCdcStream, NewColumnGuardConfig,
    NewColumnPolicy, OpaqueCursor, RingTransformStage, SinkSchemaAdmin, SourceCapabilities,
    SourceMetadata, TableId, TableSpec, VoqConfig, WriteMode,
};
use deltaring_connectors::{
    PgCatalogSplitAdapter, PgCommitMode, PgMultiplexedCdcStream, PgQueryClient,
    PgReplicationClientConfig, PgTransactionalSink,
};
use deltaring_plan::{PrivacyMaskCartridge, PrivacyMaskConfig};
use deltaring_ring::DeterministicRingRuntime;
use deltaring_state::{FjallStateStore, ScopedTempDir};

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
    pass: String,
}

impl EphemeralPg16 {
    fn start() -> Self {
        let host_port = reserve_port();
        let pass = ephemeral_token("pgm2");
        let port_map = format!("127.0.0.1:{host_port}:5432");
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "--tmpfs", "/var/lib/postgresql/data:rw,size=256m",
                "-p", &port_map,
                "-e", "POSTGRES_USER=postgres",
                "-e", &format!("POSTGRES_PASSWORD={pass}"),
                "-e", "POSTGRES_DB=testdb",
                PG_IMAGE,
                "-c", "wal_level=logical",
                "-c", "max_replication_slots=8",
                "-c", "max_wal_senders=8",
                "-c", "max_prepared_transactions=8",
            ])
            .output()
            .expect("docker run postgres:16-alpine");
        assert!(out.status.success(), "docker run pg16 failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let guard = Self { container_id, host_port, pass };
        guard.wait_ready();
        guard
    }

    fn cfg(&self) -> PgReplicationClientConfig {
        let mut c = PgReplicationClientConfig::new("127.0.0.1", self.host_port, "postgres", "testdb");
        c.auth_credential = Some(self.pass.clone());
        c.connect_timeout = Duration::from_secs(5);
        c.io_timeout = Duration::from_secs(10);
        c
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(40);
        let cfg = self.cfg();
        while Instant::now() < deadline {
            if let Ok(mut q) = PgQueryClient::connect(&cfg) {
                if q.query_rows("SELECT 1").is_ok() {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(250));
        }
        panic!("ephemeral PG16 {} did not become ready", self.container_id);
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

fn pg_table_exists(q: &mut PgQueryClient, schema: &str, name: &str) -> bool {
    let sql = format!(
        "SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{schema}' AND c.relname = '{name}'"
    );
    !q.query_rows(&sql).unwrap().rows.is_empty()
}

fn pg_query_texts(q: &mut PgQueryClient, sql: &str) -> Vec<String> {
    q.query_rows(sql)
        .unwrap()
        .rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .map(|b| String::from_utf8(b).unwrap())
        .collect()
}

fn build_privacy_stage(pipeline_id: u32, ord: u32) -> Box<dyn deltaring_connector::BatchTransformStage> {
    let cart = PrivacyMaskCartridge::new(PrivacyMaskConfig {
        key: "ephemeral-pg16-c2-test-key".into(),
        default_domain: "c2_pg16".into(),
        rules: vec![],
    })
    .unwrap();
    let fc = cart.fail_closed_columns_handle();
    let rt = DeterministicRingRuntime::new(None, vec![Box::new(cart)], None);
    Box::new(RingTransformStage::new(pipeline_id, ord, false, rt, None).with_fail_closed_mask_cols(fc))
}

fn open_pg_cdc(
    cfg: &PgReplicationClientConfig,
    slot: &str,
    pub_name: &str,
    pipeline_id: u32,
    tables: &[TableSpec],
    resume_cursor: Option<&OpaqueCursor>,
) -> PgMultiplexedCdcStream {
    let mut stream = PgMultiplexedCdcStream::connect(
        cfg,
        slot,
        pub_name,
        resume_cursor.is_none(),
        pipeline_id,
        tables,
        resume_cursor,
        Duration::from_millis(100),
    )
    .expect("connect pg cdc stream");
    if resume_cursor.is_none() {
        let _ = stream.next_event().expect("start pgoutput slot before writes");
    }
    stream
}

fn pump_until(
    driver: &mut MultiTableVoqDriver<FsSyncCheckpointStore>,
    cdc: &mut PgMultiplexedCdcStream,
    pred: impl Fn(&mut PgQueryClient) -> bool,
    q: &mut PgQueryClient,
    timeout: Duration,
) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let _ = driver.step_cdc_round(cdc, 32).expect("step_cdc_round");
        if pred(q) {
            return;
        }
        thread::sleep(Duration::from_millis(80));
    }
    panic!("timed out waiting for PG16 replication condition");
}

#[test]
#[ignore = "requires local Docker daemon (postgres:16-alpine tmpfs)"]
fn real_pg16_b5_orphan_staging_gc_and_c2_new_column_guard_across_restarts() {
    let pg = EphemeralPg16::start();
    let cfg = pg.cfg();
    let mut admin = PgQueryClient::connect(&cfg).expect("admin conn");
    let mut locker = PgQueryClient::connect(&cfg).expect("locker conn");

    // =========================================================================
    // PART 1 (B5.1): Real PG16 Orphan `_qst_p{pid}_*` Staging Table GC
    // =========================================================================
    admin.execute("CREATE SCHEMA dst_gc").unwrap();
    admin.execute("CREATE UNLOGGED TABLE dst_gc.\"_qst_p77_aaaaaaaaaaaa_1\" (id INT)").unwrap();
    admin.execute("CREATE UNLOGGED TABLE dst_gc.\"_qst_p77_bbbbbbbbbbbb_2\" (id INT)").unwrap();
    admin.execute("CREATE UNLOGGED TABLE dst_gc.\"_qst_p99_cccccccccccc_1\" (id INT)").unwrap();

    // Hold a real PostgreSQL table lock on `_qst_p77_bbbbbbbbbbbb_2` in a concurrent session!
    locker.execute("BEGIN").unwrap();
    locker.execute("LOCK TABLE dst_gc.\"_qst_p77_bbbbbbbbbbbb_2\" IN ACCESS SHARE MODE").unwrap();

    let mut gc_sink = PgTransactionalSink::new(
        PgQueryClient::connect(&cfg).unwrap(),
        TableId::new("dst_gc", "dummy"),
        vec!["id".into()],
    )
    .with_pipeline_id(77)
    .with_commit_mode(PgCommitMode::Prepared2Pc);

    let dropped = gc_sink.cleanup_orphan_staging_tables(77).expect("cleanup_orphan_staging_tables");
    assert_eq!(dropped, 1, "must drop ONLY the unlocked orphan table for pipeline 77");
    assert!(!pg_table_exists(&mut admin, "dst_gc", "_qst_p77_aaaaaaaaaaaa_1"), "unlocked orphan must be dropped");
    assert!(pg_table_exists(&mut admin, "dst_gc", "_qst_p77_bbbbbbbbbbbb_2"), "locked active staging table MUST be skipped");
    assert!(pg_table_exists(&mut admin, "dst_gc", "_qst_p99_cccccccccccc_1"), "other pipeline's staging table MUST be skipped");
    locker.execute("ROLLBACK").unwrap();

    // =========================================================================
    // PART 2 (C2): Real PG16 `ALTER TABLE ADD COLUMN` Across Restarts
    //              under `allow` | `mask_default` | `pause_table`
    // =========================================================================
    admin.execute("CREATE SCHEMA src_c2; CREATE SCHEMA dst_c2;").unwrap();
    admin.execute("CREATE TABLE src_c2.t_allow (id INT PRIMARY KEY, name TEXT NOT NULL)").unwrap();
    admin.execute("CREATE TABLE src_c2.t_mask (id INT PRIMARY KEY, name TEXT NOT NULL)").unwrap();
    admin.execute("CREATE TABLE src_c2.t_pause (id INT PRIMARY KEY, name TEXT NOT NULL)").unwrap();
    admin.execute("CREATE TABLE src_c2.t_sibling (id INT PRIMARY KEY, name TEXT NOT NULL)").unwrap();
    admin.execute("CREATE PUBLICATION pub_c2 FOR TABLE src_c2.t_allow, src_c2.t_mask, src_c2.t_pause, src_c2.t_sibling").unwrap();

    let mut catalog = PgCatalogSplitAdapter::new(PgQueryClient::connect(&cfg).unwrap(), 1, false);

    // --- Case A: `allow` across restart ---
    let dir_a = ScopedTempDir::new("pg16_c2_allow");
    let spec_a_v1 = catalog.table_spec(&TableId::new("src_c2", "t_allow")).unwrap();
    {
        let fjall = Arc::new(FjallStateStore::open(dir_a.join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut drv = MultiTableVoqDriver::new(101, SourceCapabilities::default(), VoqConfig::default(), fjall, FsSyncCheckpointStore::new(dir_a.path()).unwrap())
            .unwrap()
            .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::Allow, declared_columns: BTreeMap::new() });
        let sink = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_allow"), vec!["id".into()]).with_pipeline_id(101);
        drv.register_table_sink(spec_a_v1.clone(), Box::new(sink), WriteMode::Upsert).unwrap();
        let mut cdc = open_pg_cdc(&cfg, "slot_c2_allow", "pub_c2", 101, &[spec_a_v1], None);
        admin.execute("INSERT INTO src_c2.t_allow VALUES (1, 'a1')").unwrap();
        pump_until(&mut drv, &mut cdc, |q| pg_query_texts(q, "SELECT name FROM dst_c2.t_allow WHERE id = 1") == vec!["a1"], &mut admin, Duration::from_secs(10));
    }
    admin.execute("ALTER TABLE src_c2.t_allow ADD COLUMN notes TEXT").unwrap();
    admin.execute("INSERT INTO src_c2.t_allow VALUES (2, 'a2', 'hello_allow')").unwrap();
    catalog.invalidate_cache();
    let spec_a_v2 = catalog.table_spec(&TableId::new("src_c2", "t_allow")).unwrap();
    {
        let fjall = Arc::new(FjallStateStore::open(dir_a.join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut drv = MultiTableVoqDriver::new(101, SourceCapabilities::default(), VoqConfig::default(), fjall, FsSyncCheckpointStore::new(dir_a.path()).unwrap())
            .unwrap()
            .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::Allow, declared_columns: BTreeMap::new() });
        let resume = drv.checkpoint().state.global_min_cursor.clone();
        let sink = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_allow"), vec!["id".into()]).with_pipeline_id(101);
        drv.register_table_sink(spec_a_v2.clone(), Box::new(sink), WriteMode::Upsert).unwrap();
        let mut cdc = open_pg_cdc(&cfg, "slot_c2_allow", "pub_c2", 101, &[spec_a_v2], resume.as_ref());
        pump_until(&mut drv, &mut cdc, |q| pg_query_texts(q, "SELECT notes FROM dst_c2.t_allow WHERE id = 2") == vec!["hello_allow"], &mut admin, Duration::from_secs(10));
    }

    // --- Case B: `mask_default` across restart (ZERO plaintext leak!) ---
    let dir_m = ScopedTempDir::new("pg16_c2_mask");
    let spec_m_v1 = catalog.table_spec(&TableId::new("src_c2", "t_mask")).unwrap();
    {
        let fjall = Arc::new(FjallStateStore::open(dir_m.join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut drv = MultiTableVoqDriver::new(102, SourceCapabilities::default(), VoqConfig::default(), fjall, FsSyncCheckpointStore::new(dir_m.path()).unwrap())
            .unwrap()
            .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::MaskDefault, declared_columns: BTreeMap::new() });
        let sink = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_mask"), vec!["id".into()]).with_pipeline_id(102);
        drv.register_table_sink_with_transform(spec_m_v1.clone(), Box::new(sink), WriteMode::Upsert, Some(build_privacy_stage(102, 1))).unwrap();
        assert!(drv.checkpoint().baseline_declared_columns.contains_key(&spec_m_v1.id.canonical_key()));
        let mut cdc = open_pg_cdc(&cfg, "slot_c2_mask", "pub_c2", 102, &[spec_m_v1], None);
        admin.execute("INSERT INTO src_c2.t_mask VALUES (1, 'alice')").unwrap();
        pump_until(&mut drv, &mut cdc, |q| pg_query_texts(q, "SELECT name FROM dst_c2.t_mask WHERE id = 1") == vec!["alice"], &mut admin, Duration::from_secs(10));
    }
    // Offline DDL while daemon stopped!
    admin.execute("ALTER TABLE src_c2.t_mask ADD COLUMN ssn TEXT").unwrap();
    admin.execute("INSERT INTO src_c2.t_mask VALUES (2, 'bob', '123-45-6789')").unwrap();
    catalog.invalidate_cache();
    let spec_m_v2 = catalog.table_spec(&TableId::new("src_c2", "t_mask")).unwrap();
    {
        let fjall = Arc::new(FjallStateStore::open(dir_m.join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut drv = MultiTableVoqDriver::new(102, SourceCapabilities::default(), VoqConfig::default(), fjall, FsSyncCheckpointStore::new(dir_m.path()).unwrap())
            .unwrap()
            .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::MaskDefault, declared_columns: BTreeMap::new() });
        let resume = drv.checkpoint().state.global_min_cursor.clone();
        let sink = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_mask"), vec!["id".into()]).with_pipeline_id(102);
        drv.register_table_sink_with_transform(spec_m_v2.clone(), Box::new(sink), WriteMode::Upsert, Some(build_privacy_stage(102, 1))).unwrap();
        let mut cdc = open_pg_cdc(&cfg, "slot_c2_mask", "pub_c2", 102, &[spec_m_v2], resume.as_ref());
        pump_until(&mut drv, &mut cdc, |q| !pg_query_texts(q, "SELECT ssn FROM dst_c2.t_mask WHERE id = 2").is_empty(), &mut admin, Duration::from_secs(10));
        let masked_ssns = pg_query_texts(&mut admin, "SELECT ssn FROM dst_c2.t_mask WHERE id = 2");
        assert_eq!(masked_ssns.len(), 1);
        assert!(masked_ssns[0].starts_with("tok_"), "undeclared ssn MUST be HMAC-tokenized on restart, got {:?}", masked_ssns[0]);
        assert!(!masked_ssns[0].contains("123-45-6789"), "ZERO plaintext ssn leak allowed!");
    }

    // --- Case C: `pause_table` across restart (quarantines ONLY t_pause; t_sibling keeps replicating!) ---
    let dir_p = ScopedTempDir::new("pg16_c2_pause");
    let spec_p_v1 = catalog.table_spec(&TableId::new("src_c2", "t_pause")).unwrap();
    let spec_s_v1 = catalog.table_spec(&TableId::new("src_c2", "t_sibling")).unwrap();
    {
        let fjall = Arc::new(FjallStateStore::open(dir_p.join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut drv = MultiTableVoqDriver::new(103, SourceCapabilities::default(), VoqConfig::default(), fjall, FsSyncCheckpointStore::new(dir_p.path()).unwrap())
            .unwrap()
            .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::PauseTable, declared_columns: BTreeMap::new() });
        let s1 = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_pause"), vec!["id".into()]).with_pipeline_id(103);
        let s2 = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_sibling"), vec!["id".into()]).with_pipeline_id(103);
        drv.register_table_sink(spec_p_v1.clone(), Box::new(s1), WriteMode::Upsert).unwrap();
        drv.register_table_sink(spec_s_v1.clone(), Box::new(s2), WriteMode::Upsert).unwrap();
        let mut cdc = open_pg_cdc(&cfg, "slot_c2_pause", "pub_c2", 103, &[spec_p_v1, spec_s_v1.clone()], None);
        admin.execute("INSERT INTO src_c2.t_pause VALUES (1, 'p1'); INSERT INTO src_c2.t_sibling VALUES (1, 's1');").unwrap();
        pump_until(
            &mut drv,
            &mut cdc,
            |q| pg_query_texts(q, "SELECT name FROM dst_c2.t_pause WHERE id = 1") == vec!["p1"]
                && pg_query_texts(q, "SELECT name FROM dst_c2.t_sibling WHERE id = 1") == vec!["s1"],
            &mut admin,
            Duration::from_secs(10),
        );
    }
    // Offline DDL on t_pause ONLY + writes to BOTH tables!
    admin.execute("ALTER TABLE src_c2.t_pause ADD COLUMN secret_col TEXT").unwrap();
    admin.execute("INSERT INTO src_c2.t_pause VALUES (2, 'p2', 'LEAK_FORBIDDEN')").unwrap();
    admin.execute("INSERT INTO src_c2.t_sibling VALUES (2, 's2_alive')").unwrap();
    catalog.invalidate_cache();
    let spec_p_v2 = catalog.table_spec(&TableId::new("src_c2", "t_pause")).unwrap();
    {
        let fjall = Arc::new(FjallStateStore::open(dir_p.join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut drv = MultiTableVoqDriver::new(103, SourceCapabilities::default(), VoqConfig::default(), fjall, FsSyncCheckpointStore::new(dir_p.path()).unwrap())
            .unwrap()
            .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::PauseTable, declared_columns: BTreeMap::new() });
        let resume = drv.checkpoint().state.global_min_cursor.clone();
        let s1 = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_pause"), vec!["id".into()]).with_pipeline_id(103);
        let s2 = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), TableId::new("dst_c2", "t_sibling"), vec!["id".into()]).with_pipeline_id(103);
        drv.register_table_sink(spec_p_v2.clone(), Box::new(s1), WriteMode::Upsert).unwrap();
        drv.register_table_sink(spec_s_v1.clone(), Box::new(s2), WriteMode::Upsert).unwrap();

        assert_eq!(drv.quarantined_table_ids(), vec![TableId::new("src_c2", "t_pause")]);
        assert_eq!(drv.active_table_ids(), vec![TableId::new("src_c2", "t_sibling")]);

        // Sink dst_c2.t_pause MUST NOT have evolved `secret_col`!
        let sink_cols = pg_query_texts(
            &mut admin,
            "SELECT column_name FROM information_schema.columns WHERE table_schema='dst_c2' AND table_name='t_pause'",
        );
        assert!(!sink_cols.contains(&"secret_col".to_string()), "pause_table MUST reject BEFORE sink.apply_plan!");

        let mut cdc = open_pg_cdc(&cfg, "slot_c2_pause", "pub_c2", 103, &[spec_p_v2, spec_s_v1], resume.as_ref());
        pump_until(
            &mut drv,
            &mut cdc,
            |q| pg_query_texts(q, "SELECT name FROM dst_c2.t_sibling WHERE id = 2") == vec!["s2_alive"],
            &mut admin,
            Duration::from_secs(10),
        );
        // Row 2 MUST NOT exist in quarantined dst_c2.t_pause!
        assert!(pg_query_texts(&mut admin, "SELECT name FROM dst_c2.t_pause WHERE id = 2").is_empty());
    }
}
