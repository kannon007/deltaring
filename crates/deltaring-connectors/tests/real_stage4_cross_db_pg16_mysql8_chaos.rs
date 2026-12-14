//! Real Simultaneous Docker `MySQL 8.0 <-> PostgreSQL 16` Cross-DB Chaos & 2PC Crash Rehearsal (`#[ignore]`):
//! 1. **MySQL 8.0 Source -> PostgreSQL 16 `COPY BINARY` `Prepared2Pc` Sink**:
//!    - Skewed composite PK `(region BIGINT, seq_u64 BIGINT UNSIGNED)` with `u64::MAX`, negative
//!      `DECIMAL(18, 4)`, `VARCHAR`, plus a `'0000-00-00'` dirty zero-date row routed via `1-bit dlq_mask`!
//!    - Mid-snapshot `CrashAfterSplits(1)` resume + live MySQL 8.0 Binlog Row v2 + GTID (`INSERT`/`UPDATE`/`DELETE`).
//!    - Rehearses BOTH real PostgreSQL `PREPARE TRANSACTION` crash windows:
//!      * `CrashAfterPrepareBeforeManifest` -> verifies orphan xact in `pg_prepared_xacts` -> fresh TCP
//!        reconnect `ROLLBACK PREPARED` cleanup & replay;
//!      * `CrashAfterManifestBeforeCommit` -> drops PG TCP connection while prepared xact is live ->
//!        fresh TCP reconnect `COMMIT PREPARED` forward recovery!
//!    - Reconciles all 64 `VNode` content fingerprints between live MySQL 8.0 and live PostgreSQL 16 (`0` drift).
//! 2. **PostgreSQL 16 Source -> MySQL 8.0 `Xa2Pc` Sink**:
//!    - Syncs PostgreSQL 16 table back into a fresh MySQL 8.0 table (`NUMERIC(20, 0) -> BIGINT UNSIGNED`),
//!      rehearses `CrashAfterManifestBeforeCommit` across a dropped MySQL `XA PREPARE` TCP socket,
//!      recovers via fresh `XA COMMIT`, and proves 64-`VNode` fingerprint equality!

#![forbid(unsafe_code)]

use std::net::TcpListener;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    commit_changelog_epoch, recover_table_crash_window, run_table_snapshot_sync,
    scan_table_vnode_fingerprints, CdcEvent, FsSyncCheckpointStore, MultiTableVoqDriver,
    MultiplexedCdcStream, ReadMode, SinkSchemaAdmin, SourceCapabilities, SyncFaultHook, SyncPhase,
    SyncRunnerConfig, TableId, TableSchemaPlan, TableSpec, TableSyncProgress, VoqConfig, WriteMode,
};
use deltaring_connectors::{
    MysqlBinlogCursor, MysqlBinlogStream, MysqlCatalogSplitAdapter, MysqlClientConfig,
    MysqlCommitMode, MysqlTransactionalSink, MysqlWireClient, PgCatalogSplitAdapter, PgCommitMode,
    PgQueryClient, PgReplicationClientConfig, PgTransactionalSink,
};
use deltaring_state::{FjallStateStore, ScopedTempDir};

struct EphemeralMysql8 {
    name: String,
    port: u16,
}

impl EphemeralMysql8 {
    fn start() -> Self {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let name = format!("deltaring_s4_my8_{}_{}", std::process::id(), port);
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "--name", &name,
                "-e", "MYSQL_ALLOW_EMPTY_PASSWORD=yes",
                "-e", "MYSQL_DATABASE=qtest",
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
            .expect("docker run mysql:8.0");
        assert!(out.status.success(), "mysql8 failed: {}", String::from_utf8_lossy(&out.stderr));
        let me = Self { name, port };
        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", Some("qtest".into()));
        let deadline = Instant::now() + Duration::from_secs(90);
        while Instant::now() < deadline {
            if let Ok(mut c) = MysqlWireClient::connect(&cfg) {
                if c.query("SELECT 1").is_ok() { return me; }
            }
            thread::sleep(Duration::from_millis(500));
        }
        panic!("MySQL 8.0 did not start within 90s");
    }
}

impl Drop for EphemeralMysql8 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.name]).output();
    }
}

struct EphemeralPg16 {
    name: String,
    port: u16,
}

impl EphemeralPg16 {
    fn start() -> Self {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let name = format!("deltaring_s4_pg16_{}_{}", std::process::id(), port);
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "--name", &name,
                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "--tmpfs", "/var/lib/postgresql/data:rw,size=256m",
                "-p", &format!("127.0.0.1:{port}:5432"),
                "postgres:16-alpine",
                "-c", "wal_level=logical",
                "-c", "max_prepared_transactions=32",
                "-c", "timezone=UTC",
            ])
            .output()
            .expect("docker run postgres:16-alpine");
        assert!(out.status.success(), "pg16 failed: {}", String::from_utf8_lossy(&out.stderr));
        let me = Self { name, port };
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if let Ok(mut c) = PgQueryClient::connect(&cfg) {
                if c.query_rows("SELECT 1").is_ok() { return me; }
            }
            thread::sleep(Duration::from_millis(300));
        }
        panic!("PostgreSQL 16 did not start within 30s");
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.name]).output();
    }
}

#[test]
#[ignore = "requires Docker daemon with mysql:8.0 and postgres:16-alpine images"]
fn real_stage4_mysql8_to_pg16_and_pg16_to_mysql8_2pc_crash_and_vnode_reconcile() {
    let my = EphemeralMysql8::start();
    let pg = EphemeralPg16::start();
    let tmp = ScopedTempDir::new("stage4_real_my8_pg16");

    let my_cfg = MysqlClientConfig::new("127.0.0.1", my.port, "root", Some("qtest".into()));
    let pg_cfg = PgReplicationClientConfig::new("127.0.0.1", pg.port, "postgres", "postgres");

    let mut my_admin = MysqlWireClient::connect(&my_cfg).unwrap();
    let mut pg_admin = PgQueryClient::connect(&pg_cfg).unwrap();
    pg_admin.execute("CREATE SCHEMA qtest").unwrap();

    my_admin
        .execute(
            "CREATE TABLE qtest.cross_orders ( \
                 region BIGINT NOT NULL, \
                 seq_u64 BIGINT UNSIGNED NOT NULL, \
                 amount DECIMAL(18, 4) NOT NULL, \
                 event_date DATE NOT NULL, \
                 note VARCHAR(64) NOT NULL, \
                 PRIMARY KEY (region, seq_u64) \
             ) ENGINE=InnoDB",
        )
        .unwrap();

    // Insert 4 clean skewed rows (including `u64::MAX`) + 1 legacy `'0000-00-00'` dirty zero-date row!
    my_admin.execute("INSERT INTO qtest.cross_orders VALUES (1, 1, 10.5000, '2026-01-01', 'r1')").unwrap();
    my_admin.execute("INSERT INTO qtest.cross_orders VALUES (1, 2, 20.2500, '2026-01-02', 'r2')").unwrap();
    my_admin.execute(&format!("INSERT INTO qtest.cross_orders VALUES (999999, {}, -99.7500, '2026-01-03', 'max_u64')", u64::MAX)).unwrap();
    my_admin.execute("INSERT INTO qtest.cross_orders VALUES (999999, 1000000000005, 5.0000, '2026-01-04', 'r4')").unwrap();
    my_admin.execute("SET SESSION sql_mode = ''").unwrap();
    my_admin.execute("INSERT INTO qtest.cross_orders VALUES (1, 999, 0.0000, '0000-00-00', 'dirty_zero_date')").unwrap();

    let tbl = TableId::new("qtest", "cross_orders");

    // Fence MySQL 8.0 Binlog GTID BEFORE snapshot!
    let mut my_split_conn = MysqlWireClient::connect(&my_cfg).unwrap();
    let mut my_src = MysqlCatalogSplitAdapter::new(&mut my_split_conn, 10, 1);
    let my_spec = deltaring_connector::SourceMetadata::table_spec(&mut my_src, &tbl).unwrap();
    let mut my_cdc = MysqlBinlogStream::new(MysqlWireClient::connect(&my_cfg).unwrap(), 177, MysqlBinlogCursor::default());
    my_cdc.register_table_schema(tbl.clone(), Arc::clone(&my_spec.schema));
    let _fence = my_cdc.fence_cursor().unwrap();

    // =========================================================================
    // DIRECTION 1: MySQL 8.0 -> PostgreSQL 16 (`COPY BINARY` + `Prepared2Pc`)
    // =========================================================================
    let mut ckpt_my_to_pg = FsSyncCheckpointStore::new(tmp.join("ckpt_my_to_pg")).unwrap();
    let mut cfg = SyncRunnerConfig {
        pipeline_id: 10,
        table_ord: 1,
        read_mode: ReadMode::SnapshotThenCdc,
        write_mode: WriteMode::Upsert,
        split_target_rows: 2,
        fault_hook: SyncFaultHook::CrashAfterSplits(1),
        ..Default::default()
    };

    // Crash after Split 1, then resume remaining splits!
    {
        let mut pg_conn = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut pg_sink = PgTransactionalSink::new(&mut pg_conn, tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(PgCommitMode::Prepared2Pc);
        assert!(run_table_snapshot_sync(&mut my_src, &tbl, &mut pg_sink, &mut ckpt_my_to_pg, None, &cfg).is_err());
    }
    cfg.fault_hook = SyncFaultHook::None;
    let snap_rep = {
        let mut pg_conn = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut pg_sink = PgTransactionalSink::new(&mut pg_conn, tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(PgCommitMode::Prepared2Pc);
        run_table_snapshot_sync(&mut my_src, &tbl, &mut pg_sink, &mut ckpt_my_to_pg, None, &cfg).unwrap()
    };
    snap_rep.iron_ledger.verify_conservation().unwrap();
    assert_eq!(snap_rep.iron_ledger.source_rows, 5);
    assert_eq!(snap_rep.iron_ledger.aux_dlq_rows, 1, "MySQL '0000-00-00' row must bypass into 1-bit DLQ");
    assert_eq!(snap_rep.iron_ledger.sink_committed_rows, 4);

    // Live MySQL 8.0 mutations (`INSERT`, `UPDATE`, `DELETE` + clean removal of dirty row `999` on MySQL side for parity scan)
    my_admin.execute("DELETE FROM qtest.cross_orders WHERE region = 1 AND seq_u64 = 999").unwrap();
    my_admin.execute("INSERT INTO qtest.cross_orders VALUES (1, 50, 77.1250, '2026-02-01', 'live_50')").unwrap();
    my_admin.execute("UPDATE qtest.cross_orders SET note = 'r1_updated', amount = -11.5000 WHERE region = 1 AND seq_u64 = 1").unwrap();
    my_admin.execute("DELETE FROM qtest.cross_orders WHERE region = 1 AND seq_u64 = 2").unwrap();

    let mut cdc_batches = Vec::new();
    while let Some(ev) = my_cdc.next_event().unwrap() {
        if let CdcEvent::Data { batch, .. } = ev {
            cdc_batches.push(batch);
        }
    }
    assert!(!cdc_batches.is_empty());

    // Rehearse Window 1 (`CrashAfterPrepareBeforeManifest`): leaves real orphan `PREPARE TRANSACTION` in PG!
    {
        let mut pg_conn = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut pg_sink = PgTransactionalSink::new(&mut pg_conn, tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(PgCommitMode::Prepared2Pc);
        let (mut ckpt, _, _) = recover_table_crash_window(&mut pg_sink, &mut ckpt_my_to_pg, 10, 1).unwrap();
        let pg_spec = pg_sink.inspect_table(&tbl).unwrap().unwrap();
        let mut f_cfg = cfg.clone();
        f_cfg.fault_hook = SyncFaultHook::CrashAfterPrepareBeforeManifest;
        let prog = TableSyncProgress {
            phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(),
            high_fence: None, committed_cursor: Some(my_cdc.cursor().to_opaque()),
        };
        assert!(commit_changelog_epoch(&cdc_batches, &pg_spec, &mut pg_sink, &mut ckpt, &mut ckpt_my_to_pg, WriteMode::Upsert, prog, &f_cfg).is_err());
    }
    let prep_cnt = pg_admin.query_rows("SELECT count(*) FROM pg_prepared_xacts").unwrap().rows[0][0].clone();
    assert_eq!(prep_cnt.as_deref(), Some(b"1".as_slice()), "PostgreSQL must hold 1 real prepared 2PC transaction");

    // Rehearse Window 2 (`CrashAfterManifestBeforeCommit`): first rolls back orphan `e4` via `ROLLBACK PREPARED`,
    // then prepares again & writes `sync_manifest.json`, then drops TCP connection before `COMMIT PREPARED`!
    {
        let mut pg_conn = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut pg_sink = PgTransactionalSink::new(&mut pg_conn, tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(PgCommitMode::Prepared2Pc);
        let (mut ckpt, rec, _) = recover_table_crash_window(&mut pg_sink, &mut ckpt_my_to_pg, 10, 1).unwrap();
        assert_eq!(rec, 0);
        let pg_spec = pg_sink.inspect_table(&tbl).unwrap().unwrap();
        let mut f_cfg = cfg.clone();
        f_cfg.fault_hook = SyncFaultHook::CrashAfterManifestBeforeCommit;
        let prog = TableSyncProgress {
            phase: SyncPhase::LiveStreaming, split_cursor: None, inflight_splits: Vec::new(),
            high_fence: None, committed_cursor: Some(my_cdc.cursor().to_opaque()),
        };
        assert!(commit_changelog_epoch(&cdc_batches, &pg_spec, &mut pg_sink, &mut ckpt, &mut ckpt_my_to_pg, WriteMode::Upsert, prog, &f_cfg).is_err());
    }

    // Reconnect brand-new PG TCP client -> `recover_table_crash_window` MUST run `COMMIT PREPARED` forward!
    {
        let mut pg_conn = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut pg_sink = PgTransactionalSink::new(&mut pg_conn, tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(PgCommitMode::Prepared2Pc);
        let (ckpt, rec, _) = recover_table_crash_window(&mut pg_sink, &mut ckpt_my_to_pg, 10, 1).unwrap();
        assert_eq!(rec, 1, "pending prepared 2PC token must commit forward after reconnect");
        ckpt.iron_ledger.verify_conservation().unwrap();
    }
    let prep_after = pg_admin.query_rows("SELECT count(*) FROM pg_prepared_xacts").unwrap().rows[0][0].clone();
    assert_eq!(prep_after.as_deref(), Some(b"0".as_slice()));

    // Cross-DB 64-VNode Fingerprint Reconciliation: Live MySQL 8.0 vs Live PostgreSQL 16!
    let canonical = TableSpec::new(
        tbl.clone(),
        Arc::new(Schema::new(vec![
            Field::new("region", DataType::Int64, false),
            Field::new("seq_u64", DataType::Decimal128(20, 0), false),
            Field::new("amount", DataType::Decimal128(18, 4), false),
            Field::new("event_date", DataType::Date32, false),
            Field::new("note", DataType::Utf8View, false),
        ])),
        vec!["region".into(), "seq_u64".into()],
    );
    let my_fp = {
        let mut c = MysqlWireClient::connect(&my_cfg).unwrap();
        let mut a = MysqlCatalogSplitAdapter::new(&mut c, 10, 1);
        scan_table_vnode_fingerprints(&mut a, &tbl, Some(&canonical), 2, 64).unwrap()
    };
    let pg_fp = {
        let mut c = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut a = PgCatalogSplitAdapter::new(&mut c, 10, false);
        scan_table_vnode_fingerprints(&mut a, &tbl, Some(&canonical), 2, 64).unwrap()
    };
    assert_eq!(my_fp, pg_fp, "64-VNode content fingerprints between MySQL 8.0 and PostgreSQL 16 must match bit-for-bit!");

    // =========================================================================
    // DIRECTION 2: PostgreSQL 16 Source -> MySQL 8.0 `Xa2Pc` Sink (`DECIMAL(20,0) -> BIGINT UNSIGNED`)
    // =========================================================================
    let my_back_tbl = TableId::new("qtest", "cross_orders_back");
    let my_back_schema = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Int64, false),
        Field::new("seq_u64", DataType::UInt64, false),
        Field::new("amount", DataType::Decimal128(18, 4), false),
        Field::new("event_date", DataType::Date32, false),
        Field::new("note", DataType::Utf8View, false),
    ]));
    {
        let mut mc = MysqlWireClient::connect(&my_cfg).unwrap();
        let mut ms = MysqlTransactionalSink::new(&mut mc, my_back_tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(MysqlCommitMode::Xa2Pc);
        ms.apply_plan(
            &my_back_tbl,
            &TableSchemaPlan::CreateTable {
                schema: Arc::clone(&my_back_schema),
                pk_columns: vec!["region".into(), "seq_u64".into()],
            },
        )
        .unwrap();
    }

    let mut ckpt_pg_to_my = FsSyncCheckpointStore::new(tmp.join("ckpt_pg_to_my")).unwrap();
    let mut back_cfg = SyncRunnerConfig {
        pipeline_id: 20,
        table_ord: 2,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Upsert,
        split_target_rows: 10,
        fault_hook: SyncFaultHook::CrashAfterManifestBeforeCommit,
        ..Default::default()
    };
    {
        let mut pc = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut pg_src = PgCatalogSplitAdapter::new(&mut pc, 20, false);
        let mut mc = MysqlWireClient::connect(&my_cfg).unwrap();
        let mut my_sink = MysqlTransactionalSink::new(&mut mc, my_back_tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(MysqlCommitMode::Xa2Pc);
        assert!(run_table_snapshot_sync(&mut pg_src, &tbl, &mut my_sink, &mut ckpt_pg_to_my, None, &back_cfg).is_err());
    }
    // Reconnect fresh MySQL TCP connection -> commits detached `XA PREPARE` forward with zero MDL deadlock!
    back_cfg.fault_hook = SyncFaultHook::None;
    {
        let mut pc = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut pg_src = PgCatalogSplitAdapter::new(&mut pc, 20, false);
        let mut mc = MysqlWireClient::connect(&my_cfg).unwrap();
        let mut my_sink = MysqlTransactionalSink::new(&mut mc, my_back_tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(MysqlCommitMode::Xa2Pc);
        let rep = run_table_snapshot_sync(&mut pg_src, &tbl, &mut my_sink, &mut ckpt_pg_to_my, None, &back_cfg).unwrap();
        assert_eq!(rep.recovered_pending_commits, 1);
        rep.iron_ledger.verify_conservation().unwrap();
    }

    let my_back_fp = {
        let mut c = MysqlWireClient::connect(&my_cfg).unwrap();
        let mut a = MysqlCatalogSplitAdapter::new(&mut c, 20, 2);
        scan_table_vnode_fingerprints(&mut a, &my_back_tbl, Some(&canonical), 2, 64).unwrap()
    };
    assert_eq!(pg_fp, my_back_fp, "Reverse PG 16 -> MySQL 8.0 XA 2PC table must match all 64 VNode fingerprints!");

    // =========================================================================
    // DIRECTION 3: `MultiTableVoqDriver` (`FjallStateStore`) driving live `MysqlBinlogStream` -> PG 16!
    // =========================================================================
    my_admin.execute("INSERT INTO qtest.cross_orders VALUES (1, 888, 33.2500, '2026-03-01', 'voq_driver_live')").unwrap();
    {
        let pg_conn = PgQueryClient::connect(&pg_cfg).unwrap();
        let pg_sink = PgTransactionalSink::new(pg_conn, tbl.clone(), vec!["region".into(), "seq_u64".into()])
            .with_commit_mode(PgCommitMode::Prepared2Pc);
        let pg_spec_live = {
            let mut probe = PgQueryClient::connect(&pg_cfg).unwrap();
            let mut probe_sink = PgTransactionalSink::new(&mut probe, tbl.clone(), vec!["region".into(), "seq_u64".into()]);
            probe_sink.inspect_table(&tbl).unwrap().unwrap()
        };
        let mut voq_drv = MultiTableVoqDriver::new(
            10,
            SourceCapabilities { supports_cdc: true, ..Default::default() },
            VoqConfig::default(),
            Arc::new(FjallStateStore::open(tmp.join("voq_fjall_my_pg"), 8 * 1024 * 1024).unwrap()),
            FsSyncCheckpointStore::new(tmp.join("ckpt_my_to_pg")).unwrap(),
        )
        .unwrap();
        voq_drv.register_table_sink(pg_spec_live, Box::new(pg_sink), WriteMode::Upsert).unwrap();
        let step_rep = voq_drv.step_cdc_round(&mut my_cdc, 32).unwrap();
        assert!(step_rep.acked_global_cursor.is_some(), "MultiTableVoqDriver must advance monotonic MySQL binlog watermark");
    }
    let my_fp2 = {
        let mut c = MysqlWireClient::connect(&my_cfg).unwrap();
        let mut a = MysqlCatalogSplitAdapter::new(&mut c, 10, 1);
        scan_table_vnode_fingerprints(&mut a, &tbl, None, 2, 64).unwrap()
    };
    let pg_fp2 = {
        let mut c = PgQueryClient::connect(&pg_cfg).unwrap();
        let mut a = PgCatalogSplitAdapter::new(&mut c, 10, false);
        scan_table_vnode_fingerprints(&mut a, &tbl, None, 2, 64).unwrap()
    };
    assert_eq!(my_fp2, pg_fp2, "64-VNode fingerprints with canonical_spec=None must match after MultiTableVoqDriver Binlog sync!");
    println!("STAGE4_REAL_CROSS_DB_MY8_PG16_CHAOS_PASS=OK");
}
