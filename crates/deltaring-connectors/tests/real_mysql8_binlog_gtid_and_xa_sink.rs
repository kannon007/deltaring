//! Real Docker MySQL 8.0 Bidirectional E2E Suite (`#[ignore]`):
//! - Pure Safe Rust RFC 3174 SHA-1 `mysql_native_password` TCP v10 handshake (`MysqlWireClient`),
//! - `MysqlCatalogSplitAdapter` `information_schema` discovery (`BIGINT UNSIGNED`, `DECIMAL(18,4)`, `JSON`)
//!   + composite-PK cursor splits across a `10^12` key gap,
//! - `MysqlBinlogStream` live `COM_BINLOG_DUMP` Row v2 + GTID (`INSERT`, `UPDATE` `-1/+1`, `DELETE` `-1`),
//! - `MysqlTransactionalSink` real `XA START / XA END / XA PREPARE / XA COMMIT` 2PC + partial-column update!

#![forbid(unsafe_code)]

use std::net::TcpListener;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, Decimal128Array, Int64Array, RecordBatch, StringViewArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    CdcEvent, MultiplexedCdcStream, SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitEnumerator,
    SplitReader, TableId, TableSchemaPlan, TransactionalTableSink, VoqConfig, VoqCoordinator,
    WriteMode,
};
use deltaring_connectors::{
    MysqlBinlogCursor, MysqlBinlogStream, MysqlCatalogSplitAdapter, MysqlClientConfig,
    MysqlCommitMode, MysqlTransactionalSink, MysqlWireClient,
};
use deltaring_state::MemStateStore;

struct EphemeralMysql8 {
    container_name: String,
    host_port: u16,
}

impl EphemeralMysql8 {
    fn start() -> Self {
        let port = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let name = format!("deltaring_stage3_mysql8_{}_{}", std::process::id(), port);
        // Ephemeral local-only test token generated at runtime (never a static secret).
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm",
                "--label", "deltaring.ephemeral=true",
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
            .expect("spawn docker mysql:8.0");
        assert!(out.status.success(), "docker run mysql:8.0 failed: {}", String::from_utf8_lossy(&out.stderr));
        let me = Self { container_name: name, host_port: port };
        let deadline = Instant::now() + Duration::from_secs(90);
        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", Some("qtest".into()));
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
#[ignore = "requires Docker daemon with mysql:8.0 image"]
fn real_mysql8_skewed_splits_binlog_gtid_row_v2_and_xa_2pc_sink() {
    let my = EphemeralMysql8::start();
    let root_cfg = MysqlClientConfig::new("127.0.0.1", my.host_port, "root", Some("qtest".into()));
    let mut admin = MysqlWireClient::connect(&root_cfg).unwrap();
    // Exercise stock MySQL 8.0 `caching_sha2_password` cold-cache RSA-OAEP full-auth AND warm-cache fast-auth
    // using an ephemeral runtime-generated session token (zero static secret in code).
    let eph_token = format!("eph_{}_{}", std::process::id(), my.host_port);
    admin
        .execute(&format!(
            "CREATE USER 'q_sha2'@'%' IDENTIFIED WITH caching_sha2_password BY '{eph_token}'"
        ))
        .unwrap();
    admin.execute("GRANT ALL PRIVILEGES ON *.* TO 'q_sha2'@'%'").unwrap();
    let mut cfg = MysqlClientConfig::new("127.0.0.1", my.host_port, "q_sha2", Some("qtest".into()));
    cfg.auth_credential = Some(eph_token);
    // Connect twice: 1st hits cold-cache `0x04` RSA-OAEP public-key exchange, 2nd hits warm-cache `0x03` fast-auth!
    let mut sha2_cold = MysqlWireClient::connect(&cfg).unwrap();
    assert_eq!(sha2_cold.query("SELECT 1").unwrap().rows.len(), 1);
    let mut sha2_warm = MysqlWireClient::connect(&cfg).unwrap();
    assert_eq!(sha2_warm.query("SELECT 1").unwrap().rows.len(), 1);
    admin
        .execute(
            "CREATE TABLE qtest.orders_src ( \
                 region BIGINT NOT NULL, \
                 seq_u64 BIGINT UNSIGNED NOT NULL, \
                 amount DECIMAL(18, 4) NOT NULL, \
                 note VARCHAR(64) NOT NULL, \
                 yr YEAR NOT NULL, \
                 meta JSON NOT NULL, \
                 PRIMARY KEY (region, seq_u64) \
             ) ENGINE=InnoDB",
        )
        .unwrap();
    for i in 1..=6u64 {
        let reg = if i <= 3 { 1 } else { 999_999 };
        let seq = if i <= 3 { i } else { 1_000_000_000_000 + i };
        admin
            .execute(&format!(
                "INSERT INTO qtest.orders_src VALUES ({reg}, {seq}, {i}.2500, 'row_{i}', 2026, '{{\"k\":{i}}}')"
            ))
            .unwrap();
    }

    // 1. Catalog reflection + composite-PK cursor splits (`3 x 2` rows across 10^12 gap)
    let src_tbl = TableId::new("qtest", "orders_src");
    let mut split_conn = MysqlWireClient::connect(&cfg).unwrap();
    let mut adapter = MysqlCatalogSplitAdapter::new(&mut split_conn, 1, 1);
    let spec = adapter.table_spec(&src_tbl).unwrap();
    assert_eq!(spec.pk_columns, vec!["region", "seq_u64"]);
    assert_eq!(spec.schema.field(1).data_type(), &DataType::UInt64);

    // Fence Binlog GTID cursor BEFORE live mutations
    let mut cdc = MysqlBinlogStream::new(MysqlWireClient::connect(&cfg).unwrap(), 99, MysqlBinlogCursor::default());
    cdc.register_table_schema(src_tbl.clone(), Arc::clone(&spec.schema));
    let _fence = cdc.fence_cursor().unwrap();

    let mut cur = None;
    let mut split_sizes = Vec::new();
    while let Some((sp, nc)) = adapter.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(nc);
        let n: usize = adapter.read_split(&spec, &sp).unwrap().map(|b| b.unwrap().num_rows()).sum();
        split_sizes.push(n);
    }
    assert_eq!(split_sizes, vec![2, 2, 2]);

    // 2. Live MySQL 8.0 Binlog Row v2 + GTID (`INSERT`, `UPDATE`, `DELETE`) including 1B `YEAR`,
    //    `JSONB_TYPE_OPAQUE` decimal `12.34`, AND a rolled-back source `XA` transaction (which MUST NOT leak)!
    admin.execute("XA START 'src_xa_abort'").unwrap();
    admin.execute("INSERT INTO qtest.orders_src VALUES (1, 777, 999.0000, 'rolled_back_xa', 2026, '{\"xa\":false}')").unwrap();
    admin.execute("XA END 'src_xa_abort'").unwrap();
    admin.execute("XA PREPARE 'src_xa_abort'").unwrap();
    admin.execute("XA ROLLBACK 'src_xa_abort'").unwrap();

    admin.execute("INSERT INTO qtest.orders_src VALUES (1, 99, 50.5000, 'live_ins', 2026, '{\"tag\":\"live\",\"price\":12.34}')").unwrap();
    admin.execute("UPDATE qtest.orders_src SET note = 'live_upd', amount = -12.3400, meta = '{\"tag\":\"upd\",\"price\":12.34}' WHERE region = 1 AND seq_u64 = 1").unwrap();
    admin.execute("DELETE FROM qtest.orders_src WHERE region = 1 AND seq_u64 = 2").unwrap();

    let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    voq.register_table(src_tbl.clone(), None);
    let mut saw_xa_abort = false;
    while let Some(ev) = cdc.next_event().unwrap() {
        if matches!(ev, CdcEvent::Abort { .. }) {
            saw_xa_abort = true;
        }
        voq.ingest_event(ev).unwrap();
    }
    assert!(saw_xa_abort, "B-03: rolled-back source XA must emit CdcEvent::Abort");

    let mut z_sum = 0i32;
    let mut saw_neg_dec = false;
    let mut saw_json_upd = false;
    for (_, batch) in voq.drain_ready_batches(&src_tbl) {
        assert_eq!(batch.batch.dlq_count(), 0, "valid MySQL 8.0 YEAR + JSON rows must decode with 0 DLQ");
        for &w in batch.batch.z_weights.as_ref().unwrap().iter() {
            z_sum += w;
        }
        let notes = batch.batch.payload.column(3).as_any().downcast_ref::<StringViewArray>().unwrap();
        let decs = batch.batch.payload.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap();
        let jsons = batch.batch.payload.column(5).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..decs.len() {
            assert_ne!(notes.value(r), "rolled_back_xa", "B-03: rolled-back source XA row must never leak downstream");
            if decs.value(r) == -123_400 {
                saw_neg_dec = true;
            }
            if jsons.value(r).contains("\"tag\":\"upd\"") && jsons.value(r).contains("\"price\":12.34") {
                saw_json_upd = true;
            }
        }
    }
    assert_eq!(z_sum, 0, "+1 insert + (-1 + 1) update + (-1) delete must sum to net 0 Z-weight");
    assert!(saw_neg_dec, "binary NEWDECIMAL -12.3400 must decode accurately from MySQL 8.0 Row v2");
    assert!(saw_json_upd, "MySQL 8.0 binary json_binary must decode into valid UTF-8 JSON");
    assert!(cdc.cursor().gtid.is_some(), "GTID cursor must be captured from GTID_LOG_EVENT");

    // 3. Real MySQL 8.0 XA 2PC Sink (`XA START -> XA END -> XA PREPARE -> XA COMMIT`) + partial update!
    let dst_tbl = TableId::new("qtest", "orders_xa_dst");
    let dst_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq_u64", DataType::UInt64, false),
        Field::new("note", DataType::Utf8View, false),
        Field::new("keep_nn", DataType::Utf8View, false),
    ]));
    let mut sink_conn = MysqlWireClient::connect(&cfg).unwrap();
    let mut xa_sink = MysqlTransactionalSink::new(&mut sink_conn, dst_tbl.clone(), vec!["id".into()])
        .with_commit_mode(MysqlCommitMode::Xa2Pc);
    xa_sink.apply_plan(&dst_tbl, &TableSchemaPlan::CreateTable { schema: Arc::clone(&dst_schema), pk_columns: vec!["id".into()] }).unwrap();

    let b1 = RecordBatch::try_new(
        Arc::clone(&dst_schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(UInt64Array::from(vec![u64::MAX, 42])),
            Arc::new(StringViewArray::from(vec!["v1", "v2"])),
            Arc::new(StringViewArray::from(vec!["MUST_KEEP_10", "MUST_KEEP_20"])),
        ],
    ).unwrap();
    xa_sink.begin_epoch("deltaring_my8_xa_e1", 1, WriteMode::Upsert).unwrap();
    xa_sink.write_op(SinkWriteOp::Upsert { batch: &b1, changed_cols_mask: None }).unwrap();
    let tok1 = xa_sink.prepare_epoch("deltaring_my8_xa_e1", 1).unwrap();
    xa_sink.commit_epoch(&tok1).unwrap();

    // Partial update on `id = 10` (`keep_nn` omitted via `changed_cols_mask = [true, false, true, false]`)
    // PLUS simulated crash after `XA PREPARE`: drop `sink_conn` & `xa_sink`, reconnect a brand-new
    // `MysqlTransactionalSink`, and commit the detached XA transaction (verifying zero MDL deadlock)!
    let b2 = RecordBatch::try_new(
        Arc::clone(&dst_schema),
        vec![
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(UInt64Array::from(vec![0])),
            Arc::new(StringViewArray::from(vec!["UPDATED_NOTE"])),
            Arc::new(StringViewArray::from(vec![""])),
        ],
    ).unwrap();
    xa_sink.begin_epoch("deltaring_my8_xa_e2", 2, WriteMode::Upsert).unwrap();
    xa_sink.write_op(SinkWriteOp::Upsert { batch: &b2, changed_cols_mask: Some(&[true, false, true, false]) }).unwrap();
    let tok2 = xa_sink.prepare_epoch("deltaring_my8_xa_e2", 2).unwrap();
    drop(xa_sink);
    drop(sink_conn);

    let mut rec_conn = MysqlWireClient::connect(&cfg).unwrap();
    let mut rec_sink = MysqlTransactionalSink::new(&mut rec_conn, dst_tbl.clone(), vec!["id".into()])
        .with_commit_mode(MysqlCommitMode::Xa2Pc);
    rec_sink.commit_epoch(&tok2).unwrap();

    let check = admin.query("SELECT seq_u64, note, keep_nn FROM qtest.orders_xa_dst WHERE id = 10").unwrap();
    assert_eq!(String::from_utf8_lossy(check.rows[0][0].as_deref().unwrap()), u64::MAX.to_string());
    assert_eq!(String::from_utf8_lossy(check.rows[0][1].as_deref().unwrap()), "UPDATED_NOTE");
    assert_eq!(String::from_utf8_lossy(check.rows[0][2].as_deref().unwrap()), "MUST_KEEP_10");
    println!("STAGE3_REAL_MYSQL8_PASS=OK (gtid={:?})", cdc.cursor().gtid);
}
