//! Real Docker MySQL 5.6 Legacy Compatibility E2E Suite (`#[ignore]`):
//! - HandshakeV10 capability detection (`MysqlServerCapabilities` for stock MySQL 5.6.x),
//! - Capability-driven auto `CREATE TABLE` (`TEXT` PK -> `VARCHAR(191)` under `utf8mb4` 767B cap,
//!   `LogicalType::Json` -> `LONGTEXT`),
//! - `SingleTxnLedger` upsert / update / delete + idempotent replay (portable `VALUES(col)`),
//! - Online `ALTER TABLE` (`AddColumn` JSON->`LONGTEXT` + `RenameColumn` via `CHANGE COLUMN`),
//! - Fail-closed `Xa2Pc` rejection in both `MysqlTransactionalSink` and `check_mysql_sink_cloud`,
//! - Live `MysqlCatalogSplitAdapter` snapshot + `(file, pos)` `MysqlBinlogStream` Row CDC round-trip!

#![cfg(feature = "mysql")]
#![forbid(unsafe_code)]

use std::net::TcpListener;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    with_logical_type, CdcEvent, ColumnEvolution, ConnectorError, DoctorStatus, LogicalType,
    MultiplexedCdcStream, MysqlSinkCommitMode, SinkSchemaAdmin, SinkWriteOp, SourceMetadata,
    SplitEnumerator, SplitReader, TableId, TableSchemaPlan, TransactionalTableSink, VoqConfig,
    VoqCoordinator, WriteMode,
};
use deltaring_connectors::mysql::doctor_cloud::check_mysql_sink_cloud;
use deltaring_connectors::mysql::{
    MysqlBinlogCursor, MysqlBinlogStream, MysqlCatalogSplitAdapter, MysqlClientConfig,
    MysqlCommitMode, MysqlServerFlavor, MysqlTransactionalSink, MysqlWireClient,
};
use deltaring_state::MemStateStore;

struct EphemeralMysql56 {
    container_name: String,
    host_port: u16,
}

impl EphemeralMysql56 {
    fn start() -> Self {
        let port = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let name = format!("deltaring_mysql56_compat_{}_{}", std::process::id(), port);
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm",
                "--label", "deltaring.ephemeral=true",
                "--name", &name,
                "-e", "MYSQL_ALLOW_EMPTY_PASSWORD=yes",
                "-e", "MYSQL_DATABASE=qtest",
                "--tmpfs", "/var/lib/mysql:rw,size=512m",
                "-p", &format!("127.0.0.1:{port}:3306"),
                "mysql:5.6",
                "--server-id=1",
                "--log-bin=mysql-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
            ])
            .output()
            .expect("spawn docker mysql:5.6");
        assert!(
            out.status.success(),
            "docker run mysql:5.6 failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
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
        panic!("MySQL 5.6 container did not become ready within 90s");
    }
}

impl Drop for EphemeralMysql56 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_name]).output();
    }
}

fn cell_str(rows: &[Vec<Option<Vec<u8>>>], r: usize, c: usize) -> String {
    String::from_utf8_lossy(rows[r][c].as_deref().unwrap_or(b"")).into_owned()
}

#[test]
#[ignore = "requires Docker daemon with mysql:5.6 image"]
fn real_mysql56_compat_ddl_ledger_alter_xa_reject_and_binlog_cdc() {
    let my = EphemeralMysql56::start();
    let cfg = MysqlClientConfig::new("127.0.0.1", my.host_port, "root", Some("qtest".into()));

    // 1. Handshake capability detection on stock mysql:5.6
    let mut admin = MysqlWireClient::connect(&cfg).unwrap();
    let caps = admin.server_capabilities();
    assert_eq!(caps.flavor, MysqlServerFlavor::Mysql8);
    assert_eq!((caps.version.0, caps.version.1), (5, 6), "unexpected banner: {}", admin.server_version());
    assert!(!caps.supports_insert_row_alias);
    assert!(!caps.uses_binary_log_status);
    assert!(!caps.supports_persistent_xa);
    assert!(!caps.supports_json_type);
    assert!(!caps.supports_rename_column);
    assert!(caps.supports_fsp_temporal);
    assert!(caps.supports_binlog_row_image);
    assert!(caps.supports_gtid);
    assert_eq!(caps.max_index_key_bytes, 767);

    // 2. Auto CREATE TABLE with TEXT PK (VARCHAR(191) under 767B utf8mb4 cap) & JSON (LONGTEXT)
    let dst_tbl = TableId::new("qtest", "compat56_dst");
    let dst_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        with_logical_type(Field::new("doc", DataType::Utf8View, true), LogicalType::Json),
        Field::new("note", DataType::Utf8View, true),
        Field::new("updated_at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]));
    let mut sink_conn = MysqlWireClient::connect(&cfg).unwrap();
    let mut sink = MysqlTransactionalSink::new(&mut sink_conn, dst_tbl.clone(), vec!["k".into()])
        .with_commit_mode(MysqlCommitMode::SingleTxnLedger);
    sink.apply_plan(
        &dst_tbl,
        &TableSchemaPlan::CreateTable { schema: Arc::clone(&dst_schema), pk_columns: vec!["k".into()] },
    )
    .unwrap();

    let cols_qr = admin
        .query(
            "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH \
             FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = 'qtest' AND TABLE_NAME = 'compat56_dst' \
             ORDER BY ORDINAL_POSITION",
        )
        .unwrap();
    assert_eq!(cell_str(&cols_qr.rows, 0, 0), "k");
    assert_eq!(cell_str(&cols_qr.rows, 0, 1).to_ascii_lowercase(), "varchar");
    assert_eq!(cell_str(&cols_qr.rows, 0, 2), "191");
    assert_eq!(cell_str(&cols_qr.rows, 1, 0), "doc");
    assert_eq!(cell_str(&cols_qr.rows, 1, 1).to_ascii_lowercase(), "longtext");

    // 3. SingleTxnLedger upsert, update, delete & idempotent replay
    let b1 = RecordBatch::try_new(
        Arc::clone(&dst_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["k1", "k2"])),
            Arc::new(StringViewArray::from(vec![Some(r#"{"v":1}"#), Some(r#"{"v":10}"#)])),
            Arc::new(StringViewArray::from(vec![Some("init_1"), Some("init_2")])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_700_000_000_123_456i64), Some(1_700_000_001_000_000i64)])),
        ],
    )
    .unwrap();
    sink.begin_epoch("my56_e1", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &b1, changed_cols_mask: None }).unwrap();
    let tok1 = sink.prepare_epoch("my56_e1", 1).unwrap();
    assert!(!sink.commit_epoch(&tok1).unwrap().skipped_duplicate);

    let b2_upd = RecordBatch::try_new(
        Arc::clone(&dst_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["k1"])),
            Arc::new(StringViewArray::from(vec![Some(r#"{"v":2}"#)])),
            Arc::new(StringViewArray::from(vec![Some("updated_1")])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_700_000_002_654_321i64)])),
        ],
    )
    .unwrap();
    let b2_del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8View, false)])),
        vec![Arc::new(StringViewArray::from(vec!["k2"]))],
    )
    .unwrap();
    sink.begin_epoch("my56_e2", 2, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &b2_upd, changed_cols_mask: None }).unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&b2_del)).unwrap();
    let tok2 = sink.prepare_epoch("my56_e2", 2).unwrap();
    assert!(!sink.commit_epoch(&tok2).unwrap().skipped_duplicate);
    // Idempotent replay of epoch 2
    sink.begin_epoch("my56_e2", 2, WriteMode::Upsert).unwrap();
    let tok2_dup = sink.prepare_epoch("my56_e2", 2).unwrap();
    assert!(sink.commit_epoch(&tok2_dup).unwrap().skipped_duplicate);

    let rows_after = admin.query("SELECT k, doc, note FROM qtest.compat56_dst ORDER BY k").unwrap();
    assert_eq!(rows_after.rows.len(), 1);
    assert_eq!(cell_str(&rows_after.rows, 0, 0), "k1");
    assert_eq!(cell_str(&rows_after.rows, 0, 1), r#"{"v":2}"#);
    assert_eq!(cell_str(&rows_after.rows, 0, 2), "updated_1");

    // 4. Online ALTER TABLE: AddColumn (JSON -> LONGTEXT) + RenameColumn (CHANGE COLUMN)
    let extra_json = with_logical_type(Field::new("extra_json", DataType::Utf8View, true), LogicalType::Json);
    sink.apply_plan(
        &dst_tbl,
        &TableSchemaPlan::Evolve(vec![
            ColumnEvolution::AddColumn { field: extra_json.clone() },
            ColumnEvolution::RenameColumn { from: "note".into(), to: "summary".into() },
        ]),
    )
    .unwrap();

    let evolved_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8View, false),
        with_logical_type(Field::new("doc", DataType::Utf8View, true), LogicalType::Json),
        Field::new("summary", DataType::Utf8View, true),
        Field::new("updated_at", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        extra_json,
    ]));
    let b3 = RecordBatch::try_new(
        evolved_schema,
        vec![
            Arc::new(StringViewArray::from(vec!["k1"])),
            Arc::new(StringViewArray::from(vec![Some(r#"{"v":3}"#)])),
            Arc::new(StringViewArray::from(vec![Some("renamed_ok")])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_700_000_003_000_000i64)])),
            Arc::new(StringViewArray::from(vec![Some(r#"{"extra":true}"#)])),
        ],
    )
    .unwrap();
    sink.begin_epoch("my56_e3", 3, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &b3, changed_cols_mask: None }).unwrap();
    let tok3 = sink.prepare_epoch("my56_e3", 3).unwrap();
    sink.commit_epoch(&tok3).unwrap();

    let ev_qr = admin
        .query("SELECT summary, extra_json FROM qtest.compat56_dst WHERE k = 'k1'")
        .unwrap();
    assert_eq!(cell_str(&ev_qr.rows, 0, 0), "renamed_ok");
    assert_eq!(cell_str(&ev_qr.rows, 0, 1), r#"{"extra":true}"#);

    // 5. Fail-closed Xa2Pc rejection on both MysqlTransactionalSink and doctor_cloud
    let mut xa_conn = MysqlWireClient::connect(&cfg).unwrap();
    let mut xa_sink = MysqlTransactionalSink::new(&mut xa_conn, dst_tbl.clone(), vec!["k".into()])
        .with_commit_mode(MysqlCommitMode::Xa2Pc);
    let xa_err = xa_sink.begin_epoch("my56_xa_bad", 99, WriteMode::Upsert).unwrap_err();
    assert!(
        matches!(xa_err, ConnectorError::PreflightRejected(ref m) if m.contains("5.7.7") && m.contains("single_txn_ledger")),
        "expected PreflightRejected for MySQL 5.6 XA, got {xa_err:?}"
    );
    let mut doc_checks = Vec::new();
    check_mysql_sink_cloud(
        "127.0.0.1", my.host_port, "root", None, Some("qtest"), MysqlSinkCommitMode::Xa2Pc,
        5_000, 5_000, None, &mut doc_checks, &|s| s,
    );
    let xa_doc = doc_checks.iter().find(|c| c.name == "sink.mysql.xa_2pc").expect("sink.mysql.xa_2pc check");
    assert_eq!(xa_doc.status, DoctorStatus::Fail);
    assert!(xa_doc.detail.contains("5.7.7") && xa_doc.detail.contains("WL#7194"));
    assert!(xa_doc.fix_sql.as_deref().unwrap().contains("single_txn_ledger"));

    // 6. Live Snapshot + (file, pos) Binlog Row CDC round-trip on stock mysql:5.6 (GTID OFF)
    admin
        .execute(
            "CREATE TABLE qtest.orders56_src ( \
                 id BIGINT NOT NULL PRIMARY KEY, \
                 label VARCHAR(64) NOT NULL, \
                 ts TIMESTAMP NOT NULL DEFAULT '2024-01-01 00:00:00', \
                 dt DATETIME NOT NULL \
             ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        )
        .unwrap();
    for i in 1..=3i64 {
        admin
            .execute(&format!(
                "INSERT INTO qtest.orders56_src VALUES ({i}, 'snap_{i}', '2024-01-01 00:00:0{i}', '2024-06-15 12:00:0{i}')"
            ))
            .unwrap();
    }

    let src_tbl = TableId::new("qtest", "orders56_src");
    let mut snap_conn = MysqlWireClient::connect(&cfg).unwrap();
    let mut adapter = MysqlCatalogSplitAdapter::new(&mut snap_conn, 1, 1);
    let spec = adapter.table_spec(&src_tbl).unwrap();
    assert_eq!(spec.pk_columns, vec!["id"]);

    let mut cdc_cfg = cfg.clone();
    cdc_cfg.io_timeout = Duration::from_secs(3);
    let mut cdc = MysqlBinlogStream::new(MysqlWireClient::connect(&cdc_cfg).unwrap(), 56, MysqlBinlogCursor::default());
    cdc.register_table_schema(src_tbl.clone(), Arc::clone(&spec.schema));
    let _fence = cdc.fence_cursor().unwrap();
    let fenced_pos = cdc.cursor().pos;
    assert!(!cdc.cursor().file.is_empty());
    assert!(cdc.cursor().gtid.is_none(), "stock mysql:5.6 runs in (file, pos) mode without GTID");

    let mut cur = None;
    let mut snap_ids = Vec::new();
    while let Some((sp, nc)) = adapter.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(nc);
        for batch in adapter.read_split(&spec, &sp).unwrap() {
            let b = batch.unwrap();
            assert_eq!(b.dlq_count(), 0);
            let ids = b.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            snap_ids.extend_from_slice(ids.values());
        }
    }
    assert_eq!(snap_ids, vec![1, 2, 3]);

    // Live mutations after fence: +1 insert, -1/+1 update, -1 delete (net Z-weight = 0)
    admin
        .execute("INSERT INTO qtest.orders56_src VALUES (4, 'live_ins_56', '2024-02-02 01:02:03', '2024-07-01 08:09:10')")
        .unwrap();
    admin
        .execute("UPDATE qtest.orders56_src SET label = 'live_upd_56' WHERE id = 1")
        .unwrap();
    admin
        .execute("DELETE FROM qtest.orders56_src WHERE id = 2")
        .unwrap();

    let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    voq.register_table(src_tbl.clone(), None);
    let mut commits = 0usize;
    let deadline = Instant::now() + Duration::from_secs(15);
    while commits < 3 && Instant::now() < deadline {
        if let Some(ev) = cdc.next_event().unwrap() {
            if matches!(ev, CdcEvent::Commit { .. }) {
                commits += 1;
            }
            voq.ingest_event(ev).unwrap();
        }
    }
    assert_eq!(commits, 3, "expected 3 committed live binlog transactions from mysql:5.6");
    assert!(cdc.cursor().pos > fenced_pos, "binlog pos must advance past fenced pos");
    assert!(cdc.cursor().gtid.is_none());

    let mut z_sum = 0i32;
    let mut saw_upd = false;
    let mut saw_ins = false;
    for (_, batch) in voq.drain_ready_batches(&src_tbl) {
        assert_eq!(batch.batch.dlq_count(), 0, "valid MySQL 5.6 CDC rows must decode with 0 DLQ");
        for &w in batch.batch.z_weights.as_ref().unwrap().iter() {
            z_sum += w;
        }
        let labels = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..labels.len() {
            if labels.value(r) == "live_upd_56" { saw_upd = true; }
            if labels.value(r) == "live_ins_56" { saw_ins = true; }
        }
    }
    assert_eq!(z_sum, 0, "+1 insert + (-1+1) update + (-1) delete must sum to net 0 Z-weight");
    assert!(saw_ins && saw_upd, "must observe both live INSERT and UPDATE via MySQL 5.6 binlog CDC");
    println!("REAL_MYSQL56_COMPAT_PASS=OK (ver={}, cursor={}:{})", admin.server_version(), cdc.cursor().file, cdc.cursor().pos);
}
