//! Round-6 Unit `U6` Regression Tests (PostgreSQL, MySQL/MariaDB, MongoDB, Dialects):
//! - `R6-RL-3` (P0): PG `long_tail_pg_type` parity in `pg_text_literal_cast_suffix` &
//!   `target_cast_type`, fail-closed partial upsert on unresolved custom OID `>= 16384`
//!   when `target_schema` is `None` or omits `NOT NULL`, untyped literals when all omitted
//!   columns are nullable.
//! - `R6-RL-4` (P0): MongoDB `ControlledFlatten` + `full_document_update_lookup = true` +
//!   `full_doc_json = None` preserves `$deltaring_partial`, `$deltaring_unset`, and overflow mask.
//! - `R6-RL-7`: MySQL `@@sql_mode` probe after `Ok(_)` detects spaced/lowercase
//!   `no_backslash_escapes`; failed `reconnect_to` preserves old `cfg` & `ensured_ledgers`;
//!   successful host/port switch clears `ensured_ledgers`.
//! - `R6-RL-8`: MySQL `ALTER TABLE` single-pass `FoldedColDef` preserves `RelaxNullable`,
//!   post-`RenameColumn` nullability, `WidenType` metadata, `WidenLength` before `RelaxNullable`,
//!   and PK clamping on both `MODIFY COLUMN` and `CHANGE COLUMN`.
//! - `R6-RL-11`: MSSQL `stream_chunked_lob` fails closed when `get_table_schema` errors.
//! - `R6-RL-15`: MySQL `is_label_committed` ignores unscoped legacy rows by default and honors
//!   them only after explicit `.with_legacy_unscoped_ledger(true)`.

#![cfg(all(feature = "postgres", feature = "mysql", feature = "mongodb", feature = "dialects"))]
#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::io::{Cursor, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status as AdbcStatus};
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection, OptionStatement, OptionValue};
use adbc_core::{Connection, Optionable, PartitionedResult, Statement};
use arrow_array::{
    Array, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringViewArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use deltaring_connector::{
    with_logical_type, AdbcSessionConfig, ColumnEvolution, ConnectorError, LogicalType,
    SidecarCdcWire, SidecarControlReq, SidecarControlResp, SidecarFrame, SidecarFrameReader,
    SidecarFrameWriter, SinkWriteOp, TableId, TransactionalTableSink, WriteMode,
    OVERFLOW_JSON_COLUMN,
};
use deltaring_connectors::dialects::{AdbcSessionDialectKind, AdbcSessionExecutor};
use deltaring_connectors::mongodb::bulk_write::{OVERFLOW_PARTIAL_SENTINEL, OVERFLOW_UNSET_SENTINEL};
use deltaring_connectors::mongodb::{
    serve_mongo_sidecar_loop, MongoBulkOp, MongoChangeOp, MongoChangeRecord,
    MongoCollectionBackend, MongoSchemaMode,
};
use deltaring_connectors::mysql::compat::MysqlServerCapabilities;
use deltaring_connectors::mysql::flavor::{
    STMT_COMBINED_STARTUP, STMT_STRIP_NO_BACKSLASH_ESCAPES,
};
use deltaring_connectors::mysql::{
    render_mysql_alter_table_sql_with_caps, MysqlClientConfig, MysqlError, MysqlQueryResult,
    MysqlSqlExecutor, MysqlTransactionalSink, MysqlWireClient,
};
use deltaring_connectors::postgres::catalog::DiscoveredPgTable;
use deltaring_connectors::postgres::{
    PgColumn, PgSqlExecutor, PgTransactionalSink, PgWalError, PG_OID_META_KEY,
};

// --- R6-RL-3: PG custom-OID partial upsert fail-closed + long_tail_pg_type parity ---

#[derive(Default)]
struct PgScriptExec {
    table: Option<DiscoveredPgTable>,
    sql_log: Vec<String>,
}

impl PgSqlExecutor for PgScriptExec {
    fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> {
        self.sql_log.push(sql.to_string());
        Ok(())
    }
    fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> {
        self.sql_log.push(sql.to_string());
        Ok(false)
    }
    fn inspect_pg_table(&mut self, _ns: &str, _tbl: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
        Ok(self.table.clone())
    }
}

fn oid_field(name: &str, dt: DataType, nullable: bool, oid: u32) -> Field {
    let mut meta = HashMap::new();
    meta.insert(PG_OID_META_KEY.to_string(), oid.to_string());
    Field::new(name, dt, nullable).with_metadata(meta)
}

#[test]
fn r6_rl_3_pg_custom_oid_partial_upsert_fails_closed_and_routes_builtin_long_tail_oid() {
    // 1. batch_field with built-in OID 600 (point, no deltaring:pg_type) targeting OID >= 16384
    //    must cast as ::pg_catalog.point on BOTH partial-CTE and full INSERT paths.
    let batch_sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("skip_col", DataType::Utf8View, true),
        oid_field("pt", DataType::Utf8View, true, 600),
    ]));
    let batch = RecordBatch::try_new(
        batch_sc,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec!["x"])),
            Arc::new(StringViewArray::from(vec!["(1,2)"])),
        ],
    )
    .unwrap();
    let target_pt = DiscoveredPgTable {
        rel_oid: 20_001,
        namespace: "public".into(),
        name: "pt_tbl".into(),
        relkind: b'r',
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "skip_col".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "pt".into(), type_oid: 16_410, atttypmod: -1 },
        ],
        pk_columns: vec!["id".into()],
    };
    let mut pt_sink = PgTransactionalSink::new(
        PgScriptExec { table: Some(target_pt), sql_log: Vec::new() },
        TableId::new("public", "pt_tbl"),
        vec!["id".into()],
    );
    pt_sink.begin_epoch("dr_r6_pt_1", 1, WriteMode::Upsert).unwrap();
    pt_sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: Some(&[true, false, true]) }).unwrap();
    let cte = pt_sink.executor().sql_log.iter().find(|s| s.starts_with("WITH _qv")).unwrap();
    assert!(cte.contains("::pg_catalog.point"), "partial CTE must route long_tail_pg_type(batch_field): {cte}");
    pt_sink.abort_by_label("dr_r6_pt_1", None).unwrap();

    pt_sink.begin_epoch("dr_r6_pt_2", 2, WriteMode::Upsert).unwrap();
    pt_sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
    let ins = pt_sink.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"pt_tbl\"")).unwrap();
    assert!(ins.contains("'(1,2)'::pg_catalog.point"), "INSERT must route long_tail_pg_type(batch_field): {ins}");
    pt_sink.abort_by_label("dr_r6_pt_2", None).unwrap();

    // 2. Unresolved custom OID >= 16384 with target_schema == None MUST fail closed.
    let enum_sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, true),
        oid_field("status", DataType::Utf8View, true, 16_400),
    ]));
    let enum_batch = RecordBatch::try_new(
        enum_sc,
        vec![
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(StringViewArray::from(vec!["ignored"])),
            Arc::new(StringViewArray::from(vec!["active"])),
        ],
    )
    .unwrap();
    let mut no_ts_sink = PgTransactionalSink::new(
        PgScriptExec::default(),
        TableId::new("public", "enum_no_ts"),
        vec!["id".into()],
    );
    no_ts_sink.begin_epoch("dr_r6_e1", 1, WriteMode::Upsert).unwrap();
    let err = no_ts_sink
        .write_op(SinkWriteOp::Upsert { batch: &enum_batch, changed_cols_mask: Some(&[true, false, true]) })
        .unwrap_err();
    assert!(err.to_string().contains("target_schema"), "expected fail-closed missing target_schema error, got: {err}");

    // 3. Unresolved custom OID >= 16384 with all omitted columns nullable emits untyped literal in ON CONFLICT.
    let enum_table = DiscoveredPgTable {
        rel_oid: 20_002,
        namespace: "public".into(),
        name: "enum_nullable".into(),
        relkind: b'r',
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "note".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "status".into(), type_oid: 16_400, atttypmod: -1 },
        ],
        pk_columns: vec!["id".into()],
    };
    let mut null_sink = PgTransactionalSink::new(
        PgScriptExec { table: Some(enum_table), sql_log: Vec::new() },
        TableId::new("public", "enum_nullable"),
        vec!["id".into()],
    );
    null_sink.begin_epoch("dr_r6_e3", 1, WriteMode::Upsert).unwrap();
    null_sink
        .write_op(SinkWriteOp::Upsert { batch: &enum_batch, changed_cols_mask: Some(&[true, false, true]) })
        .unwrap();
    let sql = null_sink.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"enum_nullable\"")).unwrap();
    assert!(sql.contains("VALUES (10, 'active') ON CONFLICT"), "expected untyped literal: {sql}");
    assert!(!sql.to_ascii_uppercase().contains("::TEXT"), "must never emit ::text: {sql}");
}

// --- R6-RL-4: MongoDB ControlledFlatten + updateLookup=true + null full_doc_json ---

struct NullRaceMongoBackend {
    sample_doc: String,
    change: Option<MongoChangeRecord>,
}

impl MongoCollectionBackend for NullRaceMongoBackend {
    fn schema_mode(&self) -> MongoSchemaMode { MongoSchemaMode::default() }
    fn full_document_update_lookup(&self) -> bool { true }
    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![TableId::new("app", "docs")])
    }
    fn sample_docs(&mut self, _: &TableId, _: usize) -> Result<Vec<String>, ConnectorError> {
        Ok(vec![self.sample_doc.clone()])
    }
    fn next_id_bound(&mut self, _: &TableId, _: Option<&str>, _: usize) -> Result<(Option<String>, bool), ConnectorError> {
        Ok((None, false))
    }
    fn scan_id_range(&mut self, _: &TableId, _: Option<&str>, _: Option<&str>) -> Result<Vec<String>, ConnectorError> {
        Ok(Vec::new())
    }
    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { Ok(1) }
    fn seek_after_resume_token(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> { Ok(self.change.take()) }
    fn ack_resume_token(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn truncate_collection(&mut self, _: &TableId) -> Result<(), ConnectorError> { Ok(()) }
    fn execute_bulk_write(&mut self, _: &TableId, _: &[MongoBulkOp]) -> Result<u64, ConnectorError> { Ok(0) }
    fn is_epoch_committed(&mut self, _: &str, _: &str) -> Result<bool, ConnectorError> { Ok(false) }
    fn record_epoch_committed(&mut self, _: &str, _: &str) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn r6_rl_4_mongo_controlled_flatten_null_full_doc_preserves_partial_unset_and_overflow_mask() {
    let mut be = NullRaceMongoBackend {
        sample_doc: r#"{"_id":"d1","status":"open","keep":"v","note":"hello"}"#.into(),
        change: Some(MongoChangeRecord {
            resume_token: 9,
            resume_cursor: None,
            collection: TableId::new("app", "docs"),
            op: MongoChangeOp::Update {
                id: "d1".into(),
                full_doc_json: None,
                updated_fields_json: r#"{"status":"done","dyn_extra":99}"#.into(),
                removed_fields: vec!["note".into(), "dyn_removed".into()],
            },
        }),
    };
    let mut req = Vec::new();
    SidecarFrameWriter::new(&mut req)
        .write_control(&serde_json::to_vec(&SidecarControlReq::NextCdcEvent { after_cursor: None }).unwrap())
        .unwrap();
    let mut resp = Vec::new();
    serve_mongo_sidecar_loop(&mut be, Cursor::new(req), &mut resp).unwrap();

    let mut fr = SidecarFrameReader::new(Cursor::new(resp));
    let SidecarFrame::Control(cb) = fr.read_frame().unwrap().unwrap() else { panic!("ctrl"); };
    let SidecarControlResp::Cdc(SidecarCdcWire::Data { changed_cols_mask: Some(mask), .. }) =
        serde_json::from_slice::<SidecarControlResp>(&cb).unwrap()
    else { panic!("cdc data"); };
    let SidecarFrame::Batch(qb) = fr.read_frame().unwrap().unwrap() else { panic!("batch"); };

    let sc = qb.payload.schema();
    let ov_idx = sc.index_of(OVERFLOW_JSON_COLUMN).unwrap();
    assert!(mask[ov_idx], "overflow mask bit MUST be true on null fullDocument fallback");
    let ov_text = qb.payload.column(ov_idx).as_any().downcast_ref::<StringViewArray>().unwrap().value(0);
    let ov_json: serde_json::Value = serde_json::from_str(ov_text).unwrap();
    assert_eq!(ov_json[OVERFLOW_PARTIAL_SENTINEL], serde_json::json!(true));
    assert_eq!(ov_json[OVERFLOW_UNSET_SENTINEL], serde_json::json!(["note", "dyn_removed"]));
    assert_eq!(ov_json["dyn_extra"], serde_json::json!(99));
}

// --- R6-RL-7: MySQL @@sql_mode probe after Ok(_) + atomic reconnect_to ---

fn write_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let n = payload.len();
    s.write_all(&[(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq]).unwrap();
    s.write_all(payload).unwrap();
    s.flush().unwrap();
}

fn read_pkt(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).ok()?;
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut buf = vec![0u8; len];
    if len > 0 { s.read_exact(&mut buf).ok()?; }
    Some((hdr[3], buf))
}

fn write_lenenc(out: &mut Vec<u8>, bytes: &[u8]) {
    out.push(bytes.len() as u8);
    out.extend_from_slice(bytes);
}

fn write_one_cell(s: &mut TcpStream, col: &str, val: &[u8]) {
    write_pkt(s, 1, &[1]);
    let mut cd = Vec::new();
    for part in [b"def".as_slice(), b"", b"", b"", col.as_bytes(), col.as_bytes()] {
        write_lenenc(&mut cd, part);
    }
    cd.push(0x0C);
    cd.extend_from_slice(&[33, 0, 200, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
    write_pkt(s, 2, &cd);
    write_pkt(s, 3, &[0xFE, 0, 0, 2, 0]);
    let mut row = Vec::new();
    write_lenenc(&mut row, val);
    write_pkt(s, 4, &row);
    write_pkt(s, 5, &[0xFE, 0, 0, 2, 0]);
}

fn spawn_mysql_mode_server(banner: &'static str, sql_mode: &'static str) -> (u16, Arc<Mutex<Vec<String>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = Arc::clone(&seen);
    let h = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let mut hs = vec![10u8];
        hs.extend_from_slice(banner.as_bytes()); hs.push(0);
        hs.extend_from_slice(&1u32.to_le_bytes());
        hs.extend_from_slice(b"12345678\0");
        hs.extend_from_slice(&0xF7FFu16.to_le_bytes()); hs.push(45);
        hs.extend_from_slice(&0x0002u16.to_le_bytes()); hs.extend_from_slice(&0x0008u16.to_le_bytes());
        hs.push(21); hs.extend_from_slice(&[0u8; 10]);
        hs.extend_from_slice(b"123456789012\0"); hs.extend_from_slice(b"mysql_native_password\0");
        write_pkt(&mut s, 0, &hs);
        let (seq, _) = read_pkt(&mut s).unwrap();
        write_pkt(&mut s, seq.wrapping_add(1), &[0x00, 0, 0, 2, 0, 0, 0]);
        while let Some((_, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
                seen_srv.lock().unwrap().push(sql.clone());
                if sql == "SELECT @@sql_mode" {
                    write_one_cell(&mut s, "@@sql_mode", sql_mode.as_bytes());
                } else {
                    write_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                }
            }
        }
    });
    (port, seen, h)
}

#[test]
fn r6_rl_7_mysql_probes_sql_mode_after_ok_and_reconnect_to_is_atomic() {
    // 1. MySQL 8 combined startup returns Ok, but server still has spaced/lowercase no_backslash_escapes.
    let (p1, q1, h1) = spawn_mysql_mode_server("8.0.36", "STRICT_TRANS_TABLES, no_backslash_escapes ");
    let mut c1 = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p1, "r", None)).unwrap();
    assert!(c1.no_backslash_escapes(), "probe after Ok(_) must detect spaced lowercase token");
    assert_eq!(*q1.lock().unwrap(), vec![STMT_COMBINED_STARTUP, "SELECT @@sql_mode"]);

    // 2. MariaDB split startup returns Ok on STMT_STRIP_NO_BACKSLASH_ESCAPES, probe still runs.
    let (p2, q2, h2) = spawn_mysql_mode_server("11.4.2-MariaDB", "ANSI,\tNo_Backslash_Escapes");
    let c2 = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p2, "r", None)).unwrap();
    assert!(c2.no_backslash_escapes());
    assert!(q2.lock().unwrap().iter().any(|s| s == STMT_STRIP_NO_BACKSLASH_ESCAPES));
    assert_eq!(q2.lock().unwrap().last().map(String::as_str), Some("SELECT @@sql_mode"));
    drop(c2);
    h2.join().unwrap();

    // 3. Failed reconnect_to preserves old cfg and ensured_ledgers.
    c1.record_ledger_ensured("shop");
    let dead_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_port = dead_listener.local_addr().unwrap().port();
    drop(dead_listener);
    assert!(c1.reconnect_to("127.0.0.1", dead_port).is_err());
    assert_eq!(c1.config().host, "127.0.0.1");
    assert_eq!(c1.config().port, p1);
    assert!(c1.is_ledger_ensured("shop"));

    // 4. Successful reconnect_to to a new port updates cfg and clears ensured_ledgers.
    let (p3, _q3, h3) = spawn_mysql_mode_server("8.0.36", "STRICT_TRANS_TABLES");
    c1.reconnect_to("127.0.0.1", p3).unwrap();
    assert_eq!(c1.config().port, p3);
    assert!(!c1.is_ledger_ensured("shop"));
    assert!(!c1.no_backslash_escapes());
    drop(c1);
    h1.join().unwrap();
    h3.join().unwrap();
}

// --- R6-RL-8: MySQL ALTER TABLE single-pass folding ---

#[test]
fn r6_rl_8_mysql_alter_folding_preserves_nullability_metadata_and_pk_clamp() {
    let base = Schema::new(vec![
        Field::new("pk", DataType::Utf8, false),
        Field::new("x", DataType::Utf8, false),
        with_logical_type(Field::new("doc", DataType::Utf8, false), LogicalType::Json),
    ]);
    let caps8 = MysqlServerCapabilities::from_handshake("8.0.36");
    let stmts8 = render_mysql_alter_table_sql_with_caps(
        "db",
        "t",
        Some(&base),
        &["pk".into()],
        &[
            ColumnEvolution::RelaxNullable { name: "x".into() },
            ColumnEvolution::WidenLength { name: "x".into(), from: 20, to: 200 },
            ColumnEvolution::RenameColumn { from: "x".into(), to: "y".into() },
            ColumnEvolution::WidenLength { name: "y".into(), from: 200, to: 300 },
            ColumnEvolution::WidenLength { name: "pk".into(), from: 64, to: 10_000 },
            ColumnEvolution::WidenType { name: "doc".into(), from: DataType::Utf8, to: DataType::LargeUtf8 },
        ],
        caps8,
    )
    .unwrap();
    assert_eq!(stmts8[1], "ALTER TABLE `db`.`t` MODIFY COLUMN `x` VARCHAR(200) NULL");
    assert_eq!(stmts8[3], "ALTER TABLE `db`.`t` MODIFY COLUMN `y` VARCHAR(300) NULL");
    assert_eq!(stmts8[4], "ALTER TABLE `db`.`t` MODIFY COLUMN `pk` VARCHAR(255) NOT NULL");
    assert_eq!(stmts8[5], "ALTER TABLE `db`.`t` MODIFY COLUMN `doc` JSON NOT NULL");

    // Non-null column renamed then widened keeps NOT NULL; WidenLength followed by RelaxNullable keeps width.
    let base2 = Schema::new(vec![Field::new("nn", DataType::Utf8, false)]);
    let stmts57 = render_mysql_alter_table_sql_with_caps(
        "db",
        "t",
        Some(&base2),
        &[],
        &[
            ColumnEvolution::RenameColumn { from: "nn".into(), to: "nn2".into() },
            ColumnEvolution::WidenLength { name: "nn2".into(), from: 20, to: 120 },
            ColumnEvolution::RelaxNullable { name: "nn2".into() },
        ],
        MysqlServerCapabilities::from_handshake("5.7.44"),
    )
    .unwrap();
    assert_eq!(stmts57[1], "ALTER TABLE `db`.`t` MODIFY COLUMN `nn2` VARCHAR(120) NOT NULL");
    assert_eq!(stmts57[2], "ALTER TABLE `db`.`t` MODIFY COLUMN `nn2` VARCHAR(120) NULL");
}

// --- R6-RL-11: MSSQL get_table_schema failure fails closed ---

struct FailSchemaConn;
struct NoopStmt;

impl Optionable for NoopStmt {
    type Option = OptionStatement;
    fn set_option(&mut self, _: Self::Option, _: OptionValue) -> AdbcResult<()> { Ok(()) }
    fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
}

impl Statement for NoopStmt {
    fn bind(&mut self, _: RecordBatch) -> AdbcResult<()> { Ok(()) }
    fn bind_stream(&mut self, _: Box<dyn RecordBatchReader + Send>) -> AdbcResult<()> { Ok(()) }
    fn prepare(&mut self) -> AdbcResult<()> { Ok(()) }
    fn set_sql_query(&mut self, _: impl AsRef<str>) -> AdbcResult<()> { Ok(()) }
    fn set_substrait_plan(&mut self, _: impl AsRef<[u8]>) -> AdbcResult<()> { Ok(()) }
    fn execute_schema(&mut self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
    fn execute_partitions(&mut self) -> AdbcResult<PartitionedResult> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_parameter_schema(&self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
    fn execute_update(&mut self) -> AdbcResult<Option<i64>> { Ok(Some(0)) }
    fn execute(&mut self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
}

impl Optionable for FailSchemaConn {
    type Option = OptionConnection;
    fn set_option(&mut self, _: Self::Option, _: OptionValue) -> AdbcResult<()> { Ok(()) }
    fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
}

impl Connection for FailSchemaConn {
    type StatementType = NoopStmt;
    fn new_statement(&mut self) -> AdbcResult<Self::StatementType> { Ok(NoopStmt) }
    fn cancel(&mut self) -> AdbcResult<()> { Ok(()) }
    fn get_info(&self, _: Option<HashSet<InfoCode>>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
    fn get_objects(&self, _: ObjectDepth, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: Option<Vec<&str>>, _: Option<&str>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
    fn get_table_schema(&self, _: Option<&str>, _: Option<&str>, _: &str) -> AdbcResult<Schema> {
        Err(AdbcError::with_message_and_status("schema lookup denied", AdbcStatus::IO))
    }
    fn get_table_types(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
    fn get_statistic_names(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
    fn get_statistics(&self, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: bool) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
    fn commit(&mut self) -> AdbcResult<()> { Ok(()) }
    fn rollback(&mut self) -> AdbcResult<()> { Ok(()) }
    fn read_partition(&self, _: impl AsRef<[u8]>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
}

#[test]
fn r6_rl_11_mssql_stream_chunked_lob_fails_closed_on_schema_error() {
    let cfg = AdbcSessionConfig::in_process("mssql://host/db");
    let mut exec = AdbcSessionExecutor::new(FailSchemaConn, AdbcSessionDialectKind::Mssql, cfg).unwrap();
    let pk_row = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    let err = exec
        .stream_chunked_lob(&TableId::new("dbo", "docs"), "body", &["id".into()], &pk_row)
        .unwrap_err();
    assert!(err.to_string().contains("schema lookup denied"), "got: {err}");
}

// --- R6-RL-15: MySQL legacy unscoped ledger fallback disabled by default ---

#[derive(Default)]
struct LegacyLedgerExec {
    queries: Vec<String>,
}

impl MysqlSqlExecutor for LegacyLedgerExec {
    fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
        self.queries.push(sql.to_string());
        let hit = sql.contains("OR `txn_label` = 'ep1'");
        let rows = if hit { vec![vec![Some(b"1".to_vec())]] } else { Vec::new() };
        Ok(MysqlQueryResult { columns: Vec::new(), rows, affected_rows: 0 })
    }
    fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> {
        self.queries.push(sql.to_string());
        Ok(1)
    }
}

#[test]
fn r6_rl_15_mysql_legacy_unscoped_ledger_disabled_by_default_and_opt_in() {
    let mut default_sink = MysqlTransactionalSink::new(
        LegacyLedgerExec::default(),
        TableId::new("shop", "orders"),
        vec!["id".into()],
    );
    default_sink.begin_epoch("ep1", 1, WriteMode::Upsert).unwrap();
    let q_default = default_sink.executor().queries.iter().find(|q| q.starts_with("SELECT 1 FROM `shop`.`_deltaring_sink_commits`")).unwrap();
    assert!(!q_default.contains("OR `txn_label`"), "default ledger lookup must not fall back to unscoped label: {q_default}");
    assert!(default_sink.executor().queries.iter().any(|q| q == "START TRANSACTION"));
    default_sink.abort_by_label("ep1", None).unwrap();

    let mut opt_in_sink = MysqlTransactionalSink::new(
        LegacyLedgerExec::default(),
        TableId::new("shop", "orders"),
        vec!["id".into()],
    )
    .with_legacy_unscoped_ledger(true);
    opt_in_sink.begin_epoch("ep1", 1, WriteMode::Upsert).unwrap();
    let q_opt = opt_in_sink.executor().queries.iter().find(|q| q.starts_with("SELECT 1 FROM `shop`.`_deltaring_sink_commits`")).unwrap();
    assert!(q_opt.contains("OR `txn_label` = 'ep1'"), "opt-in must enable legacy unscoped lookup: {q_opt}");
    assert!(!opt_in_sink.executor().queries.iter().any(|q| q == "START TRANSACTION"), "matched legacy row must skip duplicate epoch");
}
