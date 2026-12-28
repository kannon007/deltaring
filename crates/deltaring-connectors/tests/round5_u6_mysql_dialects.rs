//! Round-5 Unit `U6` Regression Tests (MySQL/MariaDB, ADBC & Dialects):
//! - `R5-RL-4`: MariaDB GTID baseline guard (`0xA3` / `start_mariadb_gtid_dump`).
//! - `R5-RL-5`: `MysqlWireClient` malformed response poisoning + mid-packet timeout error.
//! - `R5-RL-6`: `CHANGE COLUMN` fallback folding prior `actions[..idx]`.
//! - `#220` #5: `NO_BACKSLASH_ESCAPES` detection (0 extra RTTs on success, fail-closed probe) +
//!   `_utf8mb4 X'<hex>'` across all 5 callers (`source_stream`, `sink_cell`, `sink`,
//!   `fast_snapshot`, `split_cursor`).
//! - `#220` #2: SQL Server `BINARY(10)` LSN validation, left-padding, and min-LSN check SQL.
//! - `#220` #6: `AdbcSessionExecutor::inspect_table` `get_objects` & batch error propagation.
//! - `#220` #7: `AdbcDialectSink` case-insensitive PK deduplication (`Utf8`/`Utf8View`/`LargeUtf8`).

#![cfg(all(feature = "mysql", feature = "dialects"))]
#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status as AdbcStatus};
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection, OptionStatement, OptionValue};
use adbc_core::{Connection, Optionable, PartitionedResult, Statement};
use arrow_array::{
    Int64Array, LargeStringArray, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    StringViewArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use deltaring_connector::{
    AdbcSessionConfig, CdcEvent, ColumnEvolution, ConnectorError, MultiplexedCdcStream,
    NamespaceFilter, RdbmsDialect, SinkWriteOp, SplitEnumerator, SplitReader, TableId, TableSpec,
    TransactionalTableSink, WriteMode,
};
use deltaring_connectors::auth_crypto::crc32_ieee;
use deltaring_connectors::dialects::cdc_sidecar_sql::{
    build_mssql_cdc_min_lsn_check_sql, build_mssql_cdc_poll_sql, build_mssql_cdc_poll_sql_after,
    MssqlCdcCursor,
};
use deltaring_connectors::dialects::{
    AdbcDialectExecutor, AdbcDialectSink, AdbcSessionDialectKind, AdbcSessionExecutor,
    OracleDialect, SqlServerDialect,
};
use deltaring_connectors::mysql::compat::MysqlServerCapabilities;
use deltaring_connectors::mysql::flavor::STMT_STRIP_NO_BACKSLASH_ESCAPES;
use deltaring_connectors::mysql::{
    discover_single_mysql_table, plan_mysql_numeric_pk_ranges,
    render_mysql_alter_table_sql_with_caps, MysqlBinlogCursor, MysqlBinlogDecoder,
    MysqlBinlogStream, MysqlCatalogSplitAdapter, MysqlClientConfig, MysqlError, MysqlQueryResult,
    MysqlSqlExecutor, MysqlTransactionalSink, MysqlWireClient,
};

fn write_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let n = payload.len();
    let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq];
    s.write_all(&hdr).unwrap();
    s.write_all(payload).unwrap();
    s.flush().unwrap();
}

fn read_pkt(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    s.read_exact(&mut hdr).ok()?;
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut buf = vec![0u8; len];
    if len > 0 {
        s.read_exact(&mut buf).ok()?;
    }
    Some((hdr[3], buf))
}

fn ok_pkt() -> Vec<u8> {
    vec![0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]
}

fn err_pkt(code: u16, msg: &str) -> Vec<u8> {
    let mut p = vec![0xFF];
    p.extend_from_slice(&code.to_le_bytes());
    p.push(b'#');
    p.extend_from_slice(b"42000");
    p.extend_from_slice(msg.as_bytes());
    p
}

fn write_lenenc(out: &mut Vec<u8>, bytes: &[u8]) {
    let n = bytes.len();
    if n < 251 {
        out.push(n as u8);
    } else {
        out.push(0xFC);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    }
    out.extend_from_slice(bytes);
}

fn write_single_cell_rs(s: &mut TcpStream, col: &str, val: Option<&[u8]>) {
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
    match val {
        Some(b) => write_lenenc(&mut row, b),
        None => row.push(0xFB),
    }
    write_pkt(s, 4, &row);
    write_pkt(s, 5, &[0xFE, 0, 0, 2, 0]);
}

fn send_handshake(s: &mut TcpStream, banner: &str) {
    let mut hs = vec![10u8];
    hs.extend_from_slice(banner.as_bytes());
    hs.push(0);
    hs.extend_from_slice(&1u32.to_le_bytes());
    hs.extend_from_slice(b"12345678\0");
    hs.extend_from_slice(&0xF7FFu16.to_le_bytes());
    hs.push(45);
    hs.extend_from_slice(&0x0002u16.to_le_bytes());
    hs.extend_from_slice(&0x0008u16.to_le_bytes());
    hs.push(21);
    hs.extend_from_slice(&[0u8; 10]);
    hs.extend_from_slice(b"123456789012\0");
    hs.extend_from_slice(b"mysql_native_password\0");
    write_pkt(s, 0, &hs);
    let (cseq, _) = read_pkt(s).unwrap();
    write_pkt(s, cseq.wrapping_add(1), &ok_pkt());
}

fn wrap_binlog_ev(etype: u8, server_id: u32, next_pos: u32, body: &[u8]) -> Vec<u8> {
    let total = (19 + body.len() + 4) as u32;
    let mut p = vec![0x00];
    p.extend_from_slice(&1_700_000_000u32.to_le_bytes());
    p.push(etype);
    p.extend_from_slice(&server_id.to_le_bytes());
    p.extend_from_slice(&total.to_le_bytes());
    p.extend_from_slice(&next_pos.to_le_bytes());
    p.extend_from_slice(&0u16.to_le_bytes());
    p.extend_from_slice(body);
    let crc = crc32_ieee(&p[1..]);
    p.extend_from_slice(&crc.to_le_bytes());
    p
}

#[test]
fn r5_rl_4_mariadb_gtid_baseline_guard_and_empty_fresh_server_dump() {
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor {
        file: "mariadb-bin.000003".into(),
        pos: 4,
        gtid: None,
    });
    dec.set_checksum_crc32(true);
    let mut g1 = Vec::new();
    g1.extend_from_slice(&10u64.to_le_bytes());
    g1.extend_from_slice(&0u32.to_le_bytes());
    g1.push(0x00);
    assert!(matches!(
        dec.decode_event(&wrap_binlog_ev(0xA2, 7, 100, &g1)[1..]).unwrap(),
        Some(CdcEvent::Begin { .. })
    ));
    assert!(matches!(
        dec.decode_event(&wrap_binlog_ev(16, 7, 140, &1u64.to_le_bytes())[1..]).unwrap(),
        Some(CdcEvent::Commit { .. })
    ));
    assert!(dec.executed_mariadb_gtids().is_empty(), "0xA2 before 0xA3 must NOT merge");
    assert!(dec.cursor.gtid.is_none());

    // Now feed 0xA3 GTID_LIST_EVENT (empty server baseline) -> subsequent 0xA2 merges.
    assert!(dec.decode_event(&wrap_binlog_ev(0xA3, 7, 150, &0u32.to_le_bytes())[1..]).unwrap().is_none());
    let mut g2 = Vec::new();
    g2.extend_from_slice(&11u64.to_le_bytes());
    g2.extend_from_slice(&0u32.to_le_bytes());
    g2.push(0x00);
    dec.decode_event(&wrap_binlog_ev(0xA2, 7, 180, &g2)[1..]).unwrap();
    dec.decode_event(&wrap_binlog_ev(16, 7, 220, &2u64.to_le_bytes())[1..]).unwrap();
    assert_eq!(dec.executed_mariadb_gtids().to_text(), "0-7-11");

    // Empty fresh MariaDB server via start_mariadb_gtid_dump must set baseline_known = true.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        send_handshake(&mut s, "11.4.2-MariaDB");
        while let Some((_, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]);
                if sql == "SELECT @@sql_mode" {
                    write_single_cell_rs(&mut s, "@@sql_mode", Some(b"STRICT_TRANS_TABLES"));
                } else if sql == "SELECT @@global.gtid_current_pos" {
                    write_single_cell_rs(&mut s, "g", Some(b""));
                } else {
                    write_pkt(&mut s, 1, &ok_pkt());
                }
            } else if pkt[0] == 0x12 {
                let mut g = Vec::new();
                g.extend_from_slice(&1u64.to_le_bytes());
                g.extend_from_slice(&0u32.to_le_bytes());
                g.push(0x00);
                write_pkt(&mut s, 1, &wrap_binlog_ev(0xA2, 9, 100, &g));
                write_pkt(&mut s, 2, &wrap_binlog_ev(16, 9, 140, &10u64.to_le_bytes()));
                break;
            }
        }
    });
    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "r", None)).unwrap();
    let mut stream = MysqlBinlogStream::new(client, 99, MysqlBinlogCursor::default())
        .with_edge_options(Vec::new(), true, Vec::new(), 0, Duration::from_millis(20));
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
    assert_eq!(stream.decoder().executed_mariadb_gtids().to_text(), "0-9-1");
    srv.join().unwrap();
}

#[test]
fn r5_rl_5_malformed_query_responses_close_wire_and_mid_packet_timeout_errors() {
    let cases: &[Vec<u8>] = &[
        vec![],                      // empty COM_QUERY response
        vec![0x00, 0xFC, 1],         // truncated OK lenenc affected_rows
        vec![0xFC, 0x00, 0x00],      // invalid col_u64 = 0
        vec![0xFD, 0x01, 0x20, 0x00], // col_u64 > MAX_MYSQL_COLUMNS (8193)
        vec![0x01],                  // col_count=1 followed by truncated ColumnDefinition41
    ];
    for (idx, first_pkt) in cases.iter().enumerate() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let resp = first_pkt.clone();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            send_handshake(&mut s, "8.0.36");
            let _ = read_pkt(&mut s).unwrap(); // startup SET
            write_pkt(&mut s, 1, &ok_pkt());
            let _ = read_pkt(&mut s).unwrap(); // SELECT @@sql_mode
            write_single_cell_rs(&mut s, "@@sql_mode", Some(b"STRICT_TRANS_TABLES"));
            let _ = read_pkt(&mut s).unwrap(); // COM_QUERY
            write_pkt(&mut s, 1, &resp);
            if idx == 4 {
                write_pkt(&mut s, 2, &[0x01, b'x']); // malformed ColumnDefinition41
            }
        });
        let mut client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "r", None)).unwrap();
        assert!(client.query("SELECT 1").is_err(), "case {idx} must error");
        assert!(client.is_closed(), "case {idx} must poison client.closed");
        assert!(client.query("SELECT 2").is_err());
        srv.join().unwrap();
    }

    // Mid-packet timeout with NO open txn and failover disabled must return Err(Transport).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        send_handshake(&mut s, "8.0.36");
        while let Some((_, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                if &pkt[1..] == b"SELECT @@sql_mode" {
                    write_single_cell_rs(&mut s, "@@sql_mode", Some(b"STRICT_TRANS_TABLES"));
                } else {
                    write_pkt(&mut s, 1, &ok_pkt());
                }
            } else if pkt[0] == 0x12 {
                s.write_all(&[0x10, 0x00]).unwrap();
                s.flush().unwrap();
                let _ = done_rx.recv();
                break;
            }
        }
    });
    let mut cfg = MysqlClientConfig::new("127.0.0.1", port, "r", None);
    cfg.io_timeout = Duration::from_millis(60);
    let client = MysqlWireClient::connect(&cfg).unwrap();
    let mut stream = MysqlBinlogStream::new(
        client,
        108,
        MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
    );
    let err = stream.next_event().unwrap_err();
    assert!(matches!(err, ConnectorError::Transport(_)), "got {err:?}");
    let _ = done_tx.send(());
    srv.join().unwrap();
}

#[test]
fn r5_rl_6_change_column_folds_all_prior_actions() {
    let caps = MysqlServerCapabilities::from_handshake("5.7.44-log");
    assert!(!caps.supports_rename_column);
    let base = Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
    ]);
    let acts = vec![
        ColumnEvolution::WidenLength { name: "name".into(), from: 20, to: 100 },
        ColumnEvolution::RelaxNullable { name: "name".into() },
        ColumnEvolution::RenameColumn { from: "name".into(), to: "full_name".into() },
        ColumnEvolution::AddColumn { field: Field::new("code", DataType::Int32, false) },
        ColumnEvolution::RenameColumn { from: "code".into(), to: "code_v2".into() },
        ColumnEvolution::WidenType { name: "code_v2".into(), from: DataType::Int32, to: DataType::Int64 },
        ColumnEvolution::RenameColumn { from: "code_v2".into(), to: "code_v3".into() },
        ColumnEvolution::WidenLength { name: "full_name".into(), from: 100, to: 10_000 },
        ColumnEvolution::RenameColumn { from: "full_name".into(), to: "bio".into() },
    ];
    let stmts = render_mysql_alter_table_sql_with_caps("db", "t", Some(&base), &["id".into()], &acts, caps).unwrap();
    assert_eq!(stmts[2], "ALTER TABLE `db`.`t` CHANGE COLUMN `name` `full_name` VARCHAR(100) NULL");
    assert_eq!(stmts[4], "ALTER TABLE `db`.`t` CHANGE COLUMN `code` `code_v2` INT NULL");
    assert_eq!(stmts[6], "ALTER TABLE `db`.`t` CHANGE COLUMN `code_v2` `code_v3` BIGINT NULL");
    assert_eq!(stmts[8], "ALTER TABLE `db`.`t` CHANGE COLUMN `full_name` `bio` LONGTEXT NULL");
}

#[derive(Default)]
struct RecordingMysqlExec {
    nbe: bool,
    queries: Vec<String>,
}

impl MysqlSqlExecutor for RecordingMysqlExec {
    fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
        self.queries.push(sql.to_string());
        if sql.contains("information_schema.COLUMNS") {
            return Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![
                    Some(b"id".to_vec()), Some(b"varchar".to_vec()), Some(b"varchar(64)".to_vec()),
                    Some(b"NO".to_vec()), Some(b"64".to_vec()), None, None, Some(b"utf8mb4".to_vec()),
                    Some(b"utf8mb4_bin".to_vec()),
                ]],
                affected_rows: 0,
            });
        }
        if sql.contains("KEY_COLUMN_USAGE") {
            return Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"id".to_vec())]],
                affected_rows: 0,
            });
        }
        if sql.contains("SELECT MIN(") {
            return Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"1".to_vec()), Some(b"10".to_vec())]],
                affected_rows: 0,
            });
        }
        if sql.contains("TABLE_ROWS") {
            return Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"10".to_vec())]],
                affected_rows: 0,
            });
        }
        if sql.contains("LIMIT 2 OFFSET") {
            return Ok(MysqlQueryResult {
                columns: Vec::new(),
                rows: vec![vec![Some(b"a\\b".to_vec())], vec![Some(b"c\\d".to_vec())]],
                affected_rows: 0,
            });
        }
        Ok(MysqlQueryResult::default())
    }
    fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> {
        self.queries.push(sql.to_string());
        Ok(1)
    }
    fn no_backslash_escapes(&self) -> bool { self.nbe }
}

fn spawn_sql_mode_server(
    banner: &'static str,
    fail_strip: bool,
    sql_mode_reply: Option<Result<Option<&'static [u8]>, u16>>,
) -> (u16, Arc<Mutex<Vec<String>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = Arc::clone(&seen);
    let h = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        send_handshake(&mut s, banner);
        while let Some((_, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
                seen_srv.lock().unwrap().push(sql.clone());
                if fail_strip && sql == STMT_STRIP_NO_BACKSLASH_ESCAPES {
                    write_pkt(&mut s, 1, &err_pkt(1227, "access denied"));
                } else if sql == "SELECT @@sql_mode" {
                    match sql_mode_reply {
                        Some(Ok(v)) => write_single_cell_rs(&mut s, "@@sql_mode", v),
                        Some(Err(code)) => write_pkt(&mut s, 1, &err_pkt(code, "denied")),
                        None => write_pkt(&mut s, 1, &ok_pkt()),
                    }
                } else {
                    write_pkt(&mut s, 1, &ok_pkt());
                }
            }
        }
    });
    (port, seen, h)
}

#[test]
fn decision3_no_backslash_escapes_probe_and_all_5_callers() {
    // 1. Standard MySQL 8: probes SELECT @@sql_mode even after Ok(_) (R6-RL-7).
    let (p1, q1, h1) = spawn_sql_mode_server("8.0.36", false, Some(Ok(Some(b"STRICT_TRANS_TABLES"))));
    let c1 = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p1, "r", None)).unwrap();
    assert!(!c1.no_backslash_escapes());
    drop(c1);
    h1.join().unwrap();
    assert_eq!(q1.lock().unwrap().len(), 2);
    assert_eq!(q1.lock().unwrap()[1], "SELECT @@sql_mode");

    // 2. Proxy rejecting SET sql_mode with active NO_BACKSLASH_ESCAPES -> flag true.
    let (p2, q2, h2) = spawn_sql_mode_server(
        "5.7.25-OceanBase_CE-v4.2.1.0",
        true,
        Some(Ok(Some(b"STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES"))),
    );
    let c2 = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p2, "r", None)).unwrap();
    assert!(c2.no_backslash_escapes());
    drop(c2);
    h2.join().unwrap();
    assert!(q2.lock().unwrap().iter().any(|q| q == "SELECT @@sql_mode"));

    // 3. Proxy rejecting SET sql_mode with empty @@sql_mode -> flag false (valid empty mode).
    let (p3, _, h3) = spawn_sql_mode_server("5.7.25-OceanBase_CE", true, Some(Ok(Some(b""))));
    let c3 = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p3, "r", None)).unwrap();
    assert!(!c3.no_backslash_escapes());
    drop(c3);
    h3.join().unwrap();

    // 4. Proxy rejecting SET sql_mode AND @@sql_mode unreadable (error / NULL) -> fail closed!
    let (p4, _, h4) = spawn_sql_mode_server("5.7.25-OceanBase_CE", true, Some(Err(1227)));
    assert!(MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p4, "r", None)).is_err());
    h4.join().unwrap();
    let (p5, _, h5) = spawn_sql_mode_server("5.7.25-OceanBase_CE", true, Some(Ok(None)));
    assert!(MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p5, "r", None)).is_err());
    h5.join().unwrap();

    // 5. All 5 callers emit `_utf8mb4 X'<hex>'` for `\`, `\0`, `\r`, `\n`, `\x1a` when active.
    let mut exec = RecordingMysqlExec { nbe: true, queries: Vec::new() };
    // Caller 1: source_stream (discover_single_mysql_table)
    let _ = discover_single_mysql_table(&mut exec, "a\\b", "t\nd").unwrap();
    assert!(exec.queries.iter().any(|q| q.contains("_utf8mb4 X'615c62'") && q.contains("_utf8mb4 X'740a64'")));

    // Caller 4: fast_snapshot (information_schema.TABLES TABLE_ROWS)
    exec.queries.clear();
    let _ = plan_mysql_numeric_pk_ranges(&mut exec, "db\\1", "tb\r2", "id", 5, 4).unwrap();
    assert!(exec.queries.iter().any(|q| q.contains("_utf8mb4 X'64625c31'") && q.contains("_utf8mb4 X'74620d32'")));

    // Caller 5: split_cursor (next_split + read_split)
    exec.queries.clear();
    let spec_s = TableSpec::new(
        TableId::new("db", "t"),
        Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)])),
        vec!["k".into()],
    );
    let mut adapter = MysqlCatalogSplitAdapter::new(&mut exec, 1, 1);
    let (sp, cur1) = adapter.next_split(&spec_s, None, 10).unwrap().unwrap();
    let _ = adapter.next_split(&spec_s, Some(&cur1), 10).unwrap();
    let _ = adapter.read_split(&spec_s, &sp).unwrap();
    drop(adapter);
    assert!(exec.queries.iter().any(|q| q.contains("WHERE ((`k` > _utf8mb4 X'615c62'))")));
    assert!(exec.queries.iter().any(|q| q.contains("ORDER BY `k`") && q.contains("_utf8mb4 X'615c62'")));

    // Callers 2 & 3: sink + sink_cell (ledger key & special chars across Utf8/Utf8View/LargeUtf8)
    let mut sink_exec = RecordingMysqlExec { nbe: true, queries: Vec::new() };
    let mut sink = MysqlTransactionalSink::new(&mut sink_exec, TableId::new("ns\\1", "tb\\2"), vec!["k".into()]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("sv", DataType::Utf8View, true),
        Field::new("ls", DataType::LargeUtf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["p\\0", "plain'ok"])),
            Arc::new(StringViewArray::from(vec![Some("a\0b\nc\rd\x1a\\"), Some("clean")])),
            Arc::new(LargeStringArray::from(vec![Some("x\\y"), None])),
        ],
    ).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
    let tok = sink.prepare_epoch("ep1", 1).unwrap();
    sink.commit_epoch(&tok).unwrap();
    let joined = sink_exec.queries.join("\n");
    assert!(joined.contains("TABLE_SCHEMA = _utf8mb4 X'6e735c31'"), "sink ledger probe: {joined}");
    assert!(joined.contains("_utf8mb4 X'74625c323a3a657031'"), "sink ledger key: {joined}");
    assert!(joined.contains("_utf8mb4 X'705c30'"), "Utf8 cell: {joined}");
    assert!(joined.contains("_utf8mb4 X'6100620a630d641a5c'"), "Utf8View cell: {joined}");
    assert!(joined.contains("_utf8mb4 X'785c79'"), "LargeUtf8 cell: {joined}");
    assert!(joined.contains("'plain''ok', 'clean'"), "clean strings keep quoted form: {joined}");
}

#[test]
fn issue220_2_binary10_lsn_validation_and_left_pad() {
    let cur = MssqlCdcCursor::new("000102", "0x0a").unwrap();
    assert_eq!(cur.lsn_hex, "00000000000000000102");
    assert_eq!(cur.seqval_hex, "0000000000000000000a");
    for bad in ["", "0x", "123", "0x1", "zz", "0000000000000000000000"] {
        assert!(MssqlCdcCursor::new(bad, "00").is_err(), "expected error for '{bad}'");
        assert!(build_mssql_cdc_poll_sql("dbo_t", bad, "01").is_err());
        assert!(build_mssql_cdc_min_lsn_check_sql("dbo_t", bad).is_err());
    }
    let chk = build_mssql_cdc_min_lsn_check_sql("dbo_t", "000102").unwrap();
    assert!(chk.contains("0x00000000000000000102"));
    assert!(chk.contains("sys.fn_cdc_get_min_lsn(N'dbo_t')"));
    let poll = build_mssql_cdc_poll_sql("dbo_t", "000102", "000200").unwrap();
    assert!(poll.contains("0x00000000000000000102") && poll.contains("0x00000000000000000200"));
    let after = build_mssql_cdc_poll_sql_after("dbo_t", &cur, "000200").unwrap();
    assert!(after.contains("0x00000000000000000102") && after.contains("0x0000000000000000000a"));
}

enum ErrObjectsMode {
    GetObjectsErr,
    BatchIterErr,
}

struct ErrObjectsConn(ErrObjectsMode);

impl Optionable for ErrObjectsConn {
    type Option = OptionConnection;
    fn set_option(&mut self, _: Self::Option, _: OptionValue) -> AdbcResult<()> { Ok(()) }
    fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
}

struct DummyStmt;
impl Optionable for DummyStmt {
    type Option = OptionStatement;
    fn set_option(&mut self, _: Self::Option, _: OptionValue) -> AdbcResult<()> { Ok(()) }
    fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
}
impl Statement for DummyStmt {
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

impl Connection for ErrObjectsConn {
    type StatementType = DummyStmt;
    fn new_statement(&mut self) -> AdbcResult<Self::StatementType> { Ok(DummyStmt) }
    fn cancel(&mut self) -> AdbcResult<()> { Ok(()) }
    fn get_info(&self, _: Option<std::collections::HashSet<InfoCode>>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, ArrowError>>::new(), Arc::new(Schema::empty()))))
    }
    fn get_objects(&self, _: ObjectDepth, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: Option<Vec<&str>>, _: Option<&str>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        match self.0 {
            ErrObjectsMode::GetObjectsErr => Err(AdbcError::with_message_and_status("catalog boom", AdbcStatus::IO)),
            ErrObjectsMode::BatchIterErr => Ok(Box::new(RecordBatchIterator::new(
                vec![Err(ArrowError::IoError("mid-stream object error".into(), std::io::Error::other("io")))],
                Arc::new(Schema::empty()),
            ))),
        }
    }
    fn get_table_schema(&self, _: Option<&str>, _: Option<&str>, _: &str) -> AdbcResult<Schema> {
        Ok(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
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
fn issue220_6_adbc_inspect_table_propagates_get_objects_and_batch_errors() {
    let cfg = AdbcSessionConfig::in_process("mssql://host/db");
    let mut e1 = AdbcSessionExecutor::new(ErrObjectsConn(ErrObjectsMode::GetObjectsErr), AdbcSessionDialectKind::Mssql, cfg.clone()).unwrap();
    let err1 = e1.inspect_table(&SqlServerDialect::new(), &TableId::new("dbo", "t")).unwrap_err();
    assert!(err1.to_string().contains("catalog boom"), "got {err1}");

    let mut e2 = AdbcSessionExecutor::new(ErrObjectsConn(ErrObjectsMode::BatchIterErr), AdbcSessionDialectKind::Mssql, cfg).unwrap();
    let err2 = e2.inspect_table(&SqlServerDialect::new(), &TableId::new("dbo", "t")).unwrap_err();
    assert!(err2.to_string().contains("mid-stream object error"), "got {err2}");
}

#[derive(Default)]
struct CaptureStageExec {
    loaded: Vec<RecordBatch>,
}

impl AdbcDialectExecutor for CaptureStageExec {
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
    fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
    fn query_batches(&mut self, _: &str, _: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> { Ok(Vec::new()) }
    fn execute_sql(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
    fn bulk_load_stage(&mut self, _: &str, b: &RecordBatch) -> Result<u64, ConnectorError> {
        self.loaded.push(b.clone());
        Ok(b.num_rows() as u64)
    }
    fn begin_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
    fn commit_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
    fn rollback_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn issue220_7_adbc_sink_ci_pk_dedup_folds_case_across_utf8_variants() {
    let cases = [
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false), Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(StringArray::from(vec!["abc", "ABC", "def"])), Arc::new(Int64Array::from(vec![1, 2, 3]))],
        ).unwrap(),
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8View, false), Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(StringViewArray::from(vec!["abc", "ABC", "def"])), Arc::new(Int64Array::from(vec![1, 2, 3]))],
        ).unwrap(),
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::LargeUtf8, false), Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(LargeStringArray::from(vec!["abc", "ABC", "def"])), Arc::new(Int64Array::from(vec![1, 2, 3]))],
        ).unwrap(),
    ];
    for (i, batch) in cases.iter().enumerate() {
        let mut ms = AdbcDialectSink::new(SqlServerDialect::new(), CaptureStageExec::default(), TableId::new("dbo", "t"), vec!["k".into()]);
        ms.begin_epoch(&format!("ep_ms_{i}"), 1, WriteMode::Upsert).unwrap();
        let written = ms.write_op(SinkWriteOp::Upsert { batch, changed_cols_mask: None }).unwrap();
        assert_eq!(written, 2, "CI variant {i} must collapse 'abc' and 'ABC'");
        let loaded = &ms.executor().loaded[0];
        assert_eq!(loaded.column(1).as_any().downcast_ref::<Int64Array>().unwrap().values(), &[2, 3]);
        assert_eq!(loaded.schema().field(0).data_type(), batch.schema().field(0).data_type());
        let tok = ms.prepare_epoch(&format!("ep_ms_{i}"), 1).unwrap();
        ms.commit_epoch(&tok).unwrap();

        let mut ora = AdbcDialectSink::new(OracleDialect::new(), CaptureStageExec::default(), TableId::new("HR", "T"), vec!["k".into()]);
        ora.begin_epoch(&format!("ep_or_{i}"), 1, WriteMode::Upsert).unwrap();
        let written_ora = ora.write_op(SinkWriteOp::Upsert { batch, changed_cols_mask: None }).unwrap();
        assert_eq!(written_ora, 3, "CS variant {i} must preserve 'abc' and 'ABC'");
        let tok_o = ora.prepare_epoch(&format!("ep_or_{i}"), 1).unwrap();
        ora.commit_epoch(&tok_o).unwrap();
    }
}
