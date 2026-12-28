//! Round-2 Unit `R2-U3-rdbms-mongo` Comprehensive Regression Suite:
//! - `R2C-1 [P0]`: PG PK-change UPDATE unresolved TOAST fails closed BEFORE emitting `Delete(old_pk)`,
//!   and `OldTuple::Full` fails closed strictly instead of silently emitting NULL.
//! - `R2C-2 [P0]`: PG 3-level nested savepoint (`subxid`) ascending-order abort & DDL remap.
//! - `R2C-4`: MySQL `use_gtid = true` non-virgin file+pos resume falls back to `COM_BINLOG_DUMP`
//!   while virgin primary sends empty `COM_BINLOG_DUMP_GTID`.
//! - `R-P1-1`: MySQL two-phase `XA PREPARE` parks GTID until `XA COMMIT`/`ROLLBACK`, `XA START`
//!   emits `start_cur`, and `one_phase = true` commits GTID immediately.
//! - `R-P1-2`: MySQL 8.0 `TABLE_MAP_EVENT` optional metadata decodes lagging online DDL cleanly.
//! - `R-P1-4a`: PG `read_split` streams pinned exported snapshots & composite PKs via `COPY`.
//! - `R-P1-5`: MySQL `MysqlCatalogSplitAdapter` RAII `Drop`/error rollback + lazy pull streaming.
//! - `R-P1-6`: Oracle LogMiner `TRIM(RS_ID)`, MSSQL CDC `fn_cdc_get_min_lsn` + `(__$start_lsn, __$seqval)`,
//!   MSSQL `WITH (HOLDLOCK)` standard & partial `MERGE`, sargable `CONVERT(BINARY(8), @rv_*)`,
//!   and case-insensitive MSSQL ADBC catalog discovery.
//! - `R-P1-7`: MongoDB sidecar hard `MAX_STAGED_EPOCH_BYTES` cap + accurate decrement + `commit_epoch_atomic`.

#![forbid(unsafe_code)]

use std::io::{Cursor, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status as AdbcStatus};
use adbc_core::options::{ObjectDepth, OptionConnection, OptionStatement, OptionValue};
use adbc_core::{Connection, Optionable, Statement};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Int64Array, ListArray, RecordBatch, RecordBatchIterator,
    RecordBatchReader, StringArray, StringViewArray, StructArray, UInt32Array,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use deltaring_connector::{
    AdbcSessionConfig, CdcEvent, ConnectorError, DmlKind, MultiplexedCdcStream, NamespaceFilter,
    RdbmsDialect, RowKind, SidecarControlReq, SidecarControlResp, SidecarFrame, SidecarFrameReader,
    SidecarFrameWriter, SidecarWriteKind, SplitDesc, SplitEnumerator, SplitReader, TableId,
    TableSpec, WriteMode,
};
use deltaring_connectors::dialects::{
    build_mssql_cdc_poll_sql, build_mssql_cdc_poll_sql_after, AdbcDialectExecutor,
    AdbcSessionDialectKind, AdbcSessionExecutor, DialectSplitBounds, EnterpriseRdbmsDialect,
    MssqlCdcCursor, OracleDialect, OracleLogMinerCursor, SqlServerDialect,
};
use deltaring_connectors::mongodb::worker::{
    serve_mongo_sidecar_loop_with_max_staged_bytes, MAX_STAGED_EPOCH_BYTES,
};
use deltaring_connectors::mongodb::{
    InMemoryMongoBackend, MongoBulkOp, MongoChangeRecord, MongoCollectionBackend, MongoSchemaMode,
};
use deltaring_connectors::mysql::{
    MysqlBinlogCursor, MysqlBinlogDecoder, MysqlBinlogStream, MysqlCatalogSplitAdapter,
    MysqlClientConfig, MysqlError, MysqlQueryResult, MysqlSplitBound, MysqlSqlExecutor,
    MysqlWireClient,
};
use deltaring_connectors::postgres::{
    encode_pgoutput, encode_pgoutput_v2, encode_xlog_data, OldTuple, PgCatalogSplitAdapter,
    PgColumn, PgMultiplexedCdcStream, PgOutputMessage, PgQueryClient, PgRelation,
    PgReplicationClientConfig, PgSplitBound, TupleField, XLogData,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};

// ============================================================================
// Shared PG & MySQL Loopback Wire Helpers
// ============================================================================

fn write_pg_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
    let len = (body.len() + 4) as i32;
    s.write_all(&[tag]).unwrap();
    s.write_all(&len.to_be_bytes()).unwrap();
    s.write_all(body).unwrap();
    s.flush().unwrap();
}

fn read_pg_frame(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    if s.read_exact(&mut hdr).is_err() { return None; }
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    if !body.is_empty() && s.read_exact(&mut body).is_err() { return None; }
    Some((hdr[0], body))
}

fn accept_pg_conn(listener: &TcpListener) -> TcpStream {
    let (mut s, _) = listener.accept().unwrap();
    let mut len_buf = [0u8; 4];
    s.read_exact(&mut len_buf).unwrap();
    let slen = i32::from_be_bytes(len_buf) as usize;
    let mut body = vec![0u8; slen - 4];
    s.read_exact(&mut body).unwrap();
    write_pg_frame(&mut s, b'R', &0i32.to_be_bytes());
    write_pg_frame(&mut s, b'S', b"server_version\x0016.4\0");
    write_pg_frame(&mut s, b'Z', b"I");
    s
}

fn write_pg_rows(s: &mut TcpStream, cols: &[&str], rows: &[&[&str]]) {
    write_pg_rows_tx(s, cols, rows, b'I');
}

fn write_pg_rows_tx(s: &mut TcpStream, cols: &[&str], rows: &[&[&str]], tx_status: u8) {
    let mut td = Vec::new();
    td.extend_from_slice(&(cols.len() as i16).to_be_bytes());
    for c in cols {
        td.extend_from_slice(c.as_bytes());
        td.push(0);
        td.extend_from_slice(&0u32.to_be_bytes());
        td.extend_from_slice(&0i16.to_be_bytes());
        td.extend_from_slice(&25u32.to_be_bytes());
        td.extend_from_slice(&(-1i16).to_be_bytes());
        td.extend_from_slice(&(-1i32).to_be_bytes());
        td.extend_from_slice(&0i16.to_be_bytes());
    }
    write_pg_frame(s, b'T', &td);
    for row in rows {
        let mut dr = Vec::new();
        dr.extend_from_slice(&(row.len() as i16).to_be_bytes());
        for cell in *row {
            dr.extend_from_slice(&(cell.len() as i32).to_be_bytes());
            dr.extend_from_slice(cell.as_bytes());
        }
        write_pg_frame(s, b'D', &dr);
    }
    write_pg_frame(s, b'C', format!("SELECT {}\0", rows.len()).as_bytes());
    write_pg_frame(s, b'Z', &[tx_status]);
}

fn push_xlog(out: &mut Vec<u8>, lsn: u64, payload: &[u8]) {
    let xlog = encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn + 1, server_ts_us: 1000, payload });
    out.push(b'd');
    out.extend_from_slice(&((xlog.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&xlog);
}

fn spawn_pg_repl(wal: Vec<u8>) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let h = thread::spawn(move || {
        let mut s_repl = accept_pg_conn(&listener);
        let mut s_meta = accept_pg_conn(&listener);
        drop(listener);
        let mt = thread::spawn(move || {
            while let Some((b'Q', mut body)) = read_pg_frame(&mut s_meta) {
                if body.last() == Some(&0) { body.pop(); }
                let sql = String::from_utf8_lossy(&body);
                if sql.contains("FROM pg_replication_slots") {
                    write_pg_rows(&mut s_meta, &["lsn"], &[&["0/1"]]);
                } else {
                    write_pg_frame(&mut s_meta, b'C', b"SELECT 0\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                }
            }
        });
        if let Some((b'Q', _)) = read_pg_frame(&mut s_repl) {
            let mut resp = Vec::with_capacity(8 + wal.len());
            resp.push(b'W');
            resp.extend_from_slice(&7i32.to_be_bytes());
            resp.extend_from_slice(&[0, 0, 0]);
            resp.extend_from_slice(&wal);
            let _ = s_repl.write_all(&resp);
            let _ = s_repl.flush();
            let mut drain = [0u8; 64];
            while s_repl.read(&mut drain).unwrap_or(0) > 0 {}
        }
        let _ = mt.join();
    });
    (port, h)
}

fn write_my_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let n = payload.len();
    let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq];
    s.write_all(&hdr).unwrap();
    s.write_all(payload).unwrap();
    s.flush().unwrap();
}

fn read_my_pkt(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    if s.read_exact(&mut hdr).is_err() { return None; }
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut buf = vec![0u8; len];
    if len > 0 && s.read_exact(&mut buf).is_err() { return None; }
    Some((hdr[3], buf))
}

fn my_handshake(s: &mut TcpStream) {
    let mut hs = vec![10u8];
    hs.extend_from_slice(b"8.0.36-r2u3\0");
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
    write_my_pkt(s, 0, &hs);
    let (cseq, _) = read_my_pkt(s).unwrap();
    write_my_pkt(s, cseq.wrapping_add(1), &[0x00, 0, 0, 2, 0, 0, 0]);
    let _ = read_my_pkt(s).unwrap(); // startup SET NAMES
    write_my_pkt(s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
}

fn write_my_lenenc(out: &mut Vec<u8>, bytes: &[u8]) {
    let n = bytes.len();
    if n < 251 { out.push(n as u8); } else { out.push(0xFC); out.extend_from_slice(&(n as u16).to_le_bytes()); }
    out.extend_from_slice(bytes);
}

fn write_my_rs_hdr(s: &mut TcpStream, cols: &[&str]) -> u8 {
    let mut seq = 1u8;
    write_my_pkt(s, seq, &[cols.len() as u8]);
    seq = seq.wrapping_add(1);
    for c in cols {
        let mut cd = Vec::new();
        for p in [b"def".as_slice(), b"db", b"t", b"t", c.as_bytes(), c.as_bytes()] { write_my_lenenc(&mut cd, p); }
        cd.push(0x0C);
        cd.extend_from_slice(&[33, 0, 100, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
        write_my_pkt(s, seq, &cd);
        seq = seq.wrapping_add(1);
    }
    write_my_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
    seq.wrapping_add(1)
}

fn write_my_row(s: &mut TcpStream, seq: &mut u8, row: &[Option<&[u8]>]) {
    let mut rb = Vec::new();
    for cell in row {
        match cell { Some(b) => write_my_lenenc(&mut rb, b), None => rb.push(0xFB) }
    }
    write_my_pkt(s, *seq, &rb);
    *seq = seq.wrapping_add(1);
}

fn write_my_rows(s: &mut TcpStream, cols: &[&str], rows: &[&[Option<&[u8]>]]) {
    let mut seq = write_my_rs_hdr(s, cols);
    for row in rows { write_my_row(s, &mut seq, row); }
    write_my_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
}

fn make_binlog_ev(etype: u8, next_pos: u32, body: &[u8]) -> Vec<u8> {
    let total = (19 + body.len()) as u32;
    let mut p = Vec::with_capacity(total as usize);
    p.extend_from_slice(&1_700_000_000u32.to_le_bytes());
    p.push(etype);
    p.extend_from_slice(&1u32.to_le_bytes());
    p.extend_from_slice(&total.to_le_bytes());
    p.extend_from_slice(&next_pos.to_le_bytes());
    p.extend_from_slice(&0u16.to_le_bytes());
    p.extend_from_slice(body);
    p
}

fn make_query_body(sql: &str) -> Vec<u8> {
    let mut b = vec![0u8; 13];
    b.push(0);
    b.extend_from_slice(sql.as_bytes());
    b
}

// ============================================================================
// R2C-1 [P0]: PG PK-Change UPDATE TOAST Fail-Closed & Strict OldTuple::Full
// ============================================================================

#[test]
fn r2c_1_pg_pk_change_unresolved_toast_fails_closed_before_delete_and_old_full_strict() {
    let rel = PgRelation {
        rel_id: 501,
        namespace: "public".into(),
        name: "docs".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ],
    };
    let spec = TableSpec::new(TableId::new("public", "docs"), rel.to_arrow_schema().unwrap(), vec!["id".into()]);

    // Case 1: PK-change UPDATE (id 1 -> 2) with unresolved TOAST on cold cache MUST return Err BEFORE emitting Delete(1)!
    let mut wal1 = Vec::new();
    push_xlog(&mut wal1, 10, &encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 1 }));
    push_xlog(&mut wal1, 11, &encode_pgoutput(&PgOutputMessage::Relation(rel.clone())));
    push_xlog(&mut wal1, 12, &encode_pgoutput(&PgOutputMessage::Update {
        rel_id: 501,
        old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"1"), TupleField::Null])),
        new_tuple: vec![TupleField::Text(b"2"), TupleField::UnchangedToast],
    }));
    let (p1, h1) = spawn_pg_repl(wal1);
    let mut s1 = PgMultiplexedCdcStream::connect(
        &PgReplicationClientConfig::new("127.0.0.1", p1, "pg", "db"),
        "slot", "pub", false, 1, std::slice::from_ref(&spec), None, Duration::from_millis(20),
    ).unwrap();
    let mut saw_delete = false;
    let mut err1 = None;
    for _ in 0..16 {
        match s1.next_event() {
            Ok(Some(CdcEvent::Data { batch, .. })) => {
                if batch.row_kinds.as_ref().is_some_and(|ks| ks.contains(&(RowKind::Delete as u8))) {
                    saw_delete = true;
                }
            }
            Ok(Some(_)) => {}
            Ok(None) => thread::sleep(Duration::from_millis(5)),
            Err(e) => { err1 = Some(e); break; }
        }
    }
    assert!(!saw_delete, "PK-change UPDATE with unresolved TOAST MUST NOT emit Delete(old_pk)");
    let e1 = err1.expect("PK-change UPDATE with unresolved TOAST must fail closed");
    assert!(e1.to_string().contains("unchanged TOAST"), "got {e1}");
    drop(s1);
    h1.join().unwrap();

    // Case 2: OldTuple::Full with unresolved TOAST in BOTH Update and Delete MUST fail closed (never emit NULL)!
    for is_delete in [false, true] {
        let mut wal = Vec::new();
        push_xlog(&mut wal, 10, &encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 2 }));
        push_xlog(&mut wal, 11, &encode_pgoutput(&PgOutputMessage::Relation(rel.clone())));
        if is_delete {
            push_xlog(&mut wal, 12, &encode_pgoutput(&PgOutputMessage::Delete {
                rel_id: 501,
                old_tuple: OldTuple::Full(vec![TupleField::Text(b"9"), TupleField::UnchangedToast]),
            }));
        } else {
            push_xlog(&mut wal, 12, &encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 501,
                old_tuple: Some(OldTuple::Full(vec![TupleField::Text(b"9"), TupleField::UnchangedToast])),
                new_tuple: vec![TupleField::Text(b"9"), TupleField::Text(b"new_body")],
            }));
        }
        let (p, h) = spawn_pg_repl(wal);
        let mut st = PgMultiplexedCdcStream::connect(
            &PgReplicationClientConfig::new("127.0.0.1", p, "pg", "db"),
            "slot", "pub", false, 1, std::slice::from_ref(&spec), None, Duration::from_millis(20),
        ).unwrap();
        let mut err = None;
        for _ in 0..16 {
            match st.next_event() {
                Ok(Some(CdcEvent::Data { .. })) => panic!("OldTuple::Full unresolved TOAST must not emit Data (is_delete={is_delete})"),
                Ok(Some(_)) => {}
                Ok(None) => thread::sleep(Duration::from_millis(5)),
                Err(e) => { err = Some(e); break; }
            }
        }
        assert!(err.expect("must fail closed").to_string().contains("unchanged TOAST"));
        drop(st);
        h.join().unwrap();
    }
}

// ============================================================================
// R2C-2 [P0]: PG 3-Level Nested Savepoint Ascending-Order Abort via pgoutput v2
// ============================================================================

#[test]
fn r2c_2_pg_3_level_nested_savepoint_ascending_abort_serves_exact_outer_toast() {
    let rel = PgRelation {
        rel_id: 502,
        namespace: "public".into(),
        name: "sp_docs".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "title".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ],
    };
    let spec = TableSpec::new(TableId::new("public", "sp_docs"), rel.to_arrow_schema().unwrap(), vec!["id".into()]);
    let v0 = "V0_MAIN_TX_TOAST_".repeat(16);
    let v1 = "V1_SP1_SURVIVING_".repeat(16);
    let v2 = "V2_SP2_ABORTED___".repeat(16);
    let v3 = "V3_SP3_ABORTED___".repeat(16);

    let mut wal = Vec::new();
    push_xlog(&mut wal, 1, &encode_pgoutput_v2(&PgOutputMessage::StreamStart { xid: 900, first_segment: true }, None));
    push_xlog(&mut wal, 2, &encode_pgoutput_v2(&PgOutputMessage::Relation(rel), Some(900)));
    push_xlog(&mut wal, 3, &encode_pgoutput_v2(&PgOutputMessage::Insert {
        rel_id: 502, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"t0"), TupleField::Text(v0.as_bytes())],
    }, Some(900)));
    push_xlog(&mut wal, 4, &encode_pgoutput_v2(&PgOutputMessage::Update {
        rel_id: 502, old_tuple: None, new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"t1"), TupleField::Text(v1.as_bytes())],
    }, Some(901)));
    push_xlog(&mut wal, 5, &encode_pgoutput_v2(&PgOutputMessage::Update {
        rel_id: 502, old_tuple: None, new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"t2"), TupleField::Text(v2.as_bytes())],
    }, Some(902)));
    push_xlog(&mut wal, 6, &encode_pgoutput_v2(&PgOutputMessage::Update {
        rel_id: 502, old_tuple: None, new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"t3"), TupleField::Text(v3.as_bytes())],
    }, Some(903)));
    push_xlog(&mut wal, 7, &encode_pgoutput_v2(&PgOutputMessage::StreamStop, None));
    // PostgreSQL DecodeAbort emits subxact aborts in ascending order: 902 BEFORE 903!
    push_xlog(&mut wal, 8, &encode_pgoutput_v2(&PgOutputMessage::StreamAbort { xid: 900, subxid: 902 }, None));
    push_xlog(&mut wal, 9, &encode_pgoutput_v2(&PgOutputMessage::StreamAbort { xid: 900, subxid: 903 }, None));
    // Subsequent UPDATE with UnchangedToast MUST resolve V1 (NEVER aborted V2!)
    push_xlog(&mut wal, 10, &encode_pgoutput_v2(&PgOutputMessage::StreamStart { xid: 900, first_segment: false }, None));
    push_xlog(&mut wal, 11, &encode_pgoutput_v2(&PgOutputMessage::Update {
        rel_id: 502, old_tuple: None, new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"final_title"), TupleField::UnchangedToast],
    }, Some(901)));
    push_xlog(&mut wal, 12, &encode_pgoutput_v2(&PgOutputMessage::StreamStop, None));
    push_xlog(&mut wal, 13, &encode_pgoutput_v2(&PgOutputMessage::StreamCommit {
        flags: 0, xid: 900, commit_lsn: 13, end_lsn: 14, commit_ts_us: 1000,
    }, None));

    let (p, h) = spawn_pg_repl(wal);
    let mut st = PgMultiplexedCdcStream::connect(
        &PgReplicationClientConfig::new("127.0.0.1", p, "pg", "db"),
        "slot", "pub", false, 1, &[spec], None, Duration::from_millis(20),
    ).unwrap();
    let mut final_body = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        match st.next_event().unwrap() {
            Some(CdcEvent::Data { batch, .. }) => {
                let titles = batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let bodies = batch.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..titles.len() {
                    if titles.value(r) == "final_title" {
                        final_body = Some(bodies.value(r).to_string());
                    }
                }
            }
            Some(CdcEvent::Commit { .. }) => break,
            Some(_) => {}
            None => thread::sleep(Duration::from_millis(5)),
        }
    }
    assert_eq!(final_body.as_deref(), Some(v1.as_str()), "ascending subxid abort(902, 903) must restore V1, never V2");
    drop(st);
    h.join().unwrap();
}

// ============================================================================
// R2C-4: MySQL Non-Virgin File+Pos Resume Guard vs Virgin Primary GTID Dump
// ============================================================================

#[test]
fn r2c_4_mysql_non_virgin_file_pos_resume_uses_com_binlog_dump_while_virgin_uses_gtid() {
    for (server_gtid_exec, expected_cmd) in [
        ("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-50", 0x12u8),
        ("", 0x1Eu8),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen_cmd = Arc::new(Mutex::new(None::<(u8, Vec<u8>)>));
        let sc = Arc::clone(&seen_cmd);
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            my_handshake(&mut s);
            while let Some((_seq, pkt)) = read_my_pkt(&mut s) {
                match pkt[0] {
                    0x03 => {
                        let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                        if sql == "SELECT @@sql_mode" {
                            write_my_rows(&mut s, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
                        } else if sql.contains("@@gtid_mode") {
                            write_my_rows(&mut s, &["m"], &[&[Some(b"ON")]]);
                        } else if sql.contains("@@global.gtid_executed") {
                            write_my_rows(&mut s, &["g"], &[&[Some(server_gtid_exec.as_bytes())]]);
                        } else if sql.contains("@@global.binlog_checksum") {
                            write_my_rows(&mut s, &["c"], &[&[Some(b"NONE")]]);
                        } else {
                            write_my_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                        }
                    }
                    cmd @ (0x12 | 0x1E) => {
                        *sc.lock().unwrap() = Some((cmd, pkt.clone()));
                        let mut xid_pkt = vec![0x00];
                        xid_pkt.extend_from_slice(&make_binlog_ev(16, 1300, &77u64.to_le_bytes()));
                        write_my_pkt(&mut s, 1, &xid_pkt);
                        let mut drain = [0u8; 1];
                        let _ = s.read(&mut drain);
                        break;
                    }
                    _ => break,
                }
            }
        });
        let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "root", None)).unwrap();
        let init = MysqlBinlogCursor { file: "mysql-bin.000005".into(), pos: 1234, gtid: None };
        let mut stream = MysqlBinlogStream::new(client, 99, init)
            .with_edge_options(Vec::new(), true, Vec::new(), 0, Duration::from_millis(20));
        assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { xid: 77, .. })));
        let (cmd, pkt) = seen_cmd.lock().unwrap().clone().expect("dump command");
        assert_eq!(cmd, expected_cmd, "server_gtid_exec='{server_gtid_exec}'");
        if expected_cmd == 0x12 {
            assert_eq!(u32::from_le_bytes(pkt[1..5].try_into().unwrap()), 1234);
            assert_eq!(&pkt[11..], b"mysql-bin.000005");
        }
        drop(stream);
        srv.join().unwrap();
    }
}

// ============================================================================
// R-P1-1: MySQL XA PREPARE Parks GTID Until XA COMMIT/ROLLBACK + One-Phase + start_cur
// ============================================================================

#[test]
fn r_p1_1_mysql_xa_prepare_parks_gtid_emits_start_cur_and_one_phase_commits_immediately() {
    let mk_gtid = |gno: u64| -> Vec<u8> {
        let mut b = vec![0u8; 25];
        b[1..17].copy_from_slice(&[0x11u8; 16]);
        b[17..25].copy_from_slice(&gno.to_le_bytes());
        b
    };
    let mk_xa_prep = |one_phase: bool, gtrid: &[u8]| -> Vec<u8> {
        let mut b = vec![u8::from(one_phase)];
        b.extend_from_slice(&1u32.to_le_bytes());
        b.extend_from_slice(&(gtrid.len() as u32).to_le_bytes());
        b.extend_from_slice(&0u32.to_le_bytes());
        b.extend_from_slice(gtrid);
        b
    };

    let init = MysqlBinlogCursor { file: "bin.000001".into(), pos: 100, gtid: None };
    let mut dec = MysqlBinlogDecoder::new(init);
    assert!(dec.decode_event(&make_binlog_ev(35, 100, &0u64.to_le_bytes())).unwrap().is_none());

    // 1) Two-phase XA 'x1' (GTID gno=1 on PREPARE, gno=2 on COMMIT)
    assert!(dec.decode_event(&make_binlog_ev(33, 120, &mk_gtid(1))).unwrap().is_none());
    let beg = dec.decode_event(&make_binlog_ev(2, 140, &make_query_body("XA START 'x1'"))).unwrap().unwrap();
    let CdcEvent::Begin { xid: x1, cursor: beg_cur, .. } = beg else { panic!("expected Begin"); };
    assert_eq!(MysqlBinlogCursor::from_opaque(&beg_cur).unwrap().pos, 100, "XA START must emit pre-XA start_cur");
    assert!(dec.decode_event(&make_binlog_ev(2, 160, &make_query_body("XA END 'x1'"))).unwrap().is_none());
    assert!(dec.decode_event(&make_binlog_ev(38, 180, &mk_xa_prep(false, b"x1"))).unwrap().is_none());
    assert!(dec.executed_mysql_gtids().is_empty(), "two-phase XA PREPARE MUST NOT commit prepare GTID");

    // XA COMMIT merges BOTH parked prepare GTID (1) and commit GTID (2)!
    assert!(dec.decode_event(&make_binlog_ev(33, 200, &mk_gtid(2))).unwrap().is_none());
    let com = dec.decode_event(&make_binlog_ev(2, 220, &make_query_body("XA COMMIT 'x1'"))).unwrap().unwrap();
    assert!(matches!(com, CdcEvent::Commit { xid, .. } if xid == x1));
    assert_eq!(dec.executed_mysql_gtids().to_text(), "11111111-1111-1111-1111-111111111111:1-2");

    // 2) Two-phase XA 'x2' rolled back via SQL XA PREPARE + XA ROLLBACK
    assert!(dec.decode_event(&make_binlog_ev(33, 240, &mk_gtid(3))).unwrap().is_none());
    let _ = dec.decode_event(&make_binlog_ev(2, 260, &make_query_body("XA START 'x2'"))).unwrap().unwrap();
    let _ = dec.decode_event(&make_binlog_ev(2, 280, &make_query_body("XA END 'x2'"))).unwrap();
    let _ = dec.decode_event(&make_binlog_ev(2, 300, &make_query_body("XA PREPARE 'x2'"))).unwrap();
    assert_eq!(dec.executed_mysql_gtids().to_text(), "11111111-1111-1111-1111-111111111111:1-2");
    assert!(dec.decode_event(&make_binlog_ev(33, 320, &mk_gtid(4))).unwrap().is_none());
    let ab = dec.decode_event(&make_binlog_ev(2, 340, &make_query_body("XA ROLLBACK 'x2'"))).unwrap().unwrap();
    assert!(matches!(ab, CdcEvent::Abort { .. }));
    assert_eq!(dec.executed_mysql_gtids().to_text(), "11111111-1111-1111-1111-111111111111:1-4");

    // 3) One-phase XA 'x3' commits GTID (5) immediately on XA_PREPARE_LOG_EVENT(one_phase=true)
    assert!(dec.decode_event(&make_binlog_ev(33, 360, &mk_gtid(5))).unwrap().is_none());
    let _ = dec.decode_event(&make_binlog_ev(2, 380, &make_query_body("XA START 'x3'"))).unwrap().unwrap();
    let _ = dec.decode_event(&make_binlog_ev(2, 400, &make_query_body("XA END 'x3'"))).unwrap();
    let com1p = dec.decode_event(&make_binlog_ev(38, 420, &mk_xa_prep(true, b"x3"))).unwrap().unwrap();
    assert!(matches!(com1p, CdcEvent::Commit { .. }));
    assert_eq!(dec.executed_mysql_gtids().to_text(), "11111111-1111-1111-1111-111111111111:1-5");
}

// ============================================================================
// R-P1-2: MySQL 8.0 TABLE_MAP_EVENT Optional Metadata Handles Lagging Online DDL
// ============================================================================

#[test]
fn r_p1_2_mysql8_table_map_optional_metadata_decodes_lagging_online_ddl() {
    // Live registered schema is ALREADY post-DDL (4 cols, id widened to BIGINT, extra col added)!
    let live_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("raw_bin", DataType::BinaryView, true),
        Field::new("status", DataType::Utf8View, true),
        Field::new("added_later", DataType::Utf8View, true),
    ]));
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor::default());
    dec.register_table_schema(TableId::new("shop", "orders"), live_schema);

    // Historical pre-DDL TABLE_MAP_EVENT (3 cols: id INT UNSIGNED, raw_bin VARBINARY, status ENUM('open','paid'))
    // with full MySQL 8.0 optional metadata TLVs!
    let mut tm = Vec::new();
    tm.extend_from_slice(&55u64.to_le_bytes()[..6]);
    tm.extend_from_slice(&0u16.to_le_bytes());
    tm.push(4); tm.extend_from_slice(b"shop\0");
    tm.push(6); tm.extend_from_slice(b"orders\0");
    tm.push(3); // ncols = 3 (mismatches live 4-col schema!)
    tm.extend_from_slice(&[3, 15, 254]); // LONG(3), VARCHAR(15), STRING/ENUM(254)
    tm.push(4); // meta_len = 2 (varchar) + 2 (enum)
    tm.extend_from_slice(&255u16.to_le_bytes());
    tm.extend_from_slice(&[247, 1]); // ENUM pack=1
    tm.push(0x06); // null_bitmap: col0 NOT NULL, col1/2 nullable
    // TLV 1: SIGNEDNESS -> 1 numeric col (id) is UNSIGNED (MSB 0x80)
    tm.extend_from_slice(&[1, 1, 0x80]);
    // TLV 2: DEFAULT_CHARSET -> collation 63 (binary) for char/blob col `raw_bin`
    tm.extend_from_slice(&[2, 1, 63]);
    // TLV 4: COLUMN_NAME -> ["id", "raw_bin", "status"]
    let mut col_names = Vec::new();
    for nm in ["id", "raw_bin", "status"] { col_names.push(nm.len() as u8); col_names.extend_from_slice(nm.as_bytes()); }
    tm.push(4); tm.push(col_names.len() as u8); tm.extend_from_slice(&col_names);
    // TLV 6: ENUM_STR_VALUE -> ["open", "paid"]
    let enum_val = [2u8, 4, b'o', b'p', b'e', b'n', 4, b'p', b'a', b'i', b'd'];
    tm.push(6); tm.push(enum_val.len() as u8); tm.extend_from_slice(&enum_val);
    // TLV 8: SIMPLE_PRIMARY_KEY -> [0]
    tm.extend_from_slice(&[8, 1, 0]);

    let _ = dec.decode_event_ext(&make_binlog_ev(19, 100, &tm)).unwrap();

    // WRITE_ROWS_EVENT_V2 with historical 3-col layout (id = 3_000_000_000 u32, raw_bin = 0xDEADBEEF, status = 2 -> "paid")
    let mut wr = Vec::new();
    wr.extend_from_slice(&55u64.to_le_bytes()[..6]);
    wr.extend_from_slice(&0u16.to_le_bytes());
    wr.extend_from_slice(&2u16.to_le_bytes());
    wr.push(3);
    wr.push(0x07);
    wr.push(0x00);
    wr.extend_from_slice(&3_000_000_000u32.to_le_bytes());
    wr.push(4); wr.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
    wr.push(2);

    let CdcEvent::Data { batch, .. } = dec.decode_event(&make_binlog_ev(30, 150, &wr)).unwrap().unwrap() else {
        panic!("lagging DDL WRITE_ROWS must decode cleanly via TABLE_MAP metadata");
    };
    let rb = &batch.batch.payload;
    assert_eq!(rb.num_columns(), 3);
    assert_eq!(rb.schema().field(0).name(), "id");
    assert_eq!(rb.column(0).as_any().downcast_ref::<UInt32Array>().unwrap().value(0), 3_000_000_000);
    assert_eq!(rb.column(1).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), &[0xDE, 0xAD, 0xBE, 0xEF]);
    assert_eq!(rb.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "paid");
}

// ============================================================================
// R-P1-4a: PG read_split Streams Pinned Exported Snapshots & Composite PKs via COPY
// ============================================================================

#[test]
fn r_p1_4a_pg_read_split_streams_pinned_snapshot_and_composite_pk_via_copy() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let sql_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let log_srv = Arc::clone(&sql_log);
    let srv = thread::spawn(move || {
        let mut s = accept_pg_conn(&listener);
        let _ = read_pg_frame(&mut s).unwrap(); // Startup SET
        write_pg_frame(&mut s, b'C', b"SET\0");
        write_pg_frame(&mut s, b'Z', b"I");

        // 1) Pin exported snapshot -> BEGIN + SET TRANSACTION SNAPSHOT
        for _ in 0..2 {
            let (_, mut q) = read_pg_frame(&mut s).unwrap();
            if q.last() == Some(&0) { q.pop(); }
            log_srv.lock().unwrap().push(String::from_utf8_lossy(&q).into_owned());
            write_pg_frame(&mut s, b'C', b"OK\0");
            write_pg_frame(&mut s, b'Z', b"T");
        }
        // 2) discover_database_tables_with_options issues 3 queries: pg_class, pg_attribute, pg_index
        let (_, _) = read_pg_frame(&mut s).unwrap();
        write_pg_rows_tx(&mut s, &["oid", "nspname", "relname", "relkind", "relreplident"], &[&["20001", "public", "comp", "r", "d"]], b'T');
        let (_, _) = read_pg_frame(&mut s).unwrap();
        write_pg_rows_tx(&mut s, &["oid", "attname", "atttypid", "atttypmod"], &[&["20001", "k1", "20", "-1"], &["20001", "k2", "20", "-1"]], b'T');
        let (_, _) = read_pg_frame(&mut s).unwrap();
        write_pg_rows_tx(&mut s, &["oid", "attname"], &[&["20001", "k1"], &["20001", "k2"]], b'T');

        // 3) read_split -> MUST stream via COPY inside open pinned tx (NO inner BEGIN/COMMIT/LIMIT/OFFSET!)
        let (_, mut q) = read_pg_frame(&mut s).unwrap();
        if q.last() == Some(&0) { q.pop(); }
        let copy_sql = String::from_utf8_lossy(&q).into_owned();
        log_srv.lock().unwrap().push(copy_sql.clone());
        assert!(copy_sql.starts_with("COPY (SELECT \"k1\", \"k2\" FROM \"public\".\"comp\" WHERE (\"k1\", \"k2\") >"), "got {copy_sql}");
        assert!(!copy_sql.contains("LIMIT") && !copy_sql.contains("OFFSET"), "must not use LIMIT/OFFSET: {copy_sql}");
        // Binary COPY signature + 1 tuple (k1=7, k2=9) + trailer (-1)
        let mut bin = b"PGCOPY\n\xff\r\n\0".to_vec();
        bin.extend_from_slice(&0i32.to_be_bytes());
        bin.extend_from_slice(&0i32.to_be_bytes());
        bin.extend_from_slice(&2i16.to_be_bytes());
        bin.extend_from_slice(&8i32.to_be_bytes());
        bin.extend_from_slice(&7i64.to_be_bytes());
        bin.extend_from_slice(&8i32.to_be_bytes());
        bin.extend_from_slice(&9i64.to_be_bytes());
        bin.extend_from_slice(&(-1i16).to_be_bytes());
        write_pg_frame(&mut s, b'H', &[1, 0, 2, 0, 1, 0, 1]);
        write_pg_frame(&mut s, b'd', &bin);
        write_pg_frame(&mut s, b'c', &[]);
        write_pg_frame(&mut s, b'C', b"COPY 1\0");
        write_pg_frame(&mut s, b'Z', b"T");

        // 4) Drop closes pinned tx with ROLLBACK;
        let (_, mut q_rb) = read_pg_frame(&mut s).unwrap();
        if q_rb.last() == Some(&0) { q_rb.pop(); }
        log_srv.lock().unwrap().push(String::from_utf8_lossy(&q_rb).into_owned());
        write_pg_frame(&mut s, b'C', b"ROLLBACK\0");
        write_pg_frame(&mut s, b'Z', b"I");
        let _ = read_pg_frame(&mut s);
    });

    let mut client = PgQueryClient::connect(&PgReplicationClientConfig::new("127.0.0.1", port, "pg", "db")).unwrap();
    {
        let mut adapter = PgCatalogSplitAdapter::new(&mut client, 1, false);
        adapter.pin_exported_snapshot("00000001-00000001-1").unwrap();
        let spec = TableSpec::new(
            TableId::new("public", "comp"),
            Arc::new(Schema::new(vec![
                Field::new("k1", DataType::Int64, false),
                Field::new("k2", DataType::Int64, false),
            ])),
            vec!["k1".into(), "k2".into()],
        );
        let split = SplitDesc {
            split_id: 1,
            payload: serde_json::to_vec(&PgSplitBound {
                lower_excl: Some(vec!["0".into(), "0".into()]),
                upper_incl: Some(vec!["10".into(), "10".into()]),
                ..Default::default()
            }).unwrap(),
        };
        let bs: Vec<DeltaBatch> = adapter.read_split(&spec, &split).unwrap().collect::<Result<_, _>>().unwrap();
        assert_eq!(bs.len(), 1);
        assert_eq!(bs[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 7);
        assert_eq!(bs[0].payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 9);
    }
    client.close().unwrap();
    srv.join().unwrap();
    let log = sql_log.lock().unwrap();
    assert_eq!(log.iter().filter(|q| q.starts_with("BEGIN")).count(), 1, "must NOT emit inner BEGIN: {log:?}");
    assert_eq!(log.iter().filter(|q| q.starts_with("COMMIT")).count(), 0, "must NOT emit inner COMMIT: {log:?}");
    assert!(log.iter().any(|q| q == "ROLLBACK;"));
}

// ============================================================================
// R-P1-5: MySQL RAII Snapshot Cleanup + Lazy Pull-Based Streaming read_split
// ============================================================================

#[test]
fn r_p1_5_mysql_adapter_streams_lazily_and_rolls_back_snapshot_on_drop_and_error() {
    // 1) True lazy streaming via MysqlWireClient::query_rows_iter + RAII Drop ROLLBACK!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    let saw_rollback = Arc::new(Mutex::new(false));
    let rb_srv = Arc::clone(&saw_rollback);

    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        my_handshake(&mut s);
        while let Some((_seq, pkt)) = read_my_pkt(&mut s) {
            if pkt[0] != 0x03 { break; }
            let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
            if sql == "SELECT @@sql_mode" {
                let mut seq = write_my_rs_hdr(&mut s, &["@@sql_mode"]);
                write_my_row(&mut s, &mut seq, &[Some(b"STRICT_TRANS_TABLES")]);
                write_my_pkt(&mut s, seq, &[0xFE, 0, 0, 2, 0]);
            } else if sql == "ROLLBACK" {
                *rb_srv.lock().unwrap() = true;
                write_my_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                break;
            } else if sql.starts_with("SELECT `id` FROM `shop`.`items`") {
                // Send 2 rows immediately, then block on gate_rx BEFORE sending remaining 2 rows!
                let mut seq = write_my_rs_hdr(&mut s, &["id"]);
                write_my_row(&mut s, &mut seq, &[Some(b"1")]);
                write_my_row(&mut s, &mut seq, &[Some(b"2")]);
                gate_rx.recv().unwrap();
                write_my_row(&mut s, &mut seq, &[Some(b"3")]);
                write_my_row(&mut s, &mut seq, &[Some(b"4")]);
                write_my_pkt(&mut s, seq, &[0xFE, 0, 0, 2, 0]);
            } else {
                write_my_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
            }
        }
    });

    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "root", None)).unwrap();
    let spec = TableSpec::new(
        TableId::new("shop", "items"),
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec!["id".into()],
    );
    let split = SplitDesc {
        split_id: 1,
        payload: serde_json::to_vec(&MysqlSplitBound { lower_excl: None, upper_incl: None, keyless_limit_offset: None }).unwrap(),
    };
    {
        let mut adapter = MysqlCatalogSplitAdapter::new(client, 1, 1)
            .with_consistent_snapshot(true)
            .with_batch_rows(2);
        let mut iter = adapter.read_split(&spec, &split).unwrap();
        // First 2-row batch MUST yield BEFORE gate_tx releases rows 3 & 4!
        let b1 = iter.next().unwrap().unwrap();
        assert_eq!(b1.num_rows(), 2, "must stream batch 1 lazily before remaining rows arrive");
        gate_tx.send(()).unwrap();
        let b2 = iter.next().unwrap().unwrap();
        assert_eq!(b2.num_rows(), 2);
        assert!(iter.next().is_none());
        drop(iter);
        assert!(adapter.is_consistent_snapshot_open());
        // Drop adapter while snapshot tx is still open -> MUST emit ROLLBACK!
    }
    srv.join().unwrap();
    assert!(*saw_rollback.lock().unwrap(), "Drop on MysqlCatalogSplitAdapter MUST roll back open snapshot tx");

    // 2) Terminal error in next_split rolls back open consistent snapshot immediately
    struct FailingNextSplitExec { sqls: Vec<String> }
    impl MysqlSqlExecutor for FailingNextSplitExec {
        fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
            self.sqls.push(sql.to_string());
            if sql.contains("SELECT `id`") {
                return Err(MysqlError::Protocol("simulated split error".into()));
            }
            Ok(MysqlQueryResult::default())
        }
        fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> {
            self.sqls.push(sql.to_string());
            Ok(0)
        }
    }
    let mut mock = FailingNextSplitExec { sqls: Vec::new() };
    {
        let mut ad = MysqlCatalogSplitAdapter::new(&mut mock, 1, 1).with_consistent_snapshot(true);
        let str_spec = TableSpec::new(
            TableId::new("shop", "items"),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8View, false)])),
            vec!["id".into()],
        );
        assert!(ad.next_split(&str_spec, None, 10).is_err());
        assert!(!ad.is_consistent_snapshot_open(), "error in next_split must roll back snapshot tx");
    }
    assert!(mock.sqls.iter().any(|s| s == "ROLLBACK"), "expected ROLLBACK after error: {:?}", mock.sqls);
}

// ============================================================================
// R-P1-6: Oracle LogMiner, MSSQL CDC/MERGE/rowversion, and MSSQL ADBC Case-Insensitivity
// ============================================================================

#[test]
fn r_p1_6_oracle_and_mssql_dialect_and_adbc_fixes() {
    // 1) Oracle LogMiner trims RS_ID and uses TRIM(RS_ID) in WHERE / ORDER BY
    let lm = OracleLogMinerCursor::new(42, "  0x0001.0002.0003   ", 9).unwrap();
    assert_eq!(lm.rs_id, "0x0001.0002.0003");
    let lm_sql = lm.build_logminer_poll_sql(&[TableId::new("FIN", "ORDERS")], 50).unwrap();
    assert!(lm_sql.contains("TRIM(RS_ID) > '0x0001.0002.0003'"), "got {lm_sql}");
    assert!(lm_sql.contains("ORDER BY SCN, TRIM(RS_ID), SSN"), "got {lm_sql}");

    // 2) MSSQL 3-arg build_mssql_cdc_poll_sql clamps fn_cdc_get_min_lsn; composite after tie-breaks (__$start_lsn, __$seqval)
    let cdc_basic = build_mssql_cdc_poll_sql("dbo_orders", "00000001000000010001", "00000002000000010001").unwrap();
    assert!(cdc_basic.contains("sys.fn_cdc_get_min_lsn(N'dbo_orders')"), "got {cdc_basic}");
    assert!(cdc_basic.contains("fn_cdc_get_all_changes_dbo_orders"), "got {cdc_basic}");

    let cur = MssqlCdcCursor::new("00000027000001e80003", "00000027000001e80002").unwrap();
    let cdc_after = build_mssql_cdc_poll_sql_after("dbo_orders", &cur, "00000027000001e800ff").unwrap();
    assert_eq!(cdc_after, cur.build_poll_sql("dbo_orders", "00000027000001e800ff").unwrap());
    assert!(cdc_after.contains("sys.fn_cdc_get_min_lsn(N'dbo_orders')"));
    assert!(
        cdc_after.contains("(__$start_lsn > 0x00000027000001e80003 OR (__$start_lsn = 0x00000027000001e80003 AND __$seqval > 0x00000027000001e80002))"),
        "got {cdc_after}"
    );

    // 3) MSSQL WITH (HOLDLOCK) on BOTH standard and partial MERGE; Oracle omits HOLDLOCK
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]));
    let ms_spec = TableSpec::new(TableId::new("dbo", "orders"), Arc::clone(&schema), vec!["id".into()]);
    let ms = SqlServerDialect::new().with_rowversion_column("rv");
    let ms_std = ms.build_dml_sql(&ms_spec, DmlKind::UpsertByPk).unwrap();
    let ms_part = ms.render_partial_upsert_sql(&ms_spec.id, &schema, &ms_spec.pk_columns).unwrap();
    assert!(ms_std.contains("MERGE INTO [dbo].[orders] WITH (HOLDLOCK) t USING #stage s"), "got {ms_std}");
    assert!(ms_part.contains("MERGE INTO [dbo].[orders] WITH (HOLDLOCK) t USING #stage s"), "got {ms_part}");

    let ora = OracleDialect::new();
    let ora_spec = TableSpec::new(TableId::new("FIN", "ORDERS"), Arc::clone(&schema), vec!["id".into()]);
    assert!(!ora.build_dml_sql(&ora_spec, DmlKind::UpsertByPk).unwrap().contains("HOLDLOCK"));
    assert!(!ora.render_partial_upsert_sql(&ora_spec.id, &schema, &ora_spec.pk_columns).unwrap().contains("HOLDLOCK"));

    // 4) MSSQL rowversion: sargable CONVERT(BINARY(8), @rv_*) AND requires BOTH low & high
    let both_bounds = SplitDesc {
        split_id: 1,
        payload: serde_json::to_vec(&DialectSplitBounds {
            rowversion_column: Some("rv".into()),
            rowversion_low: Some(10),
            rowversion_high: Some(20),
            ..Default::default()
        }).unwrap(),
    };
    let q_both = ms.build_read_split_query(&ms_spec, &both_bounds).unwrap();
    assert!(q_both.contains("[rv] > CONVERT(BINARY(8), @rv_low) AND [rv] <= CONVERT(BINARY(8), @rv_high)"), "got {q_both}");
    assert!(!q_both.contains("CONVERT(BIGINT"), "must be sargable: {q_both}");

    let half_bounds = SplitDesc {
        split_id: 2,
        payload: serde_json::to_vec(&DialectSplitBounds {
            rowversion_column: Some("rv".into()),
            rowversion_low: Some(10),
            rowversion_high: None,
            ..Default::default()
        }).unwrap(),
    };
    let q_half = ms.build_read_split_query(&ms_spec, &half_bounds).unwrap();
    assert!(!q_half.contains("@rv_low") && !q_half.contains("@rv_high"), "half-open rv bounds must not emit unbound params: {q_half}");

    // 5) Case-insensitive ADBC get_objects matching on MSSQL vs case-sensitive on Oracle
    struct ObjectsMockConn { catalog_batch: RecordBatch, table_schema: Schema }
    struct ObjectsMockStmt;
    impl Optionable for ObjectsMockStmt {
        type Option = OptionStatement;
        fn set_option(&mut self, _: Self::Option, _: OptionValue) -> AdbcResult<()> { Ok(()) }
        fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    }
    impl Statement for ObjectsMockStmt {
        fn bind(&mut self, _: RecordBatch) -> AdbcResult<()> { Ok(()) }
        fn bind_stream(&mut self, _: Box<dyn RecordBatchReader + Send>) -> AdbcResult<()> { Ok(()) }
        fn prepare(&mut self) -> AdbcResult<()> { Ok(()) }
        fn set_sql_query(&mut self, _: impl AsRef<str>) -> AdbcResult<()> { Ok(()) }
        fn set_substrait_plan(&mut self, _: impl AsRef<[u8]>) -> AdbcResult<()> { Ok(()) }
        fn execute_schema(&mut self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
        fn execute_partitions(&mut self) -> AdbcResult<adbc_core::PartitionedResult> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_parameter_schema(&self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
        fn execute_update(&mut self) -> AdbcResult<Option<i64>> { Ok(Some(0)) }
        fn execute(&mut self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
    }
    impl Optionable for ObjectsMockConn {
        type Option = OptionConnection;
        fn set_option(&mut self, _: Self::Option, _: OptionValue) -> AdbcResult<()> { Ok(()) }
        fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    }
    impl Connection for ObjectsMockConn {
        type StatementType = ObjectsMockStmt;
        fn new_statement(&mut self) -> AdbcResult<Self::StatementType> { Ok(ObjectsMockStmt) }
        fn cancel(&mut self) -> AdbcResult<()> { Ok(()) }
        fn get_info(&self, _: Option<std::collections::HashSet<adbc_core::options::InfoCode>>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_objects(&self, _: ObjectDepth, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: Option<Vec<&str>>, _: Option<&str>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(vec![Ok(self.catalog_batch.clone())], self.catalog_batch.schema())))
        }
        fn get_table_schema(&self, _: Option<&str>, _: Option<&str>, _: &str) -> AdbcResult<Schema> { Ok(self.table_schema.clone()) }
        fn get_table_types(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_statistic_names(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_statistics(&self, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: bool) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn commit(&mut self) -> AdbcResult<()> { Ok(()) }
        fn rollback(&mut self) -> AdbcResult<()> { Ok(()) }
        fn read_partition(&self, _: impl AsRef<[u8]>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
    }

    // Build ADBC get_objects batch reporting uppercase "DBO"."ORDERS" with PRIMARY KEY ["id"]
    let cn_arr = ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::from_lengths([1]),
        Arc::new(StringArray::from(vec!["id"])),
        None,
    );
    let cstr_fields = Fields::from(vec![
        Field::new("constraint_type", DataType::Utf8, true),
        Field::new("constraint_column_names", cn_arr.data_type().clone(), true),
    ]);
    let cstr_struct = StructArray::new(cstr_fields.clone(), vec![Arc::new(StringArray::from(vec!["PRIMARY KEY"])) as ArrayRef, Arc::new(cn_arr)], None);
    let cstr_list = ListArray::new(Arc::new(Field::new("item", DataType::Struct(cstr_fields), true)), OffsetBuffer::from_lengths([1]), Arc::new(cstr_struct), None);
    let tbl_fields = Fields::from(vec![
        Field::new("table_name", DataType::Utf8, true),
        Field::new("table_constraints", cstr_list.data_type().clone(), true),
    ]);
    let tbl_struct = StructArray::new(tbl_fields.clone(), vec![Arc::new(StringArray::from(vec!["ORDERS"])) as ArrayRef, Arc::new(cstr_list)], None);
    let tbl_list = ListArray::new(Arc::new(Field::new("item", DataType::Struct(tbl_fields), true)), OffsetBuffer::from_lengths([1]), Arc::new(tbl_struct), None);
    let sch_fields = Fields::from(vec![
        Field::new("db_schema_name", DataType::Utf8, true),
        Field::new("db_schema_tables", tbl_list.data_type().clone(), true),
    ]);
    let sch_struct = StructArray::new(sch_fields.clone(), vec![Arc::new(StringArray::from(vec!["DBO"])) as ArrayRef, Arc::new(tbl_list)], None);
    let sch_list = ListArray::new(Arc::new(Field::new("item", DataType::Struct(sch_fields), true)), OffsetBuffer::from_lengths([1]), Arc::new(sch_struct), None);
    let cat_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, true),
            Field::new("catalog_db_schemas", sch_list.data_type().clone(), true),
        ])),
        vec![Arc::new(StringArray::from(vec![""])), Arc::new(sch_list)],
    ).unwrap();

    let mut ms_adbc = AdbcSessionExecutor::new(
        ObjectsMockConn { catalog_batch: cat_rb.clone(), table_schema: (*schema).clone() },
        AdbcSessionDialectKind::Mssql,
        AdbcSessionConfig::in_process("mssql://host/db"),
    ).unwrap();
    let inspected_ms = ms_adbc.inspect_table(&ms, &TableId::new("dbo", "orders")).unwrap().unwrap();
    assert_eq!(inspected_ms.pk_columns, vec!["id".to_string()], "MSSQL must match DBO.ORDERS case-insensitively");
    let listed_ms = ms_adbc.list_tables(&NamespaceFilter { catalog: None, namespaces: Some(vec!["dbo".into()]) }).unwrap();
    assert_eq!(listed_ms.len(), 1);

    let mut ora_adbc = AdbcSessionExecutor::new(
        ObjectsMockConn { catalog_batch: cat_rb, table_schema: (*schema).clone() },
        AdbcSessionDialectKind::Oracle,
        AdbcSessionConfig::in_process("oracle://host/db"),
    ).unwrap();
    let inspected_ora = ora_adbc.inspect_table(&ora, &TableId::new("dbo", "orders")).unwrap().unwrap();
    assert!(inspected_ora.pk_columns.is_empty(), "Oracle must stay case-sensitive");
}

// ============================================================================
// R-P1-7: MongoDB Hard Staging Byte Cap + Decrements + Atomic Commit Hook
// ============================================================================

#[test]
fn r_p1_7_mongo_worker_enforces_staging_byte_cap_decrements_and_calls_atomic_commit() {
    assert_eq!(MAX_STAGED_EPOCH_BYTES, 64 * 1024 * 1024);

    struct AtomicTrackingBackend {
        inner: InMemoryMongoBackend,
        atomic_commits: usize,
    }
    impl MongoCollectionBackend for AtomicTrackingBackend {
        fn schema_mode(&self) -> MongoSchemaMode { self.inner.schema_mode() }
        fn full_document_update_lookup(&self) -> bool { self.inner.full_document_update_lookup() }
        fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> { self.inner.list_collections() }
        fn sample_docs(&mut self, c: &TableId, l: usize) -> Result<Vec<String>, ConnectorError> { self.inner.sample_docs(c, l) }
        fn next_id_bound(&mut self, c: &TableId, a: Option<&str>, t: usize) -> Result<(Option<String>, bool), ConnectorError> { self.inner.next_id_bound(c, a, t) }
        fn scan_id_range(&mut self, c: &TableId, l: Option<&str>, u: Option<&str>) -> Result<Vec<String>, ConnectorError> { self.inner.scan_id_range(c, l, u) }
        fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { self.inner.latest_resume_token() }
        fn seek_after_resume_token(&mut self, t: u64) -> Result<(), ConnectorError> { self.inner.seek_after_resume_token(t) }
        fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> { self.inner.next_change() }
        fn ack_resume_token(&mut self, t: u64) -> Result<(), ConnectorError> { self.inner.ack_resume_token(t) }
        fn truncate_collection(&mut self, c: &TableId) -> Result<(), ConnectorError> { self.inner.truncate_collection(c) }
        fn execute_bulk_write(&mut self, c: &TableId, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> { self.inner.execute_bulk_write(c, ops) }
        fn is_epoch_committed(&mut self, db: &str, lbl: &str) -> Result<bool, ConnectorError> { self.inner.is_epoch_committed(db, lbl) }
        fn record_epoch_committed(&mut self, db: &str, lbl: &str) -> Result<(), ConnectorError> { self.inner.record_epoch_committed(db, lbl) }
        fn commit_epoch_atomic(&mut self, c: &TableId, db: &str, scoped: &str, ops: &[MongoBulkOp]) -> Result<u64, ConnectorError> {
            self.atomic_commits += 1;
            let n = self.inner.execute_bulk_write(c, ops)?;
            self.inner.record_epoch_committed(db, scoped)?;
            Ok(n)
        }
    }

    let mut be = AtomicTrackingBackend {
        inner: InMemoryMongoBackend::new(MongoSchemaMode::default(), true),
        atomic_commits: 0,
    };
    let coll = TableId::new("shop", "docs");
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("payload", DataType::Utf8View, false),
    ]));
    let mk_qb = |id: &str, len: usize| {
        let s = "X".repeat(len);
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(StringViewArray::from(vec![id])),
            Arc::new(StringViewArray::from(vec![s.as_str()])),
        ]).unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1), rb, None, None).unwrap()
    };

    let mut req_buf = Vec::new();
    let mut fw = SidecarFrameWriter::new(&mut req_buf);
    let push = |fw: &mut SidecarFrameWriter<&mut Vec<u8>>, r: SidecarControlReq| {
        fw.write_control(&serde_json::to_vec(&r).unwrap()).unwrap();
    };

    // Cap = 1024 B:
    // 1) Epoch 1 stages 600B -> OK -> PrepareEpoch (stays counted in prepared_epochs!)
    push(&mut fw, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ep1".into(), epoch_id: 1, mode: WriteMode::Upsert });
    push(&mut fw, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw.write_batch(&mk_qb("d1", 600)).unwrap();
    push(&mut fw, SidecarControlReq::PrepareEpoch { table: coll.clone(), txn_label: "ep1".into(), epoch_id: 1 });

    // 2) Epoch 2 attempts to stage another 600B while ep1 is still prepared -> MUST fail with MAX_STAGED_EPOCH_BYTES!
    push(&mut fw, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ep2".into(), epoch_id: 2, mode: WriteMode::Upsert });
    push(&mut fw, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw.write_batch(&mk_qb("d2", 600)).unwrap();
    // Abort ep2, then Abort ep1 -> frees 100% of staged bytes!
    push(&mut fw, SidecarControlReq::AbortByLabel { table: coll.clone(), txn_label: "ep2".into(), token: None });
    push(&mut fw, SidecarControlReq::AbortByLabel { table: coll.clone(), txn_label: "ep1".into(), token: None });

    // 3) Epoch 3 stages 600B -> succeeds (proving Abort decremented!), Prepare + Commit -> invokes commit_epoch_atomic + frees bytes!
    push(&mut fw, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ep3".into(), epoch_id: 3, mode: WriteMode::Upsert });
    push(&mut fw, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw.write_batch(&mk_qb("d3", 600)).unwrap();
    push(&mut fw, SidecarControlReq::PrepareEpoch { table: coll.clone(), txn_label: "ep3".into(), epoch_id: 3 });

    let mut resp_buf = Vec::new();
    serve_mongo_sidecar_loop_with_max_staged_bytes(&mut be, Cursor::new(req_buf), &mut resp_buf, 1024).unwrap();
    let mut fr = SidecarFrameReader::new(Cursor::new(resp_buf));
    let mut resps = Vec::new();
    while let Some(SidecarFrame::Control(b)) = fr.read_frame().unwrap() {
        resps.push(serde_json::from_slice::<SidecarControlResp>(&b).unwrap());
    }
    assert!(matches!(resps[1], SidecarControlResp::RowsWritten(1)));
    assert!(matches!(resps[2], SidecarControlResp::Prepared(_)));
    match &resps[4] {
        SidecarControlResp::Error { message } => assert!(message.contains("MAX_STAGED_EPOCH_BYTES"), "got {message}"),
        other => panic!("expected MAX_STAGED_EPOCH_BYTES error, got {other:?}"),
    }
    assert!(matches!(resps[8], SidecarControlResp::RowsWritten(1)), "after AbortByLabel decrement, ep3 must fit");
    let SidecarControlResp::Prepared(tok3) = resps[9].clone() else { panic!("expected Prepared token for ep3"); };

    // Now test CommitEpoch + post-commit byte decrement in one session!
    let mut req2 = Vec::new();
    let mut fw2 = SidecarFrameWriter::new(&mut req2);
    let push2 = |fw: &mut SidecarFrameWriter<&mut Vec<u8>>, r: SidecarControlReq| {
        fw.write_control(&serde_json::to_vec(&r).unwrap()).unwrap();
    };
    push2(&mut fw2, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ep3".into(), epoch_id: 3, mode: WriteMode::Upsert });
    push2(&mut fw2, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw2.write_batch(&mk_qb("d3", 600)).unwrap();
    push2(&mut fw2, SidecarControlReq::PrepareEpoch { table: coll.clone(), txn_label: "ep3".into(), epoch_id: 3 });
    push2(&mut fw2, SidecarControlReq::CommitEpoch { table: coll.clone(), token: tok3 });
    // After commit decrements staged bytes, ep4 (600B) MUST fit cleanly under 1024B cap!
    push2(&mut fw2, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ep4".into(), epoch_id: 4, mode: WriteMode::Upsert });
    push2(&mut fw2, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw2.write_batch(&mk_qb("d4", 600)).unwrap();
    // BeginEpoch overwrite on active ep4 frees its 600B so ep5 (600B) fits too!
    push2(&mut fw2, SidecarControlReq::BeginEpoch { table: coll.clone(), txn_label: "ep5".into(), epoch_id: 5, mode: WriteMode::Upsert });
    push2(&mut fw2, SidecarControlReq::WriteOp { table: coll.clone(), kind: SidecarWriteKind::Upsert, row_kinds: None, changed_cols_mask: None, partition: None });
    fw2.write_batch(&mk_qb("d5", 600)).unwrap();

    let mut resp2 = Vec::new();
    serve_mongo_sidecar_loop_with_max_staged_bytes(&mut be, Cursor::new(req2), &mut resp2, 1024).unwrap();
    let mut fr2 = SidecarFrameReader::new(Cursor::new(resp2));
    let mut r2 = Vec::new();
    while let Some(SidecarFrame::Control(b)) = fr2.read_frame().unwrap() {
        r2.push(serde_json::from_slice::<SidecarControlResp>(&b).unwrap());
    }
    assert!(matches!(r2[3], SidecarControlResp::Committed { physical_rows_written: 1, skipped_duplicate: false, .. }));
    assert!(matches!(r2[5], SidecarControlResp::RowsWritten(1)), "post-commit decrement must allow ep4");
    assert!(matches!(r2[7], SidecarControlResp::RowsWritten(1)), "BeginEpoch overwrite decrement must allow ep5");
    assert_eq!(be.atomic_commits, 1, "CommitEpoch must route through commit_epoch_atomic");
}

// ============================================================================
// R3C-P0-1: MySQL Non-Virgin Mid-File Fallback Never Poisons GTID Baseline
// ============================================================================

#[test]
fn r3c_p0_1_mysql_non_virgin_mid_file_fallback_never_poisons_gtid_until_previous_gtids() {
    use deltaring_connectors::mysql::MysqlGtidSet;

    let uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
    let sid: [u8; 16] = [
        0x3e, 0x11, 0xfa, 0x47, 0x71, 0xca, 0x11, 0xe1, 0x9e, 0x33, 0xc8, 0x0a, 0xa9, 0x42, 0x95,
        0x62,
    ];
    let mk_gtid = move |gno: u64| -> Vec<u8> {
        let mut b = vec![0u8; 25];
        b[1..17].copy_from_slice(&sid);
        b[17..25].copy_from_slice(&gno.to_le_bytes());
        b
    };
    let wrap_ok = |ev: Vec<u8>| -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + ev.len());
        out.push(0x00);
        out.extend_from_slice(&ev);
        out
    };

    // (1) Live MysqlBinlogStream mid-file resume on non-virgin server + failover reconnect + rotation
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen_dumps: Arc<Mutex<Vec<(u8, u32, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let dumps_srv = Arc::clone(&seen_dumps);
    let prev_51_wire = MysqlGtidSet::parse(&format!("{uuid}:1-51")).unwrap().encode_wire_sid_block();

    let srv = thread::spawn(move || {
        // Conn 1: non-virgin mid-file fallback -> sends GTID(51) + BEGIN + XID(1400), then drops TCP
        let (mut s1, _) = listener.accept().unwrap();
        my_handshake(&mut s1);
        while let Some((_seq, pkt)) = read_my_pkt(&mut s1) {
            match pkt[0] {
                0x03 => {
                    let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                    if sql == "SELECT @@sql_mode" {
                        write_my_rows(&mut s1, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
                    } else if sql.contains("@@gtid_mode") {
                        write_my_rows(&mut s1, &["m"], &[&[Some(b"ON")]]);
                    } else if sql.contains("@@global.gtid_executed") {
                        write_my_rows(&mut s1, &["g"], &[&[Some(format!("{uuid}:1-50").as_bytes())]]);
                    } else if sql.contains("@@global.binlog_checksum") {
                        write_my_rows(&mut s1, &["c"], &[&[Some(b"NONE")]]);
                    } else {
                        write_my_pkt(&mut s1, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                    }
                }
                cmd @ (0x12 | 0x1E) => {
                    let pos = if cmd == 0x12 { u32::from_le_bytes(pkt[1..5].try_into().unwrap()) } else { 0 };
                    let file = if cmd == 0x12 { String::from_utf8_lossy(&pkt[11..]).into_owned() } else { String::new() };
                    dumps_srv.lock().unwrap().push((cmd, pos, file));
                    write_my_pkt(&mut s1, 1, &wrap_ok(make_binlog_ev(33, 1300, &mk_gtid(51))));
                    write_my_pkt(&mut s1, 2, &wrap_ok(make_binlog_ev(2, 1350, &make_query_body("BEGIN"))));
                    write_my_pkt(&mut s1, 3, &wrap_ok(make_binlog_ev(16, 1400, &51u64.to_le_bytes())));
                    drop(s1);
                    break;
                }
                _ => break,
            }
        }

        // Conn 2 (failover reconnect) + sibling metadata connection opened by attempt_failover_reconnect
        let (mut s2, _) = listener.accept().unwrap();
        let dumps_c2 = Arc::clone(&dumps_srv);
        let h_main = thread::spawn(move || {
            my_handshake(&mut s2);
            while let Some((_seq, pkt)) = read_my_pkt(&mut s2) {
                match pkt[0] {
                    0x03 => {
                        let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                        if sql == "SELECT @@sql_mode" {
                            write_my_rows(&mut s2, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
                        } else if sql.contains("@@gtid_mode") {
                            write_my_rows(&mut s2, &["m"], &[&[Some(b"ON")]]);
                        } else if sql.contains("@@global.gtid_executed") {
                            write_my_rows(&mut s2, &["g"], &[&[Some(format!("{uuid}:1-51").as_bytes())]]);
                        } else if sql.contains("@@global.binlog_checksum") {
                            write_my_rows(&mut s2, &["c"], &[&[Some(b"NONE")]]);
                        } else {
                            write_my_pkt(&mut s2, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                        }
                    }
                    cmd @ (0x12 | 0x1E) => {
                        let pos = if cmd == 0x12 { u32::from_le_bytes(pkt[1..5].try_into().unwrap()) } else { 0 };
                        let file = if cmd == 0x12 { String::from_utf8_lossy(&pkt[11..]).into_owned() } else { String::new() };
                        dumps_c2.lock().unwrap().push((cmd, pos, file));
                        let mut rot = 4u64.to_le_bytes().to_vec();
                        rot.extend_from_slice(b"mysql-bin.000006");
                        write_my_pkt(&mut s2, 1, &wrap_ok(make_binlog_ev(4, 4, &rot)));
                        write_my_pkt(&mut s2, 2, &wrap_ok(make_binlog_ev(35, 100, &prev_51_wire)));
                        write_my_pkt(&mut s2, 3, &wrap_ok(make_binlog_ev(33, 140, &mk_gtid(52))));
                        write_my_pkt(&mut s2, 4, &wrap_ok(make_binlog_ev(2, 170, &make_query_body("BEGIN"))));
                        write_my_pkt(&mut s2, 5, &wrap_ok(make_binlog_ev(16, 200, &52u64.to_le_bytes())));
                        let mut drain = [0u8; 1];
                        let _ = s2.read(&mut drain);
                        break;
                    }
                    _ => break,
                }
            }
        });
        if let Ok((mut s_sib, _)) = listener.accept() {
            my_handshake(&mut s_sib);
            while let Some((_seq, pkt)) = read_my_pkt(&mut s_sib) {
                if pkt.first() == Some(&0x03) && &pkt[1..] == b"SELECT @@sql_mode" {
                    write_my_rows(&mut s_sib, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
                } else if pkt.first() == Some(&0x03) {
                    write_my_pkt(&mut s_sib, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                } else {
                    break;
                }
            }
        }
        h_main.join().unwrap();
    });

    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "root", None)).unwrap();
    let init = MysqlBinlogCursor { file: "mysql-bin.000005".into(), pos: 1234, gtid: None };
    let mut stream = MysqlBinlogStream::new(client, 199, init).with_edge_options(
        vec![format!("127.0.0.1:{port}")],
        true,
        Vec::new(),
        1,
        Duration::from_millis(20),
    );
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { xid: 1, .. })));
    assert_eq!(stream.cursor().gtid, None, "non-virgin mid-file commit uuid:51 MUST NOT poison cursor.gtid");
    assert!(stream.decoder().executed_mysql_gtids().is_empty());
    assert_eq!(stream.cursor().file, "mysql-bin.000005");
    assert_eq!(stream.cursor().pos, 1400);

    // Next poll hits Conn 1 EOF/drop -> failover reconnect stays on file+pos (0x12 at 1400),
    // then receives ROTATE + PREVIOUS_GTIDS(1-51) + GTID(52) + BEGIN + COMMIT!
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
    assert_eq!(stream.cursor().file, "mysql-bin.000006");
    assert_eq!(stream.cursor().pos, 200);
    assert_eq!(
        stream.cursor().gtid.as_deref(),
        Some(format!("{uuid}:1-52").as_str()),
        "PREVIOUS_GTIDS_EVENT establishes baseline so subsequent uuid:52 advances cursor.gtid cleanly"
    );
    drop(stream);
    srv.join().unwrap();
    let dumps = seen_dumps.lock().unwrap().clone();
    assert_eq!(dumps.len(), 2);
    assert_eq!(dumps[0], (0x12, 1234, "mysql-bin.000005".to_string()));
    assert_eq!(dumps[1], (0x12, 1400, "mysql-bin.000005".to_string()), "reconnect MUST remain file+pos, never poisoned GTID dump");

    // (2) Direct decoder check: XA PREPARE/COMMIT/ROLLBACK & one-phase XA all respect baseline gating
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor {
        file: "mysql-bin.000005".into(),
        pos: 1234,
        gtid: None,
    });
    assert!(dec.decode_event(&make_binlog_ev(33, 1250, &mk_gtid(51))).unwrap().is_none());
    let _ = dec.decode_event(&make_binlog_ev(2, 1260, &make_query_body("XA START 'g1'"))).unwrap();
    let _ = dec.decode_event(&make_binlog_ev(2, 1270, &make_query_body("XA END 'g1'"))).unwrap();
    let _ = dec.decode_event(&make_binlog_ev(2, 1280, &make_query_body("XA PREPARE 'g1'"))).unwrap();
    assert!(dec.decode_event(&make_binlog_ev(33, 1290, &mk_gtid(52))).unwrap().is_none());
    let _ = dec.decode_event(&make_binlog_ev(2, 1300, &make_query_body("XA COMMIT 'g1'"))).unwrap();
    assert!(dec.executed_mysql_gtids().is_empty(), "unknown baseline must suppress XA GTID merges");
    assert_eq!(dec.cursor.gtid, None);
    let prev_52 = MysqlGtidSet::parse(&format!("{uuid}:1-52")).unwrap().encode_wire_sid_block();
    assert!(dec.decode_event(&make_binlog_ev(35, 1310, &prev_52)).unwrap().is_none());
    assert_eq!(dec.cursor.gtid.as_deref(), Some(format!("{uuid}:1-52").as_str()));
    assert!(dec.decode_event(&make_binlog_ev(33, 1320, &mk_gtid(53))).unwrap().is_none());
    let _ = dec.decode_event(&make_binlog_ev(16, 1340, &53u64.to_le_bytes())).unwrap();
    assert_eq!(dec.cursor.gtid.as_deref(), Some(format!("{uuid}:1-53").as_str()));
}
