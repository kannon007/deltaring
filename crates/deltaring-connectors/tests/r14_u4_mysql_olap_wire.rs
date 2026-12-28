//! Round-1 Unit `U4-mysql-olap-wire` Regression & Live Wire Protocol Tests:
//! - `R-P0-3`: MySQL `TIMESTAMP2` zero-value (`0000-00-00 00:00:00`) DLQ parity (fsp=0, 3, 6).
//! - `R-P0-4`: MySQL fresh-start & virgin-primary `COM_BINLOG_DUMP_GTID` + failover reconnect.
//! - `R-P0-6`: MySQL bounded byte-0 idle poll timeout + full `io_timeout` restoration on body.
//! - `C-P0-5`: StarRocks/Doris `OlapTableSink` 2PC `pre_commit` failure reset & FE2 idempotency.
//! - `C-P0-6`: `OlapParallelSource` lazy `MysqlRowStreamIter` streaming & mode-sticky `OlapSplitCursor`.
//! - `C-P0-7`: OLAP `DESCRIBE ALL` / `SHOW CREATE` key-model reflection, StarRocks vs Doris
//!   `DATETIME` reflection, and StarRocks binary `jsonpaths` + `unhex()` Stream Load with `__op`.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, Int64Array, LargeBinaryArray, RecordBatch,
    StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    CdcEvent, ChangelogBatch, ConnectorError, MultiplexedCdcStream, RowKind, SinkSchemaAdmin,
    SinkWriteOp, SplitEnumerator, SplitReader, TableId, TableSpec, TransactionalTableSink,
    WriteMode, ORDERED_OP_COLUMN,
};
use deltaring_connectors::mysql::{
    decode_mysql_text_rows, MysqlBinlogCursor, MysqlBinlogDecoder, MysqlBinlogStream,
    MysqlClientConfig, MysqlWireClient,
};
use deltaring_connectors::olap::{
    parse_olap_describe_table_with_meta, parse_olap_sql_type_for_dialect, HttpStarRocksConfig,
    HttpStarRocksTransport, MysqlOlapDdlExecutor, NoopOlapDdlExecutor, OlapDdlExecutor,
    OlapDescribeRow, OlapDialect, OlapKeyModel, OlapParallelSource, OlapSplitCursor,
    OlapTableSink, StarRocks2PcCommitter, StarRocksTxnState,
};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope};

// ================================================================================================
// Shared MySQL Wire & HTTP Test Harness Helpers
// ================================================================================================

fn write_mysql_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let n = payload.len();
    let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq];
    s.write_all(&hdr).unwrap();
    s.write_all(payload).unwrap();
    s.flush().unwrap();
}

fn read_mysql_pkt(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 4];
    if s.read_exact(&mut hdr).is_err() {
        return None;
    }
    let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
    let mut buf = vec![0u8; len];
    if len > 0 && s.read_exact(&mut buf).is_err() {
        return None;
    }
    Some((hdr[3], buf))
}

fn mysql_handshake(s: &mut TcpStream, version: &str) {
    let mut hs = vec![10u8];
    hs.extend_from_slice(version.as_bytes());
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
    write_mysql_pkt(s, 0, &hs);
    let (cseq, _) = read_mysql_pkt(s).unwrap();
    write_mysql_pkt(s, cseq.wrapping_add(1), &[0x00, 0, 0, 2, 0, 0, 0]);
    // Startup SET NAMES / session setup + SELECT @@sql_mode probe
    let _ = read_mysql_pkt(s).unwrap();
    write_mysql_pkt(s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
    if let Some((_, pkt)) = read_mysql_pkt(s) {
        if pkt.first() == Some(&0x03) && &pkt[1..] == b"SELECT @@sql_mode" {
            write_mysql_rows(s, &["@@sql_mode"], &[&[Some(b"STRICT_TRANS_TABLES")]]);
        }
    }
}

fn write_lenenc(out: &mut Vec<u8>, bytes: &[u8]) {
    let n = bytes.len();
    if n < 251 {
        out.push(n as u8);
    } else if n < 65_536 {
        out.push(0xFC);
        out.extend_from_slice(&(n as u16).to_le_bytes());
    } else {
        out.push(0xFD);
        out.extend_from_slice(&(n as u32).to_le_bytes()[..3]);
    }
    out.extend_from_slice(bytes);
}

fn write_mysql_resultset_header(s: &mut TcpStream, cols: &[&str]) -> u8 {
    let mut seq = 1u8;
    write_mysql_pkt(s, seq, &[cols.len() as u8]);
    seq = seq.wrapping_add(1);
    for c in cols {
        let mut cd = Vec::new();
        for part in [b"def".as_slice(), b"db", b"t", b"t", c.as_bytes(), c.as_bytes()] {
            write_lenenc(&mut cd, part);
        }
        cd.push(0x0C);
        cd.extend_from_slice(&[33, 0, 100, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
        write_mysql_pkt(s, seq, &cd);
        seq = seq.wrapping_add(1);
    }
    write_mysql_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
    seq.wrapping_add(1)
}

fn write_mysql_row(s: &mut TcpStream, seq: &mut u8, row: &[Option<&[u8]>]) {
    let mut rb = Vec::new();
    for cell in row {
        match cell {
            Some(b) => write_lenenc(&mut rb, b),
            None => rb.push(0xFB),
        }
    }
    write_mysql_pkt(s, *seq, &rb);
    *seq = seq.wrapping_add(1);
}

fn write_mysql_rows(s: &mut TcpStream, cols: &[&str], rows: &[&[Option<&[u8]>]]) {
    let mut seq = write_mysql_resultset_header(s, cols);
    for row in rows {
        write_mysql_row(s, &mut seq, row);
    }
    write_mysql_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
}

fn write_mysql_err(s: &mut TcpStream, seq: u8, code: u16, msg: &str) {
    let mut p = vec![0xFF];
    p.extend_from_slice(&code.to_le_bytes());
    p.push(b'#');
    p.extend_from_slice(b"42000");
    p.extend_from_slice(msg.as_bytes());
    write_mysql_pkt(s, seq, &p);
}

fn wrap_binlog_ev(etype: u8, next_pos: u32, body: &[u8]) -> Vec<u8> {
    let total = (19 + body.len()) as u32;
    let mut p = vec![0x00];
    p.extend_from_slice(&1_700_000_000u32.to_le_bytes());
    p.push(etype);
    p.extend_from_slice(&1u32.to_le_bytes());
    p.extend_from_slice(&total.to_le_bytes());
    p.extend_from_slice(&next_pos.to_le_bytes());
    p.extend_from_slice(&0u16.to_le_bytes());
    p.extend_from_slice(body);
    p
}

fn read_http_req(s: &mut TcpStream) -> (String, HashMap<String, String>, Vec<u8>) {
    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    let hdr_end;
    loop {
        let n = s.read(&mut tmp).unwrap();
        assert!(n > 0, "unexpected HTTP EOF");
        raw.extend_from_slice(&tmp[..n]);
        if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            hdr_end = p + 4;
            break;
        }
    }
    let head = String::from_utf8_lossy(&raw[..hdr_end - 4]);
    let mut lines = head.lines();
    let path = lines.next().unwrap().split_whitespace().nth(1).unwrap().to_string();
    let mut hdrs = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            hdrs.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let clen = hdrs.get("content-length").and_then(|v| v.parse::<usize>().ok()).unwrap_or(0);
    let mut body = raw[hdr_end..].to_vec();
    while body.len() < clen {
        let n = s.read(&mut tmp).unwrap();
        if n == 0 { break; }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(clen);
    (path, hdrs, body)
}

fn write_http_resp(s: &mut TcpStream, status: u16, body: &str) {
    let reason = if status == 200 { "OK" } else { "Error" };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(resp.as_bytes()).unwrap();
    s.flush().unwrap();
}

// ================================================================================================
// R-P0-3: MySQL `TIMESTAMP2` Zero-Value (fsp=0, 3, 6) DLQ Parity with Snapshot Text Path
// ================================================================================================

#[test]
fn r_p0_3_mysql_timestamp2_zero_values_fsp_0_3_6_route_to_dlq_matching_snapshot() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts0", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), true),
        Field::new("ts3", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), true),
        Field::new("ts6", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), true),
        Field::new("ts_txt", DataType::Utf8View, true),
    ]));

    // Build TABLE_MAP_EVENT (19): col0=LONGLONG(8), col1..4=TIMESTAMP2(17) with fsp=[0, 3, 6, 3]
    let mut tmap = Vec::new();
    tmap.extend_from_slice(&42u64.to_le_bytes()[..6]);
    tmap.extend_from_slice(&0u16.to_le_bytes());
    tmap.push(2); tmap.extend_from_slice(b"db\0");
    tmap.push(3); tmap.extend_from_slice(b"ts2\0");
    tmap.push(5); // ncols
    tmap.extend_from_slice(&[8, 17, 17, 17, 17]);
    tmap.push(4); // meta_len = 4 bytes (one fsp byte per TIMESTAMP2 col)
    tmap.extend_from_slice(&[0, 3, 6, 3]);
    tmap.push(0x1E); // nullability bitmap

    // Build WRITE_ROWS_EVENT_V2 (30) with 4 rows:
    //   Row 0: valid non-zero timestamps (sec=1_700_000_000)
    //   Row 1: zero TIMESTAMP2(0) -> DLQ ParseError (never 1970-01-01!)
    //   Row 2: zero TIMESTAMP2(3) -> DLQ ParseError
    //   Row 3: zero TIMESTAMP2(6) -> DLQ ParseError (and ts_txt also zero -> "0000-00-00 00:00:00.000")
    let mut wrows = Vec::new();
    wrows.extend_from_slice(&42u64.to_le_bytes()[..6]);
    wrows.extend_from_slice(&0u16.to_le_bytes());
    wrows.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len = 2
    wrows.push(5); // ncols
    wrows.push(0x1F); // present bitmap (5 bits)

    let valid_sec = 1_700_000_000u32.to_be_bytes();
    let fsp3_789 = 7890u16.to_be_bytes(); // MySQL odd fsp=3 packs 789ms * 10 = 7890 in 2B BE -> 789_000 us
    let fsp6_123456 = [0x01, 0xE2, 0x40]; // 123_456 us (3 bytes BE)

    // Row 0: all valid
    wrows.push(0x00);
    wrows.extend_from_slice(&1i64.to_le_bytes());
    wrows.extend_from_slice(&valid_sec);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp3_789);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp6_123456);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp3_789);

    // Row 1: ts0 = 0 (fsp=0)
    wrows.push(0x00);
    wrows.extend_from_slice(&2i64.to_le_bytes());
    wrows.extend_from_slice(&[0u8; 4]);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp3_789);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp6_123456);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp3_789);

    // Row 2: ts3 = 0 (fsp=3)
    wrows.push(0x00);
    wrows.extend_from_slice(&3i64.to_le_bytes());
    wrows.extend_from_slice(&valid_sec);
    wrows.extend_from_slice(&[0u8; 6]);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp6_123456);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp3_789);

    // Row 3: ts6 = 0 (fsp=6), ts_txt = 0 (fsp=3)
    wrows.push(0x00);
    wrows.extend_from_slice(&4i64.to_le_bytes());
    wrows.extend_from_slice(&valid_sec);
    wrows.extend_from_slice(&valid_sec); wrows.extend_from_slice(&fsp3_789);
    wrows.extend_from_slice(&[0u8; 7]);
    wrows.extend_from_slice(&[0u8; 6]);

    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor {
        file: "mysql-bin.000001".into(),
        pos: 4,
        gtid: None,
    });
    dec.register_table_schema(TableId::new("db", "ts2"), Arc::clone(&schema));
    let tm_pkt = wrap_binlog_ev(19, 100, &tmap);
    let wr_pkt = wrap_binlog_ev(30, 200, &wrows);
    assert!(dec.decode_event(&tm_pkt[1..]).unwrap().is_none());
    let CdcEvent::Data { batch: cb, .. } = dec.decode_event(&wr_pkt[1..]).unwrap().unwrap() else {
        panic!("expected CdcEvent::Data");
    };

    assert_eq!(cb.batch.num_rows(), 4);
    assert_eq!(cb.batch.dlq_count(), 3, "rows 1, 2, 3 zero TIMESTAMP2 must isolate to DLQ");
    let dlq = cb.batch.dlq_mask.as_ref().unwrap();
    assert!(!dlq.value(0));
    assert!(dlq.value(1) && dlq.value(2) && dlq.value(3));
    assert!(cb.batch.dlq_entries.iter().all(|e| e.code == DlqErrorCode::ParseError));

    let ts0 = cb.batch.payload.column(1).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
    let ts3 = cb.batch.payload.column(2).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
    let ts6 = cb.batch.payload.column(3).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
    let ts_txt = cb.batch.payload.column(4).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(ts0.value(0), 1_700_000_000_000_000);
    assert_eq!(ts3.value(0), 1_700_000_000_789_000);
    assert_eq!(ts6.value(0), 1_700_000_000_123_456);
    assert!(ts0.is_null(1), "zero TIMESTAMP2(0) must NOT emit epoch-0");
    assert!(ts3.is_null(2), "zero TIMESTAMP2(3) must NOT emit epoch-0");
    assert!(ts6.is_null(3), "zero TIMESTAMP2(6) must NOT emit epoch-0");
    assert_eq!(ts_txt.value(3), "0000-00-00 00:00:00.000");

    // Verify 100% parity against snapshot text path `decode_mysql_text_rows`:
    let snap_rows: Vec<Vec<Option<Vec<u8>>>> = vec![
        vec![
            Some(b"1".to_vec()),
            Some(b"2023-11-14 22:13:20".to_vec()),
            Some(b"2023-11-14 22:13:20.789".to_vec()),
            Some(b"2023-11-14 22:13:20.123456".to_vec()),
            Some(b"2023-11-14 22:13:20.789000".to_vec()),
        ],
        vec![
            Some(b"2".to_vec()),
            Some(b"0000-00-00 00:00:00".to_vec()),
            Some(b"2023-11-14 22:13:20.789".to_vec()),
            Some(b"2023-11-14 22:13:20.123456".to_vec()),
            Some(b"2023-11-14 22:13:20.789000".to_vec()),
        ],
        vec![
            Some(b"3".to_vec()),
            Some(b"2023-11-14 22:13:20".to_vec()),
            Some(b"0000-00-00 00:00:00.000".to_vec()),
            Some(b"2023-11-14 22:13:20.123456".to_vec()),
            Some(b"2023-11-14 22:13:20.789000".to_vec()),
        ],
        vec![
            Some(b"4".to_vec()),
            Some(b"2023-11-14 22:13:20".to_vec()),
            Some(b"2023-11-14 22:13:20.789".to_vec()),
            Some(b"0000-00-00 00:00:00.000000".to_vec()),
            Some(b"0000-00-00 00:00:00.000".to_vec()),
        ],
    ];
    let snap = decode_mysql_text_rows(&schema, &snap_rows, 1, 1, 1).unwrap();
    assert_eq!(cb.batch.dlq_mask, snap.dlq_mask);
    assert_eq!(cb.batch.dlq_entries, snap.dlq_entries);
    for c in 0..5 {
        assert_eq!(cb.batch.payload.column(c).to_data(), snap.payload.column(c).to_data());
    }
}

// ================================================================================================
// R-P0-4: MySQL Fresh-Start & Virgin-Primary `COM_BINLOG_DUMP_GTID` + Failover Reconnect
// ================================================================================================

#[test]
fn r_p0_4_mysql_fresh_start_virgin_and_failover_always_use_com_binlog_dump_gtid() {
    let run_case = |executed_gtid_on_primary: &'static str, expected_n_sids_primary: u64| {
        let p_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let p_port = p_listener.local_addr().unwrap().port();
        let s_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let s_port = s_listener.local_addr().unwrap().port();

        let primary_cmds = Arc::new(Mutex::new(Vec::<u8>::new()));
        let standby_cmds = Arc::new(Mutex::new(Vec::<u8>::new()));
        let p_cmds = Arc::clone(&primary_cmds);
        let s_cmds = Arc::clone(&standby_cmds);

        let p_thr = thread::spawn(move || {
            let (mut s, _) = p_listener.accept().unwrap();
            mysql_handshake(&mut s, "8.0.36-gtid");
            while let Some((_seq, pkt)) = read_mysql_pkt(&mut s) {
                match pkt[0] {
                    0x03 => {
                        let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                        if sql.contains("@@gtid_mode") {
                            write_mysql_rows(&mut s, &["@@gtid_mode"], &[&[Some(b"ON")]]);
                        } else if sql.contains("@@global.binlog_checksum") {
                            write_mysql_rows(&mut s, &["c"], &[&[Some(b"NONE")]]);
                        } else if sql.contains("BINARY LOG STATUS") || sql.contains("MASTER STATUS") {
                            write_mysql_rows(
                                &mut s,
                                &["File", "Position", "Binlog_Do_DB", "Binlog_Ignore_DB", "Executed_Gtid_Set"],
                                &[&[
                                    Some(b"binlog.000001"),
                                    Some(b"157"),
                                    Some(b""),
                                    Some(b""),
                                    Some(executed_gtid_on_primary.as_bytes()),
                                ]],
                            );
                        } else {
                            write_mysql_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                        }
                    }
                    cmd @ (0x12 | 0x1E) => {
                        p_cmds.lock().unwrap().push(cmd);
                        if cmd == 0x1E {
                            // COM_BINLOG_DUMP_GTID layout: 1(cmd)+2(flags)+4(sid)+4(fn_len=0)+8(pos)+4(data_size)+8(n_sids)
                            let n_sids = u64::from_le_bytes(pkt[23..31].try_into().unwrap());
                            assert_eq!(n_sids, expected_n_sids_primary);
                        }
                        // Send GTID_LOG_EVENT(33) + BEGIN + XID(16), then abruptly drop TCP to force failover!
                        let mut gtid_body = vec![0u8; 25];
                        gtid_body[1..17].copy_from_slice(&[0xAA; 16]);
                        gtid_body[17..25].copy_from_slice(&10u64.to_le_bytes());
                        let mut beg = vec![0u8; 14];
                        beg.extend_from_slice(b"BEGIN");
                        write_mysql_pkt(&mut s, 1, &wrap_binlog_ev(33, 200, &gtid_body));
                        write_mysql_pkt(&mut s, 2, &wrap_binlog_ev(2, 240, &beg));
                        write_mysql_pkt(&mut s, 3, &wrap_binlog_ev(16, 280, &100u64.to_le_bytes()));
                        drop(s);
                        break;
                    }
                    _ => break,
                }
            }
        });

        let s_thr = thread::spawn(move || {
            let (mut s_main, _) = s_listener.accept().unwrap();
            let h_main = thread::spawn(move || {
                mysql_handshake(&mut s_main, "8.0.36-standby");
                while let Some((_seq, pkt)) = read_mysql_pkt(&mut s_main) {
                    match pkt[0] {
                        0x03 => {
                            let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                            if sql.contains("@@gtid_mode") {
                                write_mysql_rows(&mut s_main, &["@@gtid_mode"], &[&[Some(b"ON")]]);
                            } else if sql.contains("@@global.binlog_checksum") {
                                write_mysql_rows(&mut s_main, &["c"], &[&[Some(b"NONE")]]);
                            } else {
                                write_mysql_pkt(&mut s_main, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                            }
                        }
                        cmd @ (0x12 | 0x1E) => {
                            s_cmds.lock().unwrap().push(cmd);
                            let n_sids = u64::from_le_bytes(pkt[23..31].try_into().unwrap());
                            assert!(n_sids >= 1, "standby failover dump must include committed GTID");
                            write_mysql_pkt(&mut s_main, 1, &wrap_binlog_ev(16, 320, &200u64.to_le_bytes()));
                            let mut drain = [0u8; 1];
                            let _ = s_main.read(&mut drain);
                            break;
                        }
                        _ => break,
                    }
                }
            });
            // Accept sibling metadata connection opened on failover
            if let Ok((mut s_sib, _)) = s_listener.accept() {
                mysql_handshake(&mut s_sib, "8.0.36-standby");
                let mut drain = [0u8; 1];
                let _ = s_sib.read(&mut drain);
            }
            h_main.join().unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", p_port, "root", None);
        let client = MysqlWireClient::connect(&cfg).unwrap();
        let mut stream = MysqlBinlogStream::new(client, 77, MysqlBinlogCursor::default()).with_edge_options(
            vec![format!("127.0.0.1:{s_port}")],
            true,
            Vec::new(),
            2,
            Duration::from_millis(20),
        );

        assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
        assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
        // Next poll hits primary TCP drop -> fails over to standby using COM_BINLOG_DUMP_GTID!
        assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { xid: 200, .. })));
        assert_eq!(stream.active_endpoint(), ("127.0.0.1", s_port));
        assert_eq!(*primary_cmds.lock().unwrap(), vec![0x1E], "fresh start must send COM_BINLOG_DUMP_GTID");
        assert_eq!(*standby_cmds.lock().unwrap(), vec![0x1E], "failover must send COM_BINLOG_DUMP_GTID");

        drop(stream);
        p_thr.join().unwrap();
        s_thr.join().unwrap();
    };

    // Case 1: Fresh start with pre-existing executed GTID set on primary
    run_case("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5", 1);
    // Case 2: Fresh start on VIRGIN primary with empty Executed_Gtid_Set
    run_case("", 0);
}

// ================================================================================================
// R-P0-6: MySQL Bounded Byte-0 Idle Poll Timeout & Full `io_timeout` Restoration for Partial Packets
// ================================================================================================

#[test]
fn r_p0_6_mysql_binlog_idle_poll_returns_within_100ms_and_restores_io_timeout_mid_packet() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (stage_tx, stage_rx) = mpsc::channel::<()>();

    let srv = thread::spawn(move || {
        // Connection 1: direct read_binlog_packet_into_timeout stall probe
        let (mut s_direct, _) = listener.accept().unwrap();
        mysql_handshake(&mut s_direct, "8.0.36-idle");
        let mut drain0 = [0u8; 1];
        let _ = s_direct.read(&mut drain0);
        drop(s_direct);

        // Connection 2: MysqlBinlogStream idle poll + mid-packet timeout restoration
        let (mut s, _) = listener.accept().unwrap();
        mysql_handshake(&mut s, "8.0.36-idle");
        while let Some((_seq, pkt)) = read_mysql_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                if sql.contains("@@global.binlog_checksum") {
                    write_mysql_rows(&mut s, &["c"], &[&[Some(b"NONE")]]);
                } else {
                    write_mysql_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                }
            } else if pkt[0] == 0x12 {
                break;
            }
        }
        // Wait until client confirms bounded ~100ms idle poll on byte 0
        stage_rx.recv().unwrap();
        // Send a binlog XID packet split across 2 TCP writes with 220ms pause (> 100ms idle, < 10s io_timeout!)
        let ev = wrap_binlog_ev(16, 150, &321u64.to_le_bytes());
        let n = ev.len();
        let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, 1];
        s.write_all(&hdr[..2]).unwrap();
        s.flush().unwrap();
        thread::sleep(Duration::from_millis(220));
        s.write_all(&hdr[2..]).unwrap();
        s.write_all(&ev).unwrap();
        s.flush().unwrap();
        let mut drain = [0u8; 1];
        let _ = s.read(&mut drain);
    });

    let mut cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
    cfg.io_timeout = Duration::from_secs(10); // Long 10s io_timeout!
    // 1) Direct read_binlog_packet_into_timeout(100ms) returns TimedOut in ~100ms with client.is_closed() == false
    let mut raw_client = MysqlWireClient::connect(&cfg).unwrap();
    let mut pkt_buf = Vec::new();
    let t_direct = Instant::now();
    let direct_err = raw_client
        .read_binlog_packet_into_timeout(Duration::from_millis(100), &mut pkt_buf)
        .unwrap_err();
    let direct_elapsed = t_direct.elapsed();
    assert!(
        direct_elapsed < Duration::from_millis(1500),
        "direct read_binlog_packet_into_timeout(100ms) took {direct_elapsed:?} (err={direct_err})"
    );
    assert!(!raw_client.is_closed(), "byte-0 idle timeout must keep client.is_closed() == false");
    drop(raw_client);

    // 2) Byte-0 idle poll via MysqlBinlogStream must return Ok(None) in ~100ms (NOT 10s!) without closing the session
    let client = MysqlWireClient::connect(&cfg).unwrap();
    let mut stream = MysqlBinlogStream::new(
        client,
        88,
        MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
    );

    let t0 = Instant::now();
    assert!(stream.next_event().unwrap().is_none());
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_millis(1500),
        "idle poll must be bounded near 100ms, took {elapsed:?}"
    );

    // 3) Partial header pause of 220ms (> 100ms idle) must NOT time out because io_timeout (10s) is restored!
    stage_tx.send(()).unwrap();
    let ev = stream.next_event().unwrap().expect("must decode split XID event without mid-packet timeout");
    assert!(matches!(ev, CdcEvent::Commit { xid: 321, .. }));

    drop(stream);
    srv.join().unwrap();
}

// ================================================================================================
// C-P0-5: StarRocks/Doris `OlapTableSink` 2PC `pre_commit` Failure Reset & FE2 Idempotent Prepare
// ================================================================================================

#[test]
fn c_p0_5_olap_sink_pre_commit_http_500_resets_committer_and_fe2_precommitted_is_idempotent() {
    let fe1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let fe2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let (a1, a2) = (fe1.local_addr().unwrap(), fe2.local_addr().unwrap());

    let fe1_thr = thread::spawn(move || {
        // Epoch 1: begin OK -> load OK -> prepare HTTP 500 -> rollback HTTP 500 (tests force-reset!)
        // Epoch 2: begin OK -> load OK -> prepare HTTP 503 (triggers failover to FE2!)
        // Epoch 3 (after FE2 active): not sent to FE1 unless failover rotates
        let steps: &[(&str, u16, &str)] = &[
            ("/api/transaction/begin", 200, r#"{"Status":"OK","TxnId":101}"#),
            ("/api/transaction/load", 200, r#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":0}"#),
            ("/api/transaction/prepare", 500, r#"{"Status":"Fail","Message":"FE1 prepare 500"}"#),
            ("/api/transaction/rollback", 500, r#"{"Status":"Fail","Message":"FE1 rollback 500"}"#),
            ("/api/transaction/begin", 200, r#"{"Status":"OK","TxnId":102}"#),
            ("/api/transaction/load", 200, r#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":0}"#),
            ("/api/transaction/prepare", 503, r#"{"Status":"Fail","Message":"FE1 overloaded"}"#),
        ];
        for &(exp_path, code, body) in steps {
            let (mut s, _) = fe1.accept().unwrap();
            let (path, _, _) = read_http_req(&mut s);
            assert_eq!(path, exp_path);
            write_http_resp(&mut s, code, body);
        }
    });

    let fe2_thr = thread::spawn(move || {
        // Epoch 1 prepare failover -> ALSO 500; rollback failover -> ALSO 500;
        // Epoch 2 prepare failover -> "already prepared" -> Ok(()) -> commit OK;
        // Epoch 3 direct on active FE2 -> begin -> load -> prepare returns "PRECOMMITTED" -> Ok(()) -> commit OK!
        let steps: &[(&str, u16, &str)] = &[
            ("/api/transaction/prepare", 500, r#"{"Status":"Fail","Message":"FE2 prepare 500"}"#),
            ("/api/transaction/rollback", 500, r#"{"Status":"Fail","Message":"FE2 rollback 500"}"#),
            ("/api/transaction/prepare", 200, r#"{"Status":"Fail","Message":"Transaction 102 is already prepared"}"#),
            ("/api/transaction/commit", 200, r#"{"Status":"OK"}"#),
            ("/api/transaction/begin", 200, r#"{"Status":"OK","TxnId":103}"#),
            ("/api/transaction/load", 200, r#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":0}"#),
            ("/api/transaction/prepare", 200, r#"{"Status":"Fail","Message":"txn 103 status is PRECOMMITTED"}"#),
            ("/api/transaction/commit", 200, r#"{"Status":"OK"}"#),
        ];
        for &(exp_path, code, body) in steps {
            let (mut s, _) = fe2.accept().unwrap();
            let (path, _, _) = read_http_req(&mut s);
            assert_eq!(path, exp_path);
            write_http_resp(&mut s, code, body);
        }
    });

    let cfg = HttpStarRocksConfig::new(format!("http://{a1}"), "db", "t", "root", "")
        .with_failover_fe_addrs(vec![format!("http://{a2}")]);
    let mut sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "db",
        "t",
        StarRocks2PcCommitter::new(1, HttpStarRocksTransport::new(cfg).unwrap()),
        NoopOlapDdlExecutor,
    );
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();

    // Epoch 1: prepare fails with 500 on both FEs (and rollback fails too) -> MUST force-reset to Aborted!
    sink.begin_epoch("lbl_1", 1, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&rb)).unwrap(), 1);
    assert!(sink.prepare_epoch("lbl_1", 1).is_err());
    assert_eq!(sink.committer().state(), StarRocksTxnState::Aborted);

    // Epoch 2: immediately calling begin_epoch succeeds (no InvalidTxnTransition lockup!),
    // FE1 503 rotates to FE2 "already prepared" -> Ok(()) -> commits!
    sink.begin_epoch("lbl_2", 2, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&rb)).unwrap(), 1);
    let tok2 = sink.prepare_epoch("lbl_2", 2).unwrap();
    assert_eq!(sink.commit_epoch(&tok2).unwrap().physical_rows_written, 1);

    // Epoch 3: FE2 replies "PRECOMMITTED" -> Ok(()) -> commits!
    sink.begin_epoch("lbl_3", 3, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&rb)).unwrap(), 1);
    let tok3 = sink.prepare_epoch("lbl_3", 3).unwrap();
    assert_eq!(sink.commit_epoch(&tok3).unwrap().physical_rows_written, 1);

    fe1_thr.join().unwrap();
    fe2_thr.join().unwrap();
}

// ================================================================================================
// C-P0-6: `OlapParallelSource` Pull-Based Streaming & Mode-Sticky `OlapSplitCursor`
// ================================================================================================

#[test]
fn c_p0_6_olap_source_streams_lazily_and_handles_retention_drop_and_partition_shrink() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let live_parts = Arc::new(Mutex::new(vec!["p2".to_string(), "p0".to_string(), "p1".to_string()]));
    let parts_srv = Arc::clone(&live_parts);
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    let gate_rx = Arc::new(Mutex::new(gate_rx));
    let conn_count = Arc::new(AtomicUsize::new(0));
    let cc_srv = Arc::clone(&conn_count);

    let srv = thread::spawn(move || {
        // OlapParallelSource opens 2 connections (adapter + partition_client); accept loop handles reconnects too.
        let mut handlers = Vec::new();
        for _ in 0..3 {
            let Ok((mut s, _)) = listener.accept() else { break };
            let parts = Arc::clone(&parts_srv);
            let gate = Arc::clone(&gate_rx);
            cc_srv.fetch_add(1, Ordering::SeqCst);
            handlers.push(thread::spawn(move || {
                mysql_handshake(&mut s, "8.0.36-starrocks");
                while let Some((_seq, pkt)) = read_mysql_pkt(&mut s) {
                    if pkt[0] != 0x03 { break; }
                    let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
                    if sql.starts_with("SHOW PARTITIONS") {
                        let snap = parts.lock().unwrap().clone();
                        let mut seq = write_mysql_resultset_header(&mut s, &["PartitionId", "PartitionName"]);
                        for (i, p) in snap.iter().enumerate() {
                            let id_s = (i + 1).to_string();
                            write_mysql_row(&mut s, &mut seq, &[Some(id_s.as_bytes()), Some(p.as_bytes())]);
                        }
                        write_mysql_pkt(&mut s, seq, &[0xFE, 0, 0, 2, 0]);
                    } else if sql.contains("PARTITION(`p0`)") {
                        // Stream 2,000 rows immediately, then BLOCK on gate_rx before streaming 18,000 more!
                        let mut seq = write_mysql_resultset_header(&mut s, &["id"]);
                        for id in 1..=2_000u64 {
                            let b = id.to_string();
                            write_mysql_row(&mut s, &mut seq, &[Some(b.as_bytes())]);
                        }
                        // Block until consumer proves it ALREADY yielded batch 1 BEFORE remaining rows are sent!
                        gate.lock().unwrap().recv().unwrap();
                        for id in 2_001..=20_000u64 {
                            let b = id.to_string();
                            write_mysql_row(&mut s, &mut seq, &[Some(b.as_bytes())]);
                        }
                        write_mysql_pkt(&mut s, seq, &[0xFE, 0, 0, 2, 0]);
                    } else if sql.contains("PARTITION(`p1`)") {
                        let mut seq = write_mysql_resultset_header(&mut s, &["id"]);
                        for id in 1..=50u64 {
                            let b = id.to_string();
                            write_mysql_row(&mut s, &mut seq, &[Some(b.as_bytes())]);
                        }
                        write_mysql_pkt(&mut s, seq, &[0xFE, 0, 0, 2, 0]);
                    } else if sql.contains("MIN(") && sql.contains("MAX(") {
                        write_mysql_rows(&mut s, &["mn", "mx"], &[&[Some(b"1"), Some(b"100")]]);
                    } else {
                        write_mysql_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
                    }
                }
            }));
        }
        for h in handlers { let _ = h.join(); }
    });

    let mut src = OlapParallelSource::connect(
        &addr.to_string(),
        &[],
        "root",
        None,
        "db",
        1,
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
    .unwrap();
    let spec = TableSpec::new(
        TableId::new("db", "events"),
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec!["id".into()],
    );

    // 1) Initial split (from unsorted ["p2", "p0", "p1"]) picks sorted "p0" in Partition mode
    let (sp0, cur0) = src.next_split(&spec, None, 2_000).unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<OlapSplitCursor>(&cur0.0).unwrap(),
        OlapSplitCursor::Partition { last_partition: "p0".into() }
    );

    // 2) Lazy streaming proof: first DeltaBatch (2,000 rows) MUST yield BEFORE gate_tx releases remaining 18,000!
    {
        let mut iter = src.read_split(&spec, &sp0).unwrap();
        let b1 = iter.next().unwrap().unwrap();
        assert_eq!(b1.num_rows(), 2_000, "first batch must yield lazily while remaining 18k rows are gated");
        gate_tx.send(()).unwrap();
        let mut total = b1.num_rows();
        for batch in iter {
            total += batch.unwrap().num_rows();
        }
        assert_eq!(total, 20_000);
    }

    // 3) Retention drops "p0" AND shrinks live partitions to ["p1", "p2"] -> next_split MUST yield "p1" (NOT skip!)
    *live_parts.lock().unwrap() = vec!["p1".into(), "p2".into()];
    let (sp1, cur1) = src.next_split(&spec, Some(&cur0), 10).unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<OlapSplitCursor>(&cur1.0).unwrap(),
        OlapSplitCursor::Partition { last_partition: "p1".into() }
    );

    // Drop iterator early mid-partition -> client marks closed and next call transparently reconnects!
    {
        let mut iter1 = src.read_split(&spec, &sp1).unwrap();
        let first10 = iter1.next().unwrap().unwrap();
        assert_eq!(first10.num_rows(), 10);
        // Drop iter1 before reading remaining 40 rows!
    }

    // 4) Retention shrinks table to <= 1 partition (["p2"]) -> Partition cursor MUST STAY in Partition mode!
    *live_parts.lock().unwrap() = vec!["p2".into()];
    let (_sp2, cur2) = src.next_split(&spec, Some(&cur1), 10).unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<OlapSplitCursor>(&cur2.0).unwrap(),
        OlapSplitCursor::Partition { last_partition: "p2".into() }
    );
    // 5) No partitions > "p2" remain -> cleanly returns Ok(None) (zero MysqlSplitCursor crash!)
    assert!(src.next_split(&spec, Some(&cur2), 10).unwrap().is_none());

    // 6) Fallback mode stickiness: when a table starts with <= 1 partition, OlapSplitCursor::Fallback
    //    stays in Fallback mode even if partitions grow to > 1 before the next split!
    *live_parts.lock().unwrap() = vec!["only_one".into()];
    let (_, fb_cur0) = src.next_split(&spec, None, 50).unwrap().unwrap();
    assert!(matches!(
        serde_json::from_slice::<OlapSplitCursor>(&fb_cur0.0).unwrap(),
        OlapSplitCursor::Fallback { .. }
    ));
    *live_parts.lock().unwrap() = vec!["p0".into(), "p1".into(), "p2".into()];
    let (_, fb_cur1) = src.next_split(&spec, Some(&fb_cur0), 50).unwrap().unwrap();
    assert!(matches!(
        serde_json::from_slice::<OlapSplitCursor>(&fb_cur1.0).unwrap(),
        OlapSplitCursor::Fallback { .. }
    ));
    assert!(src.next_split(&spec, Some(&fb_cur1), 50).unwrap().is_none());

    drop(src);
    srv.join().unwrap();
}

// ================================================================================================
// C-P0-7: OLAP Key Model Reflection, StarRocks vs Doris `DATETIME`, and StarRocks `unhex()` Load
// ================================================================================================

#[test]
fn c_p0_7_olap_key_model_reflection_starrocks_datetime_and_unhex_stream_load() {
    // (a) `DESCRIBE ... ALL` (DUP_KEYS, PRIMARY_KEYS, rollup cutoff) & `SHOW CREATE TABLE` fallback
    let mysql_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mysql_port = mysql_listener.local_addr().unwrap().port();
    let mysql_srv = thread::spawn(move || {
        let (mut s, _) = mysql_listener.accept().unwrap();
        mysql_handshake(&mut s, "8.0.36-starrocks");
        while let Some((_seq, pkt)) = read_mysql_pkt(&mut s) {
            if pkt[0] != 0x03 { break; }
            let sql = std::str::from_utf8(&pkt[1..]).unwrap_or("");
            if sql == "DESCRIBE `db`.`dup_tbl` ALL" {
                // StarRocks/Doris DUP_KEYS marks sort-key columns Key="true", plus a blank separator + rollup!
                write_mysql_rows(
                    &mut s,
                    &["IndexName", "IndexKeysType", "Field", "Type", "Null", "Key", "Default", "Extra"],
                    &[
                        &[Some(b"dup_tbl"), Some(b"DUP_KEYS"), Some(b"ts"), Some(b"datetime"), Some(b"NO"), Some(b"true"), None, None],
                        &[Some(b""), Some(b""), Some(b"msg"), Some(b"varchar(64)"), Some(b"YES"), Some(b"false"), None, None],
                        &[Some(b""), Some(b""), Some(b""), Some(b""), Some(b""), Some(b""), None, None],
                        &[Some(b"mv_rollup"), Some(b"AGG_KEYS"), Some(b"ts"), Some(b"datetime"), Some(b"NO"), Some(b"true"), None, None],
                    ],
                );
            } else if sql == "DESCRIBE `db`.`pk_tbl` ALL" {
                write_mysql_rows(
                    &mut s,
                    &["IndexName", "IndexKeysType", "Field", "Type", "Null", "Key", "Default", "Extra"],
                    &[
                        &[Some(b"pk_tbl"), Some(b"PRIMARY_KEYS"), Some(b"id"), Some(b"bigint"), Some(b"NO"), Some(b"true"), None, None],
                        &[Some(b""), Some(b""), Some(b"created_at"), Some(b"datetime"), Some(b"YES"), Some(b"false"), None, None],
                    ],
                );
            } else if sql == "DESCRIBE `db`.`fallback_dup` ALL" {
                write_mysql_err(&mut s, 1, 1064, "syntax error near ALL");
            } else if sql == "DESCRIBE `db`.`fallback_dup`" {
                write_mysql_rows(
                    &mut s,
                    &["Field", "Type", "Null", "Key"],
                    &[
                        &[Some(b"k"), Some(b"bigint"), Some(b"NO"), Some(b"true")],
                        &[Some(b"v"), Some(b"varchar(32)"), Some(b"YES"), Some(b"false")],
                    ],
                );
            } else if sql == "SHOW CREATE TABLE `db`.`fallback_dup`" {
                write_mysql_rows(
                    &mut s,
                    &["Table", "Create Table"],
                    &[&[
                        Some(b"fallback_dup"),
                        Some(b"CREATE TABLE `fallback_dup` (`k` bigint NOT NULL, `v` varchar(32) NULL) DUPLICATE KEY(`k`)"),
                    ]],
                );
            } else {
                write_mysql_pkt(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]);
            }
        }
    });

    let cfg = MysqlClientConfig::new("127.0.0.1", mysql_port, "root", None);
    let mut ddl_exec = MysqlOlapDdlExecutor::new(MysqlWireClient::connect(&cfg).unwrap());

    // 1) DUP_KEYS with Key="true" -> pk_columns MUST be empty & rollup rows ignored!
    let (dup_rows, dup_km) = ddl_exec.describe_table_with_key_model("db", "dup_tbl").unwrap().unwrap();
    assert_eq!(dup_km, OlapKeyModel::Duplicate);
    assert_eq!(dup_rows.len(), 2, "must stop at blank separator before mv_rollup");
    let dup_spec = parse_olap_describe_table_with_meta(
        TableId::new("db", "dup_tbl"),
        OlapDialect::StarRocks,
        dup_km,
        &dup_rows,
    )
    .unwrap();
    assert!(dup_spec.pk_columns.is_empty(), "DUP_KEYS must never fabricate PKs from Key=true");
    // StarRocks bare `datetime` MUST reflect as Timestamp(Microsecond, None)!
    assert_eq!(
        dup_spec.schema.field_with_name("ts").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );

    // 2) PRIMARY_KEYS -> exact PKs & StarRocks microsecond datetime!
    let (pk_rows, pk_km) = ddl_exec.describe_table_with_key_model("db", "pk_tbl").unwrap().unwrap();
    assert_eq!(pk_km, OlapKeyModel::Primary);
    let pk_spec = parse_olap_describe_table_with_meta(
        TableId::new("db", "pk_tbl"),
        OlapDialect::StarRocks,
        pk_km,
        &pk_rows,
    )
    .unwrap();
    assert_eq!(pk_spec.pk_columns, vec!["id".to_string()]);
    assert_eq!(
        pk_spec.schema.field_with_name("created_at").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );

    // 3) DESCRIBE ALL syntax error -> falls back to DESCRIBE + SHOW CREATE TABLE DUPLICATE KEY!
    let (fb_rows, fb_km) = ddl_exec.describe_table_with_key_model("db", "fallback_dup").unwrap().unwrap();
    assert_eq!(fb_km, OlapKeyModel::Duplicate);
    let fb_spec = parse_olap_describe_table_with_meta(
        TableId::new("db", "fallback_dup"),
        OlapDialect::Doris,
        fb_km,
        &fb_rows,
    )
    .unwrap();
    assert!(fb_spec.pk_columns.is_empty());

    // (b) StarRocks vs Doris DATETIME reflection parity + restart lossless-superset check:
    assert_eq!(
        parse_olap_sql_type_for_dialect("ts", "datetime", true, OlapDialect::StarRocks).unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    assert_eq!(
        parse_olap_sql_type_for_dialect("ts", "datetime", true, OlapDialect::Doris).unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Second, None)
    );
    assert_eq!(
        parse_olap_sql_type_for_dialect("ts", "datetime(3)", true, OlapDialect::Doris).unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Millisecond, None)
    );
    assert_eq!(
        parse_olap_sql_type_for_dialect("ts", "datetime(6)", true, OlapDialect::Doris).unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    // Restarting a StarRocks sink with Timestamp(Millisecond, None) and Timestamp(Microsecond, UTC)
    // source columns against reflected StarRocks `datetime` MUST pass `is_lossless_sink_superset` (`NoOp`)!
    {
        use deltaring_connector::{plan_sink_table_schema, DropColumnPolicy, TableSchemaPlan};
        struct RestartSrDdl;
        impl OlapDdlExecutor for RestartSrDdl {
            fn execute_ddl(&mut self, sql: &str) -> Result<(), deltaring_connectors::LakehouseError> {
                panic!("restart against lossless StarRocks DATETIME must be NoOp, got DDL: {sql}");
            }
            fn describe_table_with_key_model(
                &mut self, _: &str, _: &str,
            ) -> Result<Option<(Vec<OlapDescribeRow>, OlapKeyModel)>, deltaring_connectors::LakehouseError> {
                Ok(Some((
                    vec![
                        OlapDescribeRow::new("id", "bigint", "NO", "true"),
                        OlapDescribeRow::new("ts_ms", "datetime", "YES", "false"),
                        OlapDescribeRow::new("ts_us", "datetime", "YES", "false"),
                    ],
                    OlapKeyModel::Primary,
                )))
            }
        }
        let dummy_cfg = HttpStarRocksConfig::new("http://127.0.0.1:1", "db", "ev", "root", "");
        let mut restart_sink = OlapTableSink::new(
            OlapDialect::StarRocks,
            "db",
            "ev",
            StarRocks2PcCommitter::new(9, HttpStarRocksTransport::new(dummy_cfg).unwrap()),
            RestartSrDdl,
        );
        let src_spec = TableSpec::new(
            TableId::new("db", "ev"),
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, None), true),
                Field::new("ts_us", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), true),
            ])),
            vec!["id".into()],
        );
        let live = restart_sink.inspect_table(&src_spec.id).unwrap().unwrap();
        let plan = plan_sink_table_schema(
            Some(live.schema.as_ref()),
            src_spec.schema.as_ref(),
            &src_spec.pk_columns,
            DropColumnPolicy::KeepNullable,
            false,
        )
        .unwrap();
        assert_eq!(plan, TableSchemaPlan::NoOp, "StarRocks DATETIME reflection must be a lossless superset");
    }
    // Also verify `OlapTableSink` rejects Upsert/DeleteByKey on reflected DUP_KEYS table!
    let http_fe = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_addr = http_fe.local_addr().unwrap();
    let captured_loads = Arc::new(Mutex::new(Vec::<(HashMap<String, String>, String)>::new()));
    let cap_srv = Arc::clone(&captured_loads);
    let http_srv = thread::spawn(move || {
        // Expect 2 full 2PC epochs: (1) StarRocks OrderedChangelog with Binary/LargeBinary/BinaryView + __op,
        // (2) Doris Append with BinaryView (must NOT emit unhex/jsonpaths).
        for epoch_idx in 0..2 {
            for step in 0..4 {
                let (mut s, _) = http_fe.accept().unwrap();
                let (path, hdrs, body) = read_http_req(&mut s);
                match step {
                    0 => {
                        assert_eq!(path, "/api/transaction/begin");
                        write_http_resp(&mut s, 200, &format!(r#"{{"Status":"OK","TxnId":{}}}"#, 500 + epoch_idx));
                    }
                    1 => {
                        assert_eq!(path, "/api/transaction/load");
                        cap_srv.lock().unwrap().push((hdrs, String::from_utf8(body).unwrap()));
                        write_http_resp(&mut s, 200, r#"{"Status":"OK","NumberLoadedRows":2,"NumberFilteredRows":0}"#);
                    }
                    2 => {
                        assert_eq!(path, "/api/transaction/prepare");
                        write_http_resp(&mut s, 200, r#"{"Status":"OK"}"#);
                    }
                    _ => {
                        assert_eq!(path, "/api/transaction/commit");
                        write_http_resp(&mut s, 200, r#"{"Status":"OK"}"#);
                    }
                }
            }
        }
    });

    // Verify DUP_KEYS table reflected by OlapTableSink disables upsert/delete_by_key!
    struct StaticDupDdl;
    impl OlapDdlExecutor for StaticDupDdl {
        fn execute_ddl(&mut self, _: &str) -> Result<(), deltaring_connectors::LakehouseError> { Ok(()) }
        fn describe_table_with_key_model(
            &mut self, _: &str, _: &str,
        ) -> Result<Option<(Vec<OlapDescribeRow>, OlapKeyModel)>, deltaring_connectors::LakehouseError> {
            Ok(Some((
                vec![
                    OlapDescribeRow::new("id", "bigint", "NO", "true"),
                    OlapDescribeRow::new("ts", "datetime", "YES", "false"),
                ],
                OlapKeyModel::Duplicate,
            )))
        }
    }
    let sr_cfg = HttpStarRocksConfig::new(format!("http://{http_addr}"), "db", "t", "root", "");
    let mut dup_sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "db",
        "dup_tbl",
        StarRocks2PcCommitter::new(1, HttpStarRocksTransport::new(sr_cfg.clone()).unwrap()),
        StaticDupDdl,
    );
    let insp = dup_sink.inspect_table(&TableId::new("db", "dup_tbl")).unwrap().unwrap();
    assert!(insp.pk_columns.is_empty());
    assert!(!TransactionalTableSink::capabilities(&dup_sink).supports_upsert);
    assert!(!TransactionalTableSink::capabilities(&dup_sink).accepts_ordered_op_stream);
    let dup_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_000_000)])),
        ],
    )
    .unwrap();
    dup_sink.begin_epoch("dup_ep1", 1, WriteMode::Upsert).unwrap();
    assert!(matches!(
        dup_sink.write_op(SinkWriteOp::Upsert { batch: &dup_rb, changed_cols_mask: None }),
        Err(ConnectorError::InvalidInput(_))
    ));

    // (c) StarRocks Stream Load with Binary + BinaryView + LargeBinary + __op -> jsonpaths + unhex()!
    let mut sr_sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "db",
        "bin_tbl",
        StarRocks2PcCommitter::new(2, HttpStarRocksTransport::new(sr_cfg.clone()).unwrap()),
        NoopOlapDdlExecutor,
    );
    let bin_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("b1", DataType::Binary, true),
        Field::new("b2", DataType::BinaryView, true),
        Field::new("b3", DataType::LargeBinary, true),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let bin_rb = RecordBatch::try_new(
        Arc::clone(&bin_schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(BinaryArray::from(vec![Some(&[0xdeu8, 0xad][..]), None])),
            Arc::new(BinaryViewArray::from(vec![Some(&[0xbeu8, 0xef][..]), Some(&[][..])])),
            Arc::new(LargeBinaryArray::from(vec![Some(&[0x01u8, 0x02][..]), None])),
            Arc::new(StringViewArray::from(vec![Some("ok"), Some("del")])),
        ],
    )
    .unwrap();
    let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), bin_rb.clone(), None, None).unwrap();
    let cb = ChangelogBatch::from_deltaring(qb)
        .with_row_kinds(vec![RowKind::Insert as u8, RowKind::Delete as u8].into());

    sr_sink.begin_epoch("sr_bin_1", 1, WriteMode::Upsert).unwrap();
    assert_eq!(sr_sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap(), 2);
    let sr_tok = sr_sink.prepare_epoch("sr_bin_1", 1).unwrap();
    sr_sink.commit_epoch(&sr_tok).unwrap();

    // Doris Sink on the SAME binary batch -> dialect plumbed via set_dialect(Doris), NO unhex/jsonpaths!
    let mut doris_sink = OlapTableSink::new(
        OlapDialect::Doris,
        "db",
        "bin_tbl",
        StarRocks2PcCommitter::new(3, HttpStarRocksTransport::new(sr_cfg).unwrap()),
        NoopOlapDdlExecutor,
    );
    assert_eq!(doris_sink.committer().transport().dialect(), OlapDialect::Doris);
    doris_sink.begin_epoch("doris_bin_1", 1, WriteMode::Append).unwrap();
    assert_eq!(doris_sink.write_op(SinkWriteOp::Append(&bin_rb)).unwrap(), 2);
    let doris_tok = doris_sink.prepare_epoch("doris_bin_1", 1).unwrap();
    doris_sink.commit_epoch(&doris_tok).unwrap();

    drop(ddl_exec);
    mysql_srv.join().unwrap();
    http_srv.join().unwrap();

    let loads = captured_loads.lock().unwrap();
    assert_eq!(loads.len(), 2);
    // StarRocks load headers:
    let (sr_hdrs, sr_body) = &loads[0];
    assert_eq!(
        sr_hdrs.get("jsonpaths").map(String::as_str),
        Some(r#"["$.id","$.b1","$.b2","$.b3","$.note","$.__op"]"#)
    );
    assert_eq!(
        sr_hdrs.get("columns").map(String::as_str),
        Some("`id`,`__dr_hex_1`,`b1`=unhex(`__dr_hex_1`),`__dr_hex_2`,`b2`=unhex(`__dr_hex_2`),`__dr_hex_3`,`b3`=unhex(`__dr_hex_3`),`note`,__op")
    );
    let rows_json: Vec<serde_json::Value> = sr_body.lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    assert_eq!(rows_json[0]["b1"], "dead");
    assert_eq!(rows_json[0]["b2"], "beef");
    assert_eq!(rows_json[0]["b3"], "0102");
    assert_eq!(rows_json[0][ORDERED_OP_COLUMN], 0);
    assert!(rows_json[1]["b1"].is_null());
    assert_eq!(rows_json[1]["b2"], "");
    assert_eq!(rows_json[1][ORDERED_OP_COLUMN], 1);

    // Doris load headers: NO jsonpaths and NO unhex()!
    let (doris_hdrs, _) = &loads[1];
    assert!(doris_hdrs.get("jsonpaths").is_none(), "Doris must not emit StarRocks unhex jsonpaths");
    assert_eq!(
        doris_hdrs.get("columns").map(String::as_str),
        Some("`id`,`b1`,`b2`,`b3`,`note`")
    );
}
