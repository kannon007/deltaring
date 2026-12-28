//! Deterministic Offline Test Suite for Wave A4: MySQL Derivative & Cloud Hardening +
//! StarRocks / Doris FE Doctor (`wave_a_mysql_cloud`).
//!
//! Zero Docker, zero network dependencies — uses local loopback mock MySQL wire servers and
//! local loopback mock HTTP servers to verify every flavor, startup statement fallback, MariaDB
//! GTID fresh-start bootstrap, non-InnoDB `binlog_fence` fallback, and MySQL/OLAP cloud doctor.

#![cfg(feature = "mysql")]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use deltaring_connector::{
    DoctorCheck, DoctorStatus, JobReadMode, JobSpec, JobWriteMode, LimitsConfig,
    MysqlSinkCommitMode, ObservabilityConfig, OlapSourceConfig, ReconcileConfig, RedactedString,
    SinkConfig, SourceConfig, StateConfig, TablesFilter,
};
use deltaring_connectors::auth_crypto::crc32_ieee;
use deltaring_connectors::mysql::doctor_cloud::{
    check_mysql_sink_cloud, check_mysql_source_cloud, check_olap_sink_fe, check_olap_source_fe,
};
use deltaring_connectors::mysql::flavor::{
    detect_mysql_flavor, is_tolerable_startup_server_error, MysqlServerFlavor,
    STMT_COMBINED_STARTUP, STMT_SET_NAMES_UTF8MB4, STMT_SET_TIME_ZONE_UTC,
    STMT_STRIP_NO_BACKSLASH_ESCAPES,
};
use deltaring_connectors::mysql::{
    MysqlBinlogCursor, MysqlBinlogStream, MysqlClientConfig, MysqlError, MysqlWireClient,
};
use deltaring_connector::{CdcEvent, CursorFence, MultiplexedCdcStream};

// ---------------------------------------------------------------------------
// Minimal deterministic MySQL wire v10 mock server helpers
// ---------------------------------------------------------------------------

fn encode_mysql_pkt(seq: u8, payload: &[u8]) -> Vec<u8> {
    let n = payload.len();
    let mut frame = Vec::with_capacity(4 + n);
    frame.extend_from_slice(&[(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq]);
    frame.extend_from_slice(payload);
    frame
}

fn write_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let frame = encode_mysql_pkt(seq, payload);
    s.write_all(&frame).unwrap();
    s.flush().unwrap();
}

fn try_write_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
    let frame = encode_mysql_pkt(seq, payload);
    let _ = s.write_all(&frame);
    let _ = s.flush();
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

fn encode_lenenc_str(out: &mut Vec<u8>, s: &[u8]) {
    out.push(s.len() as u8);
    out.extend_from_slice(s);
}

fn ok_pkt() -> Vec<u8> {
    vec![0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00]
}

fn err_pkt(code: u16, sqlstate: &str, msg: &str) -> Vec<u8> {
    let mut p = vec![0xFF];
    p.extend_from_slice(&code.to_le_bytes());
    p.push(b'#');
    p.extend_from_slice(&sqlstate.as_bytes()[..5]);
    p.extend_from_slice(msg.as_bytes());
    p
}

fn send_handshake_and_auth_ok(s: &mut TcpStream, banner: &str) {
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
    let Some((cseq, _)) = read_pkt(s) else { return };
    write_pkt(s, cseq.wrapping_add(1), &ok_pkt());
}

fn write_result_set(s: &mut TcpStream, cols: &[&str], rows: &[Vec<Option<&str>>]) {
    let mut seq = 1u8;
    write_pkt(s, seq, &[cols.len() as u8]);
    seq = seq.wrapping_add(1);
    for col in cols {
        let mut p = Vec::new();
        for part in [b"def".as_slice(), b"", b"", b"", col.as_bytes(), col.as_bytes()] {
            encode_lenenc_str(&mut p, part);
        }
        p.push(0x0c);
        p.extend_from_slice(&[45, 0, 64, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
        write_pkt(s, seq, &p);
        seq = seq.wrapping_add(1);
    }
    write_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
    seq = seq.wrapping_add(1);
    for row in rows {
        let mut r = Vec::new();
        for cell in row {
            match cell {
                Some(v) => encode_lenenc_str(&mut r, v.as_bytes()),
                None => r.push(0xFB),
            }
        }
        write_pkt(s, seq, &r);
        seq = seq.wrapping_add(1);
    }
    write_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
}

#[derive(Clone)]
enum MockReply {
    Ok,
    Err(u16, String),
    Rows(Vec<String>, Vec<Vec<Option<String>>>),
}

fn spawn_query_mock<F>(banner: &str, mut handler: F) -> (u16, Arc<Mutex<Vec<String>>>, thread::JoinHandle<()>)
where
    F: FnMut(&str) -> MockReply + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let banner = banner.to_string();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = Arc::clone(&seen);
    let handle = thread::spawn(move || {
        let Ok((mut s, _)) = listener.accept() else { return };
        send_handshake_and_auth_ok(&mut s, &banner);
        while let Some((_seq, pkt)) = read_pkt(&mut s) {
            if pkt.first() != Some(&0x03) {
                break;
            }
            let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
            seen_srv.lock().unwrap().push(sql.clone());
            match handler(&sql) {
                MockReply::Ok if sql == "SELECT @@sql_mode" => {
                    write_result_set(&mut s, &["@@sql_mode"], &[vec![Some("STRICT_TRANS_TABLES")]]);
                }
                MockReply::Ok => write_pkt(&mut s, 1, &ok_pkt()),
                MockReply::Err(code, msg) => write_pkt(&mut s, 1, &err_pkt(code, "42000", &msg)),
                MockReply::Rows(cols, rows) => {
                    let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
                    let row_refs: Vec<Vec<Option<&str>>> = rows
                        .iter()
                        .map(|r| r.iter().map(|c| c.as_deref()).collect())
                        .collect();
                    write_result_set(&mut s, &col_refs, &row_refs);
                }
            }
        }
    });
    (port, seen, handle)
}

fn make_mysql_job_spec(port: u16, read_mode: JobReadMode) -> JobSpec {
    JobSpec {
        version: 1,
        name: "wave-a4-test".into(),
        pipeline_id: Some(1),
        read_mode,
        write_mode: JobWriteMode("upsert".into()),
        source: SourceConfig::Mysql {
            host: "127.0.0.1".into(),
            port,
            user: "repl".into(),
            password: None,
            database: Some("app".into()),
            server_id: 1001,
            connect_timeout_ms: 2_000,
            io_timeout_ms: 2_000,
            failover_endpoints: Vec::new(),
            use_gtid: true,
            shadow_table_patterns: Vec::new(),
            max_failover_attempts: 0,
            failover_backoff_ms: 100,
            tls: None,
        },
        tables: TablesFilter::default(),
        transform: None,
        sink: SinkConfig::Mysql {
            host: "127.0.0.1".into(),
            port,
            user: "sink".into(),
            password: None,
            database: Some("app".into()),
            target_namespace: None,
            table_name: None,
            commit_mode: MysqlSinkCommitMode::SingleTxnLedger,
            drop_column_policy: Default::default(),
            require_exact_once: false,
            connect_timeout_ms: 2_000,
            io_timeout_ms: 2_000,
            startup_options: None,
            flavor: Default::default(),
            tls: None,
        },
        state: StateConfig {
            checkpoint_dir: PathBuf::from("scratch/wave_a4_ckpt"),
            dlq_dir: None,
            max_dlq_bytes: 16 * 1024 * 1024,
            checkpoint_interval_ms: 1000,
            poll_interval_ms: 50,
            retention: Default::default(),
            checkpoint_mirror: None,
        },
        limits: LimitsConfig::default(),
        observability: ObservabilityConfig::default(),
        reconcile: ReconcileConfig::default(),
        compact: None,
    }
}

fn find_check<'a>(checks: &'a [DoctorCheck], name: &str) -> &'a DoctorCheck {
    checks
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("expected doctor check '{name}' in {checks:#?}"))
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

// ---------------------------------------------------------------------------
// 1. Server Flavor Detection & Capability Matrix
// ---------------------------------------------------------------------------

#[test]
fn flavor_detection_and_capabilities_across_all_five_flavors() {
    let cases = [
        ("8.0.36", MysqlServerFlavor::Mysql8, true, true, true, false),
        ("8.4.3-Percona", MysqlServerFlavor::Mysql8, true, true, true, false),
        ("11.4.2-MariaDB-ubu2404", MysqlServerFlavor::MariaDb, true, true, true, true),
        ("5.5.5-10.11.6-MariaDB-log", MysqlServerFlavor::MariaDb, true, true, true, true),
        ("8.0.11-TiDB-v8.1.0", MysqlServerFlavor::TiDb, false, false, false, false),
        ("5.7.25-OceanBase_CE-v4.2.1.0", MysqlServerFlavor::OceanBase, false, true, true, false),
        ("8.0.2-X-Cluster-8.4.19", MysqlServerFlavor::PolarDb, true, true, true, false),
        ("8.0.13-PolarDB", MysqlServerFlavor::PolarDb, true, true, true, false),
    ];

    for (banner, expected, innodb, cdc, xa, maria_gtid) in cases {
        let flavor = detect_mysql_flavor(banner);
        assert_eq!(flavor, expected, "banner={banner}");
        assert_eq!(flavor.supports_innodb_trx_table(), innodb, "innodb for {banner}");
        assert_eq!(flavor.supports_native_binlog_cdc(), cdc, "cdc for {banner}");
        assert_eq!(flavor.supports_xa_2pc(), xa, "xa for {banner}");
        assert_eq!(flavor.uses_mariadb_gtid(), maria_gtid, "mariadb_gtid for {banner}");
        assert_eq!(
            flavor.startup_session_stmts(),
            &[STMT_SET_NAMES_UTF8MB4, STMT_SET_TIME_ZONE_UTC, STMT_STRIP_NO_BACKSLASH_ESCAPES]
        );

        let (port, _seen, h) = spawn_query_mock(banner, |_| MockReply::Ok);
        let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "u", None)).unwrap();
        assert_eq!(client.server_flavor(), expected);
        assert_eq!(client.is_mariadb(), maria_gtid);
        drop(client);
        h.join().unwrap();
    }
}

// ---------------------------------------------------------------------------
// 2. Resilient Split Startup Statements on Restricted Proxies
// ---------------------------------------------------------------------------

#[test]
fn split_startup_tolerates_restricted_oceanbase_polardb_and_mysql8_proxy() {
    // 2a. OceanBase receives individual statements directly and tolerates sql_mode / time_zone denials
    let (ob_port, ob_seen, ob_h) = spawn_query_mock("5.7.25-OceanBase_CE-v4.2.1.0", |sql| {
        if sql.starts_with("SET time_zone") {
            MockReply::Err(1298, "Unknown or incorrect time zone".into())
        } else if sql.starts_with("SET sql_mode") {
            MockReply::Err(1227, "Access denied; restricted OceanBase proxy".into())
        } else if sql == "SELECT @@sql_mode" {
            MockReply::Rows(vec!["@@sql_mode".into()], vec![vec![Some("STRICT_TRANS_TABLES".into())]])
        } else if sql == "SELECT 1" {
            MockReply::Rows(vec!["1".into()], vec![vec![Some("1".into())]])
        } else {
            MockReply::Ok
        }
    });
    let mut ob_client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", ob_port, "ob", None)).unwrap();
    assert_eq!(ob_client.server_flavor(), MysqlServerFlavor::OceanBase);
    assert!(!ob_client.no_backslash_escapes());
    let qr = ob_client.query("SELECT 1").unwrap();
    assert_eq!(qr.rows[0][0].as_deref(), Some(b"1".as_slice()));
    drop(ob_client);
    ob_h.join().unwrap();
    let ob_stmts = ob_seen.lock().unwrap().clone();
    assert_eq!(
        ob_stmts,
        vec![
            STMT_SET_NAMES_UTF8MB4,
            STMT_SET_TIME_ZONE_UTC,
            STMT_STRIP_NO_BACKSLASH_ESCAPES,
            "SELECT @@sql_mode",
            "SELECT 1",
        ]
    );

    // 2b. PolarDB receives individual statements directly and tolerates read-only sql_mode error
    let (pb_port, pb_seen, pb_h) = spawn_query_mock("8.0.2-X-Cluster-8.4.19", |sql| {
        if sql.starts_with("SET sql_mode") {
            MockReply::Err(1238, "Variable 'sql_mode' is read only on proxy".into())
        } else if sql == "SELECT @@sql_mode" {
            MockReply::Rows(vec!["@@sql_mode".into()], vec![vec![Some("".into())]])
        } else {
            MockReply::Ok
        }
    });
    let pb_client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", pb_port, "pb", None)).unwrap();
    assert_eq!(pb_client.server_flavor(), MysqlServerFlavor::PolarDb);
    assert!(!pb_client.no_backslash_escapes());
    drop(pb_client);
    pb_h.join().unwrap();
    assert_eq!(
        *pb_seen.lock().unwrap(),
        vec![
            STMT_SET_NAMES_UTF8MB4,
            STMT_SET_TIME_ZONE_UTC,
            STMT_STRIP_NO_BACKSLASH_ESCAPES,
            "SELECT @@sql_mode",
        ]
    );

    // 2c. MySQL 8 behind restricted proxy rejects combined SET -> auto-falls back to 3 split statements
    let (m8_port, m8_seen, m8_h) = spawn_query_mock("8.0.36-proxy", |sql| {
        if sql == STMT_COMBINED_STARTUP {
            MockReply::Err(1064, "proxy does not allow chained SET NAMES".into())
        } else if sql.starts_with("SET sql_mode") {
            MockReply::Err(1227, "proxy forbids SET sql_mode".into())
        } else if sql == "SELECT @@sql_mode" {
            MockReply::Rows(
                vec!["@@sql_mode".into()],
                vec![vec![Some("STRICT_TRANS_TABLES,NO_BACKSLASH_ESCAPES".into())]],
            )
        } else {
            MockReply::Ok
        }
    });
    let m8_client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", m8_port, "u", None)).unwrap();
    assert_eq!(m8_client.server_flavor(), MysqlServerFlavor::Mysql8);
    assert!(m8_client.no_backslash_escapes());
    drop(m8_client);
    m8_h.join().unwrap();
    assert_eq!(
        *m8_seen.lock().unwrap(),
        vec![
            STMT_COMBINED_STARTUP,
            STMT_SET_NAMES_UTF8MB4,
            STMT_SET_TIME_ZONE_UTC,
            STMT_STRIP_NO_BACKSLASH_ESCAPES,
            "SELECT @@sql_mode",
        ]
    );

    // 2d. Fatal shutdown error (1053) during startup must NOT be swallowed
    let (fatal_port, _f_seen, fatal_h) = spawn_query_mock("5.7.25-OceanBase_CE-v4.2.1.0", |_| {
        MockReply::Err(1053, "Server shutdown in progress".into())
    });
    let err = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", fatal_port, "u", None)).err().unwrap();
    assert!(!is_tolerable_startup_server_error(&err));
    assert!(matches!(err, MysqlError::Server { code: 1053, .. }));
    fatal_h.join().unwrap();
}

// ---------------------------------------------------------------------------
// 3. MariaDB 10/11 GTID Fresh-Start Bootstrap & Commit-Only Advancement
// ---------------------------------------------------------------------------

#[test]
fn mariadb_fresh_start_seeds_gtid_current_pos_and_advances_strictly_on_commit() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let queries = Arc::new(Mutex::new(Vec::<String>::new()));
    let queries_srv = Arc::clone(&queries);

    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        send_handshake_and_auth_ok(&mut s, "11.4.2-MariaDB-ubu2404");
        while let Some((_seq, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
                queries_srv.lock().unwrap().push(sql.clone());
                if sql == "SELECT @@sql_mode" {
                    write_result_set(&mut s, &["@@sql_mode"], &[vec![Some("STRICT_TRANS_TABLES")]]);
                } else if sql == "SELECT @@global.gtid_current_pos" {
                    write_result_set(&mut s, &["@@global.gtid_current_pos"], &[vec![Some("0-1-42,1-2-7")]]);
                } else {
                    write_pkt(&mut s, 1, &ok_pkt());
                }
            } else if pkt[0] == 0x12 {
                // Verify blocking COM_BINLOG_DUMP("", 4)
                let pos = u32::from_le_bytes([pkt[1], pkt[2], pkt[3], pkt[4]]);
                let flags = u16::from_le_bytes([pkt[5], pkt[6]]);
                assert_eq!(pos, 4);
                assert_eq!(flags, 0x0000);
                assert!(pkt[11..].is_empty(), "MariaDB GTID dump filename must be empty");

                // Txn 1 (0-7-43): GTID_EVENT -> ROLLBACK (must NOT advance executed_mariadb_gtids!)
                let mut g1 = Vec::new();
                g1.extend_from_slice(&43u64.to_le_bytes());
                g1.extend_from_slice(&0u32.to_le_bytes());
                g1.push(0x00); // transactional
                write_pkt(&mut s, 1, &wrap_binlog_ev(0xA2, 7, 120, &g1));

                let mut qrb = vec![0u8; 13];
                qrb.push(0);
                qrb.extend_from_slice(b"ROLLBACK");
                write_pkt(&mut s, 2, &wrap_binlog_ev(2, 7, 160, &qrb));

                // Txn 2 (0-7-44): GTID_EVENT -> XID_EVENT (MUST advance strictly on commit!)
                let mut g2 = Vec::new();
                g2.extend_from_slice(&44u64.to_le_bytes());
                g2.extend_from_slice(&0u32.to_le_bytes());
                g2.push(0x00);
                write_pkt(&mut s, 3, &wrap_binlog_ev(0xA2, 7, 200, &g2));
                write_pkt(&mut s, 4, &wrap_binlog_ev(16, 7, 240, &88u64.to_le_bytes()));
                try_write_pkt(&mut s, 5, &[0xFE, 0, 0, 2, 0]); // EOF
                break;
            }
        }
    });

    let cfg = MysqlClientConfig::new("127.0.0.1", port, "repl", None);
    let client = MysqlWireClient::connect(&cfg).unwrap();
    assert_eq!(client.server_flavor(), MysqlServerFlavor::MariaDb);

    // Fresh start: empty cursor, use_gtid = true
    let mut stream = MysqlBinlogStream::new(client, 500, MysqlBinlogCursor::default())
        .with_edge_options(Vec::new(), true, Vec::new(), 0, Duration::from_millis(50));

    // Txn 1 Begin -> cursor must STILL be seeded baseline "0-1-42,1-2-7"
    let ev1 = stream.next_event().unwrap();
    assert!(matches!(ev1, Some(CdcEvent::Begin { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-1-42,1-2-7"));
    assert_eq!(stream.decoder().executed_mariadb_gtids().to_text(), "0-1-42,1-2-7");

    // Txn 1 Rollback -> Abort; cursor MUST NOT include 0-7-43
    let ev2 = stream.next_event().unwrap();
    assert!(matches!(ev2, Some(CdcEvent::Abort { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-1-42,1-2-7"));

    // Txn 2 Begin -> cursor STILL "0-1-42,1-2-7" before XID commit
    let ev3 = stream.next_event().unwrap();
    assert!(matches!(ev3, Some(CdcEvent::Begin { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-1-42,1-2-7"));

    // Txn 2 Commit -> domain 0 advances to 0-7-44 while preserving domain 1 (1-2-7)!
    let ev4 = stream.next_event().unwrap();
    assert!(matches!(ev4, Some(CdcEvent::Commit { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-7-44,1-2-7"));
    assert_eq!(stream.decoder().executed_mariadb_gtids().to_text(), "0-7-44,1-2-7");

    srv.join().unwrap();

    // Verify exact ordering: SELECT @@global.gtid_current_pos BEFORE SET @slave_connect_state = '0-1-42,1-2-7'
    let qs = queries.lock().unwrap();
    let seed_idx = qs.iter().position(|q| q == "SELECT @@global.gtid_current_pos").expect("must seed gtid_current_pos");
    let cap_idx = qs.iter().position(|q| q == "SET @mariadb_slave_capability = 4").expect("must set capability=4");
    let state_idx = qs
        .iter()
        .position(|q| q == "SET @slave_connect_state = '0-1-42,1-2-7'")
        .expect("must set @slave_connect_state from seeded gtid_current_pos");
    assert!(seed_idx < cap_idx && cap_idx < state_idx);
}

#[test]
fn mariadb_fresh_start_with_empty_gtid_current_pos_still_sets_slave_connect_state() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let saw_empty_state = Arc::new(Mutex::new(false));
    let saw_srv = Arc::clone(&saw_empty_state);

    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        send_handshake_and_auth_ok(&mut s, "10.11.8-MariaDB");
        while let Some((_seq, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]);
                if sql == "SELECT @@sql_mode" {
                    write_result_set(&mut s, &["@@sql_mode"], &[vec![Some("STRICT_TRANS_TABLES")]]);
                } else if sql == "SELECT @@global.gtid_current_pos" {
                    write_result_set(&mut s, &["@@global.gtid_current_pos"], &[vec![Some("")]]);
                } else {
                    if sql == "SET @slave_connect_state = ''" {
                        *saw_srv.lock().unwrap() = true;
                    }
                    write_pkt(&mut s, 1, &ok_pkt());
                }
            } else if pkt[0] == 0x12 {
                try_write_pkt(&mut s, 1, &[0xFE, 0, 0, 2, 0]);
                break;
            }
        }
    });

    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "repl", None)).unwrap();
    let mut stream = MysqlBinlogStream::new(client, 501, MysqlBinlogCursor::default())
        .with_edge_options(Vec::new(), true, Vec::new(), 0, Duration::from_millis(50));
    assert!(stream.next_event().unwrap().is_none());
    srv.join().unwrap();
    assert!(*saw_empty_state.lock().unwrap(), "must send SET @slave_connect_state = '' on empty MariaDB server");
}

// ---------------------------------------------------------------------------
// 4. Non-InnoDB binlog_fence Fallback (TiDB / OceanBase / Restricted MySQL 8)
// ---------------------------------------------------------------------------

#[test]
fn binlog_fence_skips_innodb_trx_on_tidb_and_oceanbase_and_falls_back_on_denied_mysql8() {
    // 4a. TiDB: never queries information_schema.innodb_trx
    let (tidb_port, tidb_seen, tidb_h) = spawn_query_mock("8.0.11-TiDB-v8.1.0", |sql| match sql {
        "SELECT @@binlog_format, @@binlog_row_image" => {
            MockReply::Rows(vec!["f".into(), "i".into()], vec![vec![Some("ROW".into()), Some("FULL".into())]])
        }
        "SHOW BINARY LOG STATUS" | "SHOW MASTER STATUS" => MockReply::Rows(
            vec!["File".into(), "Position".into(), "Binlog_Do_DB".into(), "Binlog_Ignore_DB".into(), "Executed_Gtid_Set".into()],
            vec![vec![Some("tidb-bin.000001".into()), Some("128".into()), None, None, None]],
        ),
        _ if sql.contains("innodb_trx") => panic!("TiDB fence must NEVER query information_schema.innodb_trx"),
        _ => MockReply::Ok,
    });
    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", tidb_port, "u", None)).unwrap();
    let mut stream = MysqlBinlogStream::new(client, 10, MysqlBinlogCursor::default());
    let fence = stream.fence_cursor().unwrap();
    assert!(matches!(fence, CursorFence::DrainedWatermark { .. }));
    assert_eq!(stream.cursor().file, "tidb-bin.000001");
    assert_eq!(stream.cursor().pos, 128);
    drop(stream);
    tidb_h.join().unwrap();
    assert!(!tidb_seen.lock().unwrap().iter().any(|q| q.contains("innodb_trx")));

    // 4b. OceanBase: rejects @@binlog_row_image (1193) -> falls back to @@binlog_format + skips innodb_trx
    let (ob_port, ob_seen, ob_h) = spawn_query_mock("5.7.25-OceanBase_CE-v4.2.1.0", |sql| match sql {
        "SELECT @@binlog_format, @@binlog_row_image" => {
            MockReply::Err(1193, "Unknown system variable 'binlog_row_image'".into())
        }
        "SELECT @@binlog_format" => MockReply::Rows(vec!["f".into()], vec![vec![Some("ROW".into())]]),
        "SHOW BINARY LOG STATUS" => MockReply::Err(1064, "use SHOW MASTER STATUS".into()),
        "SHOW MASTER STATUS" => MockReply::Rows(
            vec!["File".into(), "Position".into()],
            vec![vec![Some("ob-bin.000003".into()), Some("512".into())]],
        ),
        _ if sql.contains("innodb_trx") => panic!("OceanBase fence must NEVER query information_schema.innodb_trx"),
        _ => MockReply::Ok,
    });
    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", ob_port, "u", None)).unwrap();
    let mut stream = MysqlBinlogStream::new(client, 11, MysqlBinlogCursor::default());
    let fence = stream.fence_cursor().unwrap();
    assert!(matches!(fence, CursorFence::DrainedWatermark { .. }));
    assert_eq!(stream.cursor().file, "ob-bin.000003");
    drop(stream);
    ob_h.join().unwrap();
    assert!(!ob_seen.lock().unwrap().iter().any(|q| q.contains("innodb_trx")));

    // 4c. Restricted MySQL 8: information_schema.innodb_trx returns 1227 (missing PROCESS) -> graceful fallback
    let (m8_port, m8_seen, m8_h) = spawn_query_mock("8.0.36", |sql| match sql {
        "SELECT @@binlog_format, @@binlog_row_image" => {
            MockReply::Rows(vec!["f".into(), "i".into()], vec![vec![Some("ROW".into()), Some("FULL".into())]])
        }
        "SELECT COUNT(*) FROM information_schema.innodb_trx" => {
            MockReply::Err(1227, "Access denied; you need the PROCESS privilege".into())
        }
        "SHOW BINARY LOG STATUS" => MockReply::Rows(
            vec!["File".into(), "Position".into()],
            vec![vec![Some("mysql-bin.000009".into()), Some("1024".into())]],
        ),
        _ => MockReply::Ok,
    });
    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", m8_port, "u", None)).unwrap();
    let mut stream = MysqlBinlogStream::new(client, 12, MysqlBinlogCursor::default());
    let fence = stream.fence_cursor().unwrap();
    assert!(matches!(fence, CursorFence::DrainedWatermark { .. }));
    assert_eq!(stream.cursor().file, "mysql-bin.000009");
    drop(stream);
    m8_h.join().unwrap();
    assert!(m8_seen.lock().unwrap().iter().any(|q| q.contains("innodb_trx")));
}

// ---------------------------------------------------------------------------
// 5. Cloud-Aware MySQL Source Doctor Matrix
// ---------------------------------------------------------------------------

#[test]
fn mysql_source_cloud_doctor_tidb_polardb_mariadb_and_oceanbase() {
    // 5a. TiDB + SnapshotThenCdc -> fail fast with actionable guidance
    let (p_tidb, _, h_tidb) = spawn_query_mock("8.0.11-TiDB-v8.1.0", |_| MockReply::Ok);
    let mut c_tidb = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p_tidb, "u", None)).unwrap();
    let mut checks = Vec::new();
    check_mysql_source_cloud(&make_mysql_job_spec(p_tidb, JobReadMode::SnapshotThenCdc), &mut c_tidb, &mut checks);
    let fail = find_check(&checks, "source.mysql.tidb_cdc");
    assert_eq!(fail.status, DoctorStatus::Fail);
    assert!(fail.detail.contains("TiCDC -> Kafka"));
    assert!(fail.fix_sql.as_deref().unwrap().contains("incremental_batch"));

    // TiDB + FullSnapshot -> healthy pass
    let mut snap_checks = Vec::new();
    check_mysql_source_cloud(&make_mysql_job_spec(p_tidb, JobReadMode::FullSnapshot), &mut c_tidb, &mut snap_checks);
    assert!(!snap_checks.iter().any(|c| c.status == DoctorStatus::Fail));
    assert_eq!(find_check(&snap_checks, "source.mysql.cloud.snapshot_fence").status, DoctorStatus::Pass);
    drop(c_tidb);
    h_tidb.join().unwrap();

    // 5b. PolarDB + CdcOnly with read_only=1, log_bin=0, STATEMENT/MINIMAL -> warn + fails with SQL fixes
    let (p_pb, _, h_pb) = spawn_query_mock("8.0.2-X-Cluster-8.4.19", |sql| match sql {
        "SELECT @@read_only" => MockReply::Rows(vec!["ro".into()], vec![vec![Some("1".into())]]),
        "SELECT @@log_bin" => MockReply::Rows(vec!["lb".into()], vec![vec![Some("0".into())]]),
        "SELECT @@binlog_format, @@binlog_row_image" => {
            MockReply::Rows(vec!["f".into(), "i".into()], vec![vec![Some("STATEMENT".into()), Some("MINIMAL".into())]])
        }
        _ => MockReply::Ok,
    });
    let mut c_pb = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p_pb, "u", None)).unwrap();
    let mut pb_checks = Vec::new();
    check_mysql_source_cloud(&make_mysql_job_spec(p_pb, JobReadMode::CdcOnly), &mut c_pb, &mut pb_checks);
    assert_eq!(find_check(&pb_checks, "source.mysql.polardb_read_only").status, DoctorStatus::Warn);
    assert_eq!(find_check(&pb_checks, "source.mysql.polardb_log_bin").status, DoctorStatus::Fail);
    let fmt_chk = find_check(&pb_checks, "source.mysql.cloud.binlog_format");
    assert_eq!(fmt_chk.status, DoctorStatus::Fail);
    assert_eq!(fmt_chk.fix_sql.as_deref(), Some("SET GLOBAL binlog_format = 'ROW';"));
    let img_chk = find_check(&pb_checks, "source.mysql.cloud.binlog_row_image");
    assert_eq!(img_chk.status, DoctorStatus::Fail);
    assert_eq!(img_chk.fix_sql.as_deref(), Some("SET GLOBAL binlog_row_image = 'FULL';"));
    drop(c_pb);
    h_pb.join().unwrap();

    // 5c. MariaDB + SnapshotThenCdc healthy -> verifies @@log_bin, @@global.gtid_current_pos, ROW/FULL
    let (p_md, _, h_md) = spawn_query_mock("11.4.2-MariaDB", |sql| match sql {
        "SELECT @@log_bin" => MockReply::Rows(vec!["lb".into()], vec![vec![Some("1".into())]]),
        "SELECT @@global.gtid_current_pos" => MockReply::Rows(vec!["g".into()], vec![vec![Some("0-1-99".into())]]),
        "SELECT @@binlog_format, @@binlog_row_image" => {
            MockReply::Rows(vec!["f".into(), "i".into()], vec![vec![Some("ROW".into()), Some("FULL".into())]])
        }
        _ => MockReply::Ok,
    });
    let mut c_md = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p_md, "u", None)).unwrap();
    let mut md_checks = Vec::new();
    check_mysql_source_cloud(&make_mysql_job_spec(p_md, JobReadMode::SnapshotThenCdc), &mut c_md, &mut md_checks);
    assert!(!md_checks.iter().any(|c| c.status == DoctorStatus::Fail));
    assert_eq!(find_check(&md_checks, "source.mysql.mariadb_log_bin").status, DoctorStatus::Pass);
    assert!(find_check(&md_checks, "source.mysql.mariadb_gtid").detail.contains("0-1-99"));
    assert_eq!(find_check(&md_checks, "source.mysql.cloud.binlog_format").status, DoctorStatus::Pass);
    assert_eq!(find_check(&md_checks, "source.mysql.cloud.binlog_row_image").status, DoctorStatus::Pass);
    drop(c_md);
    h_md.join().unwrap();
}

// ---------------------------------------------------------------------------
// 6. Cloud-Aware MySQL Sink Doctor Matrix (XA 2PC & Read-Only Checks)
// ---------------------------------------------------------------------------

#[test]
fn mysql_sink_cloud_doctor_xa_2pc_compatibility_and_read_only_checks() {
    let secret = "ephemeral_sink_pw_99";
    let scrub = move |s: String| s.replace(secret, "***");

    // 6a. TiDB + xa_2pc -> fail fast recommending single_txn_ledger
    let (p_tidb, _, h_tidb) = spawn_query_mock("8.0.11-TiDB-v8.1.0", |sql| match sql {
        "SELECT @@read_only" => MockReply::Rows(vec!["ro".into()], vec![vec![Some("0".into())]]),
        "SELECT @@super_read_only" => MockReply::Err(1193, "Unknown system variable".into()),
        _ => MockReply::Ok,
    });
    let mut checks = Vec::new();
    check_mysql_sink_cloud(
        "127.0.0.1", p_tidb, "sink_u", Some(secret), Some("app"), MysqlSinkCommitMode::Xa2Pc,
        2_000, 2_000, None, &mut checks, &scrub,
    );
    let xa = find_check(&checks, "sink.mysql.xa_2pc");
    assert_eq!(xa.status, DoctorStatus::Fail);
    assert!(xa.fix_sql.as_deref().unwrap().contains("single_txn_ledger"));
    h_tidb.join().unwrap();

    // 6b. MariaDB + xa_2pc healthy -> XA RECOVER passes
    let (p_md, _, h_md) = spawn_query_mock("11.4.2-MariaDB", |sql| match sql {
        "SELECT @@read_only" => MockReply::Rows(vec!["ro".into()], vec![vec![Some("0".into())]]),
        "SELECT @@super_read_only" => MockReply::Err(1193, "Unknown".into()),
        "XA RECOVER" => MockReply::Rows(vec!["formatID".into()], vec![]),
        _ => MockReply::Ok,
    });
    let mut md_checks = Vec::new();
    check_mysql_sink_cloud(
        "127.0.0.1", p_md, "sink_u", Some(secret), Some("app"), MysqlSinkCommitMode::Xa2Pc,
        2_000, 2_000, None, &mut md_checks, &scrub,
    );
    assert!(!md_checks.iter().any(|c| c.status == DoctorStatus::Fail));
    assert_eq!(find_check(&md_checks, "sink.mysql.xa_2pc").status, DoctorStatus::Pass);
    h_md.join().unwrap();

    // 6c. MySQL 8 + read_only=1 + XA RECOVER denied (1227) -> both fail with copy-paste fixes & scrubbed secret
    let (p_m8, _, h_m8) = spawn_query_mock("8.0.36", move |sql| match sql {
        "SELECT @@read_only" => MockReply::Rows(vec!["ro".into()], vec![vec![Some("1".into())]]),
        "SELECT @@super_read_only" => MockReply::Rows(vec!["sro".into()], vec![vec![Some("1".into())]]),
        "XA RECOVER" => MockReply::Err(1227, format!("Access denied for token {secret}; need XA_RECOVER_ADMIN")),
        _ => MockReply::Ok,
    });
    let mut m8_checks = Vec::new();
    check_mysql_sink_cloud(
        "127.0.0.1", p_m8, "sink_u", Some(secret), Some("app"), MysqlSinkCommitMode::Xa2Pc,
        2_000, 2_000, None, &mut m8_checks, &scrub,
    );
    assert_eq!(find_check(&m8_checks, "sink.mysql.read_only").status, DoctorStatus::Fail);
    assert_eq!(find_check(&m8_checks, "sink.mysql.super_read_only").status, DoctorStatus::Fail);
    let xa_fail = find_check(&m8_checks, "sink.mysql.xa_2pc");
    assert_eq!(xa_fail.status, DoctorStatus::Fail);
    assert!(!xa_fail.detail.contains(secret), "secret must be redacted");
    assert!(xa_fail.fix_sql.as_deref().unwrap().contains("XA_RECOVER_ADMIN"));
    h_m8.join().unwrap();
}

// ---------------------------------------------------------------------------
// 7. Doris & StarRocks FE Live Preflight Doctor (HTTP + MySQL + Failover)
// ---------------------------------------------------------------------------

fn spawn_mock_http_fe(
    expected_auth_hdr: Option<String>,
    routes: BTreeMap<String, (u16, String)>,
    max_requests: usize,
) -> (u16, Arc<Mutex<Vec<String>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen_paths = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = Arc::clone(&seen_paths);
    let h = thread::spawn(move || {
        for _ in 0..max_requests {
            let Ok((mut s, _)) = listener.accept() else { break };
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buf = [0u8; 4096];
            let Ok(n) = s.read(&mut buf) else { continue };
            if n == 0 {
                continue;
            }
            let req = String::from_utf8_lossy(&buf[..n]);
            let first_line = req.lines().next().unwrap_or("");
            let path = first_line.split_whitespace().nth(1).unwrap_or("/").to_string();
            seen_srv.lock().unwrap().push(path.clone());

            let auth_ok = expected_auth_hdr.as_deref().is_none_or(|exp| {
                req.lines().any(|l| l.eq_ignore_ascii_case(&format!("Authorization: {exp}")))
            });
            let (status, body) = if !auth_ok {
                (401u16, r#"{"msg":"unauthorized","code":401}"#.to_string())
            } else {
                routes.get(&path).cloned().unwrap_or((404, r#"{"msg":"not found"}"#.to_string()))
            };
            let reason = match status {
                200 => "OK",
                401 => "Unauthorized",
                404 => "Not Found",
                _ => "Error",
            };
            let resp = format!(
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
            let _ = s.flush();
        }
    });
    (port, seen_paths, h)
}

fn allocate_closed_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

#[test]
fn olap_fe_doctor_probes_http_bootstrap_health_auth_mysql_and_multi_fe_failover() {
    let secret = "olap_secret_token_42";
    let scrub = move |s: String| s.replace(secret, "***");
    let expected_basic = format!(
        "Basic {}",
        deltaring_connectors::auth_crypto::base64_encode(format!("admin:{secret}").as_bytes())
    );

    // 7a. StarRocks Sink FE: /api/bootstrap 200 OK + FE MySQL SELECT 1
    let mut sr_routes = BTreeMap::new();
    sr_routes.insert("/api/bootstrap".into(), (200, r#"{"status":"OK","queryPort":9030}"#.into()));
    let (sr_http_port, sr_paths, h_sr_http) = spawn_mock_http_fe(Some(expected_basic.clone()), sr_routes, 1);
    let (sr_my_port, _, h_sr_my) = spawn_query_mock("8.0.33", |sql| {
        if sql == "SELECT 1" {
            MockReply::Rows(vec!["1".into()], vec![vec![Some("1".into())]])
        } else {
            MockReply::Ok
        }
    });
    let mut sr_checks = Vec::new();
    check_olap_sink_fe(
        "starrocks",
        &format!("http://127.0.0.1:{sr_http_port}"),
        Some(sr_my_port),
        "admin",
        Some(secret),
        "analytics",
        2_000,
        2_000,
        None,
        &mut sr_checks,
        &scrub,
    );
    assert!(!sr_checks.iter().any(|c| c.status == DoctorStatus::Fail), "checks={sr_checks:#?}");
    assert_eq!(find_check(&sr_checks, "sink.starrocks.fe_http").status, DoctorStatus::Pass);
    assert_eq!(find_check(&sr_checks, "sink.starrocks.fe_mysql").status, DoctorStatus::Pass);
    h_sr_http.join().unwrap();
    h_sr_my.join().unwrap();
    assert_eq!(*sr_paths.lock().unwrap(), vec!["/api/bootstrap"]);

    // 7b. Doris Sink FE: /api/bootstrap 404 -> fallback to /api/health 200 OK + multi-FE failover (dead primary + live backup)
    let dead_port = allocate_closed_port();
    let mut doris_routes = BTreeMap::new();
    doris_routes.insert("/api/health".into(), (200, r#"{"msg":"success","code":0,"data":{"online_backend_num":3}}"#.into()));
    let (d_http_port, d_paths, h_d_http) = spawn_mock_http_fe(Some(expected_basic.clone()), doris_routes, 2);
    let mut d_checks = Vec::new();
    check_olap_sink_fe(
        "doris",
        &format!("http://127.0.0.1:{dead_port},http://127.0.0.1:{d_http_port}"),
        None,
        "admin",
        Some(secret),
        "analytics",
        500,
        500,
        None,
        &mut d_checks,
        &scrub,
    );
    assert_eq!(find_check(&d_checks, "sink.doris.fe_http").status, DoctorStatus::Pass);
    assert_eq!(find_check(&d_checks, "sink.doris.fe_http_failover").status, DoctorStatus::Warn);
    h_d_http.join().unwrap();
    assert_eq!(*d_paths.lock().unwrap(), vec!["/api/bootstrap", "/api/health"]);

    // 7c. Doris Sink FE auth rejection (401) -> fails cleanly
    let (auth_port, _, h_auth) = spawn_mock_http_fe(Some(expected_basic), BTreeMap::new(), 1);
    let mut auth_checks = Vec::new();
    check_olap_sink_fe(
        "doris",
        &format!("http://127.0.0.1:{auth_port}"),
        None,
        "admin",
        Some("wrong_password"),
        "analytics",
        1_000,
        1_000,
        None,
        &mut auth_checks,
        &scrub,
    );
    let auth_fail = find_check(&auth_checks, "sink.doris.fe_http");
    assert_eq!(auth_fail.status, DoctorStatus::Fail);
    assert!(auth_fail.detail.contains("401"));
    h_auth.join().unwrap();

    // 7d. Doris Source FE MySQL multi-FE failover (dead primary + live backup -> Pass + Warn)
    let dead_my_port = allocate_closed_port();
    let (live_my_port, _, h_live_my) = spawn_query_mock("5.7.99", |sql| {
        if sql == "SELECT 1" {
            MockReply::Rows(vec!["1".into()], vec![vec![Some("1".into())]])
        } else {
            MockReply::Ok
        }
    });
    let src_cfg = OlapSourceConfig {
        fe_mysql_addr: format!("127.0.0.1:{dead_my_port}"),
        failover_fe_mysql_addrs: vec![format!("127.0.0.1:{live_my_port}")],
        user: "admin".into(),
        password: Some(RedactedString::new(secret)),
        database: "analytics".into(),
        connect_timeout_ms: 500,
        io_timeout_ms: 500,
        tls: None,
    };
    let mut src_checks = Vec::new();
    check_olap_source_fe("doris", &src_cfg, &mut src_checks, &scrub);
    assert_eq!(find_check(&src_checks, "source.doris.fe_mysql").status, DoctorStatus::Pass);
    assert_eq!(find_check(&src_checks, "source.doris.fe_mysql_failover").status, DoctorStatus::Warn);
    h_live_my.join().unwrap();
}

#[test]
fn mariadb_failover_replays_uncommitted_txn_without_reseeding_gtid_current_pos() {
    // Primary MariaDB: seeds 0-1-42, commits 0-7-43, begins 0-7-44, then drops TCP abruptly.
    let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p1 = l1.local_addr().unwrap().port();
    let h1 = thread::spawn(move || {
        let (mut s, _) = l1.accept().unwrap();
        send_handshake_and_auth_ok(&mut s, "11.4.2-MariaDB");
        while let Some((_, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]);
                if sql == "SELECT @@sql_mode" {
                    write_result_set(&mut s, &["@@sql_mode"], &[vec![Some("STRICT_TRANS_TABLES")]]);
                } else if sql == "SELECT @@global.gtid_current_pos" {
                    write_result_set(&mut s, &["g"], &[vec![Some("0-1-42")]]);
                } else {
                    write_pkt(&mut s, 1, &ok_pkt());
                }
            } else if pkt[0] == 0x12 {
                let mut g1 = Vec::new();
                g1.extend_from_slice(&43u64.to_le_bytes());
                g1.extend_from_slice(&0u32.to_le_bytes());
                g1.push(0x00);
                write_pkt(&mut s, 1, &wrap_binlog_ev(0xA2, 7, 100, &g1));
                write_pkt(&mut s, 2, &wrap_binlog_ev(16, 7, 140, &11u64.to_le_bytes()));

                let mut g2 = Vec::new();
                g2.extend_from_slice(&44u64.to_le_bytes());
                g2.extend_from_slice(&0u32.to_le_bytes());
                g2.push(0x00);
                write_pkt(&mut s, 3, &wrap_binlog_ev(0xA2, 7, 180, &g2));
                // Drop TCP mid-transaction before XID!
                break;
            }
        }
    });

    // Failover MariaDB replica: must receive @slave_connect_state = '0-7-43' (NOT re-seed!) and replay 0-7-44.
    let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let p2 = l2.local_addr().unwrap().port();
    let replica_queries = Arc::new(Mutex::new(Vec::<String>::new()));
    let rq_srv = Arc::clone(&replica_queries);
    let h2 = thread::spawn(move || {
        // Accept dump connection (+ optional sibling metadata connection opened on failover)
        let (mut s, _) = l2.accept().unwrap();
        send_handshake_and_auth_ok(&mut s, "11.4.2-MariaDB");
        let l2_bg = l2;
        let sibling_h = thread::spawn(move || {
            let _ = l2_bg.set_nonblocking(false);
            if let Ok((mut ms, _)) = l2_bg.accept() {
                send_handshake_and_auth_ok(&mut ms, "11.4.2-MariaDB");
                while let Some((_, pkt)) = read_pkt(&mut ms) {
                    if pkt.first() == Some(&0x03) {
                        if &pkt[1..] == b"SELECT @@sql_mode" {
                            write_result_set(&mut ms, &["@@sql_mode"], &[vec![Some("STRICT_TRANS_TABLES")]]);
                        } else {
                            write_pkt(&mut ms, 1, &ok_pkt());
                        }
                    }
                }
            }
        });
        while let Some((_, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
                rq_srv.lock().unwrap().push(sql.clone());
                if sql == "SELECT @@sql_mode" {
                    write_result_set(&mut s, &["@@sql_mode"], &[vec![Some("STRICT_TRANS_TABLES")]]);
                } else {
                    write_pkt(&mut s, 1, &ok_pkt());
                }
            } else if pkt[0] == 0x12 {
                let mut g2 = Vec::new();
                g2.extend_from_slice(&44u64.to_le_bytes());
                g2.extend_from_slice(&0u32.to_le_bytes());
                g2.push(0x00);
                let mut burst = encode_mysql_pkt(1, &wrap_binlog_ev(0xA2, 7, 180, &g2));
                burst.extend_from_slice(&encode_mysql_pkt(2, &wrap_binlog_ev(16, 7, 220, &12u64.to_le_bytes())));
                burst.extend_from_slice(&encode_mysql_pkt(3, &[0xFE, 0, 0, 2, 0]));
                let _ = s.write_all(&burst);
                let _ = s.flush();
                break;
            }
        }
        drop(s);
        let _ = sibling_h.join();
    });

    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p1, "repl", None)).unwrap();
    let mut stream = MysqlBinlogStream::new(client, 600, MysqlBinlogCursor::default()).with_edge_options(
        vec![format!("127.0.0.1:{p2}")],
        true,
        Vec::new(),
        2,
        Duration::from_millis(20),
    );

    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-7-43"));

    // Begin for uncommitted 0-7-44 on primary
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-7-43"));

    // Next poll sees primary TCP drop -> fails over to p2 -> emits Abort for uncommitted 0-7-44!
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Abort { .. })));
    assert_eq!(stream.active_endpoint().1, p2);
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-7-43"));

    // Replayed 0-7-44 from replica commits cleanly!
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Begin { .. })));
    assert!(matches!(stream.next_event().unwrap(), Some(CdcEvent::Commit { .. })));
    assert_eq!(stream.cursor().gtid.as_deref(), Some("0-7-44"));
    drop(stream);
    h1.join().unwrap();
    h2.join().unwrap();

    let rqs = replica_queries.lock().unwrap();
    assert!(!rqs.iter().any(|q| q.contains("gtid_current_pos")), "failover must NOT re-seed from replica gtid_current_pos");
    assert!(rqs.iter().any(|q| q == "SET @slave_connect_state = '0-7-43'"));
}

#[test]
fn olap_fe_doctor_rejects_unhealthy_json_and_reports_all_dead_endpoints() {
    let scrub = |s: String| s;

    // 1. Doris HTTP 200 with non-zero code -> Fail
    let mut r_doris = BTreeMap::new();
    r_doris.insert("/api/bootstrap".into(), (200, r#"{"code":500,"msg":"metadata not ready"}"#.into()));
    let (p_d, _, h_d) = spawn_mock_http_fe(None, r_doris, 1);
    let mut checks_d = Vec::new();
    check_olap_sink_fe("doris", &format!("http://127.0.0.1:{p_d}"), None, "root", None, "db", 1_000, 1_000, None, &mut checks_d, &scrub);
    let fd = find_check(&checks_d, "sink.doris.fe_http");
    assert_eq!(fd.status, DoctorStatus::Fail);
    assert!(fd.detail.contains("metadata not ready"));
    h_d.join().unwrap();

    // 2. StarRocks HTTP 200 with status=FAILED -> Fail
    let mut r_sr = BTreeMap::new();
    r_sr.insert("/api/bootstrap".into(), (200, r#"{"status":"FAILED","msg":"journal lagging"}"#.into()));
    let (p_sr, _, h_sr) = spawn_mock_http_fe(None, r_sr, 1);
    let mut checks_sr = Vec::new();
    check_olap_sink_fe("starrocks", &format!("http://127.0.0.1:{p_sr}"), None, "root", None, "db", 1_000, 1_000, None, &mut checks_sr, &scrub);
    let fsr = find_check(&checks_sr, "sink.starrocks.fe_http");
    assert_eq!(fsr.status, DoctorStatus::Fail);
    assert!(fsr.detail.contains("journal lagging"));
    h_sr.join().unwrap();

    // 3. All StarRocks Source FE MySQL endpoints dead -> Fail with actionable hint
    let dead1 = allocate_closed_port();
    let dead2 = allocate_closed_port();
    let cfg = OlapSourceConfig {
        fe_mysql_addr: format!("127.0.0.1:{dead1}"),
        failover_fe_mysql_addrs: vec![format!("127.0.0.1:{dead2}")],
        user: "analyst".into(),
        password: None,
        database: "warehouse".into(),
        connect_timeout_ms: 400,
        io_timeout_ms: 400,
        tls: None,
    };
    let mut dead_checks = Vec::new();
    check_olap_source_fe("starrocks", &cfg, &mut dead_checks, &scrub);
    let fail = find_check(&dead_checks, "source.starrocks.fe_mysql");
    assert_eq!(fail.status, DoctorStatus::Fail);
    assert!(fail.fix_sql.as_deref().unwrap().contains("9030"));
}

#[test]
fn mysql_source_and_sink_cloud_doctor_additional_branches() {
    let scrub = |s: String| s;

    // OceanBase streaming -> warns about obbinlog + checks binlog_format
    let (p_ob, _, h_ob) = spawn_query_mock("5.7.25-OceanBase_CE-v4.2.1.0", |sql| match sql {
        "SELECT @@binlog_format, @@binlog_row_image" => MockReply::Err(1193, "unknown".into()),
        "SELECT @@binlog_format" => MockReply::Rows(vec!["f".into()], vec![vec![Some("ROW".into())]]),
        "SELECT @@binlog_row_image" => MockReply::Err(1193, "unknown".into()),
        _ => MockReply::Ok,
    });
    let mut c_ob = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p_ob, "ob", None)).unwrap();
    let mut ob_checks = Vec::new();
    check_mysql_source_cloud(&make_mysql_job_spec(p_ob, JobReadMode::SnapshotThenCdc), &mut c_ob, &mut ob_checks);
    assert_eq!(find_check(&ob_checks, "source.mysql.oceanbase_cdc").status, DoctorStatus::Warn);
    assert_eq!(find_check(&ob_checks, "source.mysql.cloud.binlog_format").status, DoctorStatus::Pass);
    drop(c_ob);
    h_ob.join().unwrap();

    // MariaDB empty gtid_current_pos + binlog_row_image=NOBLOB -> warnings, zero fails
    let (p_md, _, h_md) = spawn_query_mock("10.11.8-MariaDB", |sql| match sql {
        "SELECT @@log_bin" => MockReply::Rows(vec!["lb".into()], vec![vec![Some("ON".into())]]),
        "SELECT @@global.gtid_current_pos" => MockReply::Rows(vec!["g".into()], vec![vec![Some("".into())]]),
        "SELECT @@binlog_format, @@binlog_row_image" => {
            MockReply::Rows(vec!["f".into(), "i".into()], vec![vec![Some("ROW".into()), Some("NOBLOB".into())]])
        }
        _ => MockReply::Ok,
    });
    let mut c_md = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p_md, "m", None)).unwrap();
    let mut md_checks = Vec::new();
    check_mysql_source_cloud(&make_mysql_job_spec(p_md, JobReadMode::CdcOnly), &mut c_md, &mut md_checks);
    assert!(!md_checks.iter().any(|c| c.status == DoctorStatus::Fail));
    assert_eq!(find_check(&md_checks, "source.mysql.mariadb_gtid").status, DoctorStatus::Warn);
    assert_eq!(find_check(&md_checks, "source.mysql.cloud.binlog_row_image").status, DoctorStatus::Warn);
    drop(c_md);
    h_md.join().unwrap();

    // TiDB Sink with single_txn_ledger -> healthy Pass
    let (p_tidb, _, h_tidb) = spawn_query_mock("8.0.11-TiDB-v8.1.0", |sql| match sql {
        "SELECT @@read_only" => MockReply::Rows(vec!["ro".into()], vec![vec![Some("0".into())]]),
        "SELECT @@super_read_only" => MockReply::Err(1193, "unknown".into()),
        _ => MockReply::Ok,
    });
    let mut tidb_sink_checks = Vec::new();
    check_mysql_sink_cloud(
        "127.0.0.1", p_tidb, "sink_u", None, Some("app"), MysqlSinkCommitMode::SingleTxnLedger,
        1_000, 1_000, None, &mut tidb_sink_checks, &scrub,
    );
    assert!(!tidb_sink_checks.iter().any(|c| c.status == DoctorStatus::Fail));
    assert_eq!(find_check(&tidb_sink_checks, "sink.mysql.commit_mode").status, DoctorStatus::Pass);
    h_tidb.join().unwrap();
}

#[test]
fn p0_p1_mysql_regressions_mariadb_file_pos_innodb_timeout_xa_gtid_and_fe_http_norm() {
    // 1. MariaDB with explicit file/pos and gtid: None MUST use COM_BINLOG_DUMP(file, pos), NOT @@global.gtid_current_pos!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let saw_dump_file = Arc::new(Mutex::new(String::new()));
    let saw_gtid_seed = Arc::new(Mutex::new(false));
    let (f_srv, g_srv) = (Arc::clone(&saw_dump_file), Arc::clone(&saw_gtid_seed));
    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        send_handshake_and_auth_ok(&mut s, "11.4.2-MariaDB");
        while let Some((_seq, pkt)) = read_pkt(&mut s) {
            if pkt[0] == 0x03 {
                let sql = String::from_utf8_lossy(&pkt[1..]);
                if sql == "SELECT @@sql_mode" {
                    write_result_set(&mut s, &["@@sql_mode"], &[vec![Some("STRICT_TRANS_TABLES")]]);
                    continue;
                }
                if sql.contains("gtid_current_pos") { *g_srv.lock().unwrap() = true; }
                write_pkt(&mut s, 1, &ok_pkt());
            } else if pkt[0] == 0x12 {
                let pos = u32::from_le_bytes([pkt[1], pkt[2], pkt[3], pkt[4]]);
                assert_eq!(pos, 1234);
                *f_srv.lock().unwrap() = String::from_utf8_lossy(&pkt[11..]).into_owned();
                try_write_pkt(&mut s, 1, &[0xFE, 0, 0, 2, 0]);
                break;
            }
        }
    });
    let client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "repl", None)).unwrap();
    let cur = MysqlBinlogCursor { file: "mariadb-bin.000009".into(), pos: 1234, gtid: None };
    let mut stream = MysqlBinlogStream::new(client, 700, cur)
        .with_edge_options(Vec::new(), true, Vec::new(), 0, Duration::from_millis(50));
    assert!(stream.next_event().unwrap().is_none());
    srv.join().unwrap();
    assert_eq!(*saw_dump_file.lock().unwrap(), "mariadb-bin.000009");
    assert!(!*saw_gtid_seed.lock().unwrap(), "must not jump to @@global.gtid_current_pos when file/pos cursor has gtid=None");

    // 2. InnoDB drain timeout while active trx remain (> 0) MUST return Err instead of silent Ok!
    let (p_busy, _, h_busy) = spawn_query_mock("8.0.36", |sql| match sql {
        "SELECT @@binlog_format, @@binlog_row_image" => {
            MockReply::Rows(vec!["f".into(), "i".into()], vec![vec![Some("ROW".into()), Some("FULL".into())]])
        }
        "SHOW BINARY LOG STATUS" | "SHOW MASTER STATUS" => MockReply::Rows(
            vec!["File".into(), "Position".into(), "Binlog_Do_DB".into(), "Binlog_Ignore_DB".into(), "Executed_Gtid_Set".into()],
            vec![vec![Some("bin.001".into()), Some("4".into()), Some("".into()), Some("".into()), Some("".into())]],
        ),
        s if s.contains("information_schema.innodb_trx") => {
            MockReply::Rows(vec!["c".into()], vec![vec![Some("3".into())]])
        }
        _ => MockReply::Ok,
    });
    let c_busy = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p_busy, "r", None)).unwrap();
    let mut s_busy = MysqlBinlogStream::new(c_busy, 701, MysqlBinlogCursor::default());
    assert!(s_busy.fence_cursor().is_err(), "fence_cursor must fail if active InnoDB txns never drain");
    drop(s_busy);
    h_busy.join().unwrap();

    // 3. XA_PREPARE / XA_ROLLBACK / filtered standalone GTIDs + XaCommit post-commit cursor + STMT_END_F!
    let uuid = "11111111-1111-1111-1111-111111111111";
    let uuid_bytes: [u8; 16] = [0x11; 16];
    let mk_gtid = |gno: i64| -> Vec<u8> {
        let mut b = vec![0u8];
        b.extend_from_slice(&uuid_bytes);
        b.extend_from_slice(&gno.to_le_bytes());
        b
    };
    let mk_query = |q: &str| -> Vec<u8> {
        let mut b = vec![0u8; 13];
        b.push(0); // db NUL
        b.extend_from_slice(q.as_bytes());
        b
    };
    let mut dec = deltaring_connectors::MysqlBinlogDecoder::new(MysqlBinlogCursor::default());
    // Seed empty PREVIOUS_GTIDS_EVENT (35) so synthetic decoder establishes known GTID baseline.
    let _ = dec.decode_event(&wrap_binlog_ev(35, 1, 80, &0u64.to_le_bytes())[1..]).unwrap();
    // 3a. XA START -> XA END -> XA PREPARE (gno=1) parks gno=1 until XA COMMIT/ROLLBACK
    let _ = dec.decode_event(&wrap_binlog_ev(33, 1, 100, &mk_gtid(1))[1..]).unwrap();
    let _ = dec.decode_event(&wrap_binlog_ev(2, 1, 120, &mk_query("XA START 'x1'"))[1..]).unwrap();
    let _ = dec.decode_event(&wrap_binlog_ev(2, 1, 140, &mk_query("XA END 'x1'"))[1..]).unwrap();
    let _ = dec.decode_event(&wrap_binlog_ev(2, 1, 160, &mk_query("XA PREPARE 'x1'"))[1..]).unwrap();
    assert!(dec.executed_mysql_gtids().is_empty(), "XA PREPARE must park GTID until XA COMMIT/ROLLBACK");
    // 3b. XA COMMIT 'x1' (gno=2) merges parked :1 + commit :2 and emits Commit with POST-commit cursor :1-2!
    let _ = dec.decode_event(&wrap_binlog_ev(33, 1, 180, &mk_gtid(2))[1..]).unwrap();
    let _ = dec.decode_event(&wrap_binlog_ev(2, 1, 200, &mk_query("XA COMMIT 'x1'"))[1..]).unwrap();
    assert_eq!(dec.executed_mysql_gtids().to_text(), format!("{uuid}:1-2"));
    assert_eq!(dec.cursor.gtid.as_deref(), Some(format!("{uuid}:1-2").as_str()));
    // 3c. XA ROLLBACK 'x2' (gno=3) records gno=3 without GTID hole!
    let _ = dec.decode_event(&wrap_binlog_ev(33, 1, 220, &mk_gtid(3))[1..]).unwrap();
    let _ = dec.decode_event(&wrap_binlog_ev(2, 1, 240, &mk_query("XA ROLLBACK 'x2'"))[1..]).unwrap();
    assert_eq!(dec.executed_mysql_gtids().to_text(), format!("{uuid}:1-3"));
    // 3d. Filtered standalone ROWS_EVENT (unregistered table_id=999): first chunk flags=0 must NOT commit gno=4; second chunk STMT_END_F (flags=1) MUST commit gno=4!
    let _ = dec.decode_event(&wrap_binlog_ev(33, 1, 260, &mk_gtid(4))[1..]).unwrap();
    let mut r_mid = vec![0u8; 10];
    r_mid[..6].copy_from_slice(&999u64.to_le_bytes()[..6]);
    r_mid[6..8].copy_from_slice(&0u16.to_le_bytes()); // flags = 0 (not STMT_END_F)
    let _ = dec.decode_event(&wrap_binlog_ev(30, 1, 280, &r_mid)[1..]).unwrap();
    assert_eq!(dec.executed_mysql_gtids().to_text(), format!("{uuid}:1-3"), "must not commit standalone GTID before STMT_END_F");
    let mut r_end = r_mid.clone();
    r_end[6..8].copy_from_slice(&1u16.to_le_bytes()); // flags = STMT_END_F
    let _ = dec.decode_event(&wrap_binlog_ev(30, 1, 300, &r_end)[1..]).unwrap();
    assert_eq!(dec.executed_mysql_gtids().to_text(), format!("{uuid}:1-4"), "STMT_END_F must commit standalone GTID without hole");

    // 4. doctor_cloud check_olap_sink_fe with bare host:port (no http:// prefix) derives FE MySQL host cleanly!
    let (p_fe_my, _, h_fe_my) = spawn_query_mock("5.1.0-StarRocks", |_| MockReply::Ok);
    let mut fe_routes = BTreeMap::new();
    fe_routes.insert("/api/bootstrap".into(), (200, r#"{"status":"OK","msg":"Success"}"#.into()));
    let (p_fe_http, _, h_fe_http) = spawn_mock_http_fe(None, fe_routes, 1);
    let mut olap_checks = Vec::new();
    let scrub = |s: String| s;
    check_olap_sink_fe(
        "starrocks",
        &format!("127.0.0.1:{p_fe_http}"),
        Some(p_fe_my),
        "root",
        None,
        "db",
        1_000,
        1_000,
        None,
        &mut olap_checks,
        &scrub,
    );
    assert_eq!(find_check(&olap_checks, "sink.starrocks.fe_http").status, DoctorStatus::Pass);
    assert_eq!(find_check(&olap_checks, "sink.starrocks.fe_mysql").status, DoctorStatus::Pass);
    h_fe_http.join().unwrap();
    h_fe_my.join().unwrap();
}

#[test]
fn mariadb_v1_row_events_and_xa_prepare_event_38_disconnect_replay() {
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{CdcEvent, RowKind, TableId};
    use deltaring_connectors::mysql::MysqlBinlogDecoder;
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8View, true),
    ]));
    let tid = TableId::new("mdb", "items");
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor {
        file: "mariadb-bin.000001".into(),
        pos: 4,
        gtid: None,
    });
    dec.register_table_schema(tid.clone(), Arc::clone(&schema));
    dec.set_checksum_crc32(true);

    // Helper: TABLE_MAP_EVENT (19) for mdb.items (table_id=5, BIGINT + VARCHAR(255))
    let mut tm_body = Vec::new();
    tm_body.extend_from_slice(&[5, 0, 0, 0, 0, 0, 0, 0]);
    tm_body.push(3); tm_body.extend_from_slice(b"mdb\0");
    tm_body.push(5); tm_body.extend_from_slice(b"items\0");
    tm_body.push(2); tm_body.extend_from_slice(&[8, 15]);
    tm_body.push(2); tm_body.extend_from_slice(&255u16.to_le_bytes());

    // 1. MariaDB GTID_LIST_EVENT (0xA3) baseline -> GTID_EVENT (0xA2, transactional flag=0) -> TABLE_MAP -> V1 WRITE(23) / UPDATE(24) / DELETE(25) -> XID(16)
    assert!(dec.decode_event(&wrap_binlog_ev(0xA3, 7, 90, &0u32.to_le_bytes())[1..]).unwrap().is_none());
    let mut mgtid = Vec::new();
    mgtid.extend_from_slice(&10u64.to_le_bytes()); // seq_no = 10
    mgtid.extend_from_slice(&0u32.to_le_bytes()); // domain_id = 0
    mgtid.push(0); // flags = 0 (transactional)
    let ev_beg = dec.decode_event(&wrap_binlog_ev(0xA2, 7, 100, &mgtid)[1..]).unwrap();
    assert!(matches!(ev_beg, Some(CdcEvent::Begin { .. })));
    assert!(dec.decode_event(&wrap_binlog_ev(19, 7, 140, &tm_body)[1..]).unwrap().is_none());

    // WRITE_ROWS_EVENT_V1 (23): 8B header, id=1, v="a"
    let mut w1 = vec![5, 0, 0, 0, 0, 0, 1, 0, 2, 0x03, 0x00];
    w1.extend_from_slice(&1i64.to_le_bytes());
    w1.push(1); w1.push(b'a');
    let ev_w = dec.decode_event(&wrap_binlog_ev(23, 7, 180, &w1)[1..]).unwrap().expect("V1 WRITE must emit Data");
    let CdcEvent::Data { batch: bw, .. } = ev_w else { panic!("expected Data"); };
    assert_eq!(bw.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::Insert as u8]);
    assert_eq!(bw.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1);
    assert_eq!(bw.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "a");

    // UPDATE_ROWS_EVENT_V1 (24): 8B header, (1, "a") -> (1, "b")
    let mut u1 = vec![5, 0, 0, 0, 0, 0, 1, 0, 2, 0x03, 0x03];
    u1.push(0x00); u1.extend_from_slice(&1i64.to_le_bytes()); u1.push(1); u1.push(b'a');
    u1.push(0x00); u1.extend_from_slice(&1i64.to_le_bytes()); u1.push(1); u1.push(b'b');
    let ev_u = dec.decode_event(&wrap_binlog_ev(24, 7, 220, &u1)[1..]).unwrap().expect("V1 UPDATE must emit Data");
    let CdcEvent::Data { batch: bu, .. } = ev_u else { panic!("expected Data"); };
    assert_eq!(bu.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]);
    assert_eq!(bu.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(1), "b");

    // DELETE_ROWS_EVENT_V1 (25): 8B header, (1, "b")
    let mut d1 = vec![5, 0, 0, 0, 0, 0, 1, 0, 2, 0x03, 0x00];
    d1.extend_from_slice(&1i64.to_le_bytes()); d1.push(1); d1.push(b'b');
    let ev_d = dec.decode_event(&wrap_binlog_ev(25, 7, 260, &d1)[1..]).unwrap().expect("V1 DELETE must emit Data");
    let CdcEvent::Data { batch: bd, .. } = ev_d else { panic!("expected Data"); };
    assert_eq!(bd.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::Delete as u8]);

    let ev_c = dec.decode_event(&wrap_binlog_ev(16, 7, 300, &99u64.to_le_bytes())[1..]).unwrap();
    assert!(matches!(ev_c, Some(CdcEvent::Commit { .. })));
    assert_eq!(dec.executed_mariadb_gtids().to_text(), "0-7-10");

    // 2. Binary XA_PREPARE_LOG_EVENT (38) two-phase + replay of XA START 'xa38' must emit exact 1x rows (no 2x!)
    let mut voq = deltaring_connector::VoqCoordinator::new(
        deltaring_connector::VoqConfig::default(),
        Arc::new(deltaring_state::MemStateStore::new()),
    ).unwrap();
    voq.register_table(tid.clone(), None);
    let mk_query = |q: &str| -> Vec<u8> {
        let mut b = vec![0u8; 13];
        b.push(0);
        b.extend_from_slice(q.as_bytes());
        b
    };
    let mk_xa_prep = |one_phase: u8, gid: &[u8]| -> Vec<u8> {
        let mut b = vec![one_phase];
        b.extend_from_slice(&1u32.to_le_bytes());
        b.extend_from_slice(&(gid.len() as u32).to_le_bytes());
        b.extend_from_slice(&0u32.to_le_bytes());
        b.extend_from_slice(gid);
        b
    };
    let mut w2 = vec![5, 0, 0, 0, 0, 0, 1, 0, 2, 0, 2, 0x03, 0x00];
    w2.extend_from_slice(&77i64.to_le_bytes());
    w2.push(2); w2.extend_from_slice(b"xa");

    let ev_b = dec.decode_event(&wrap_binlog_ev(2, 7, 320, &mk_query("XA START 'xa38'"))[1..]).unwrap().expect("XA Begin");
    let CdcEvent::Begin { xid: xa38_xid, .. } = ev_b else { panic!("expected Begin") };
    voq.ingest_event(ev_b).unwrap();
    let ev_d = dec.decode_event(&wrap_binlog_ev(30, 7, 360, &w2)[1..]).unwrap().expect("XA Data");
    assert!(matches!(ev_d, CdcEvent::Data { xid: Some(x), .. } if x == xa38_xid));
    voq.ingest_event(ev_d).unwrap();
    assert!(dec.decode_event(&wrap_binlog_ev(38, 7, 400, &mk_xa_prep(0, b"xa38"))[1..]).unwrap().is_none());
    // Replay XA START 'xa38' + WRITE_ROWS + XA_PREPARE (simulating file+pos re-seek!) -> suppressed (0 duplicates)!
    assert!(dec.decode_event(&wrap_binlog_ev(2, 7, 320, &mk_query("XA START 'xa38'"))[1..]).unwrap().is_none());
    assert!(dec.decode_event(&wrap_binlog_ev(30, 7, 360, &w2)[1..]).unwrap().is_none());
    assert!(dec.decode_event(&wrap_binlog_ev(38, 7, 400, &mk_xa_prep(0, b"xa38"))[1..]).unwrap().is_none());
    // XA COMMIT 'xa38' -> emits Commit(xa38_xid) and VoqCoordinator drains exact 1 Data batch (1 row), NOT 2!
    let ev_c38 = dec.decode_event(&wrap_binlog_ev(2, 7, 440, &mk_query("XA COMMIT 'xa38'"))[1..]).unwrap().expect("XA Commit");
    assert!(matches!(ev_c38, CdcEvent::Commit { xid, .. } if xid == xa38_xid));
    voq.ingest_event(ev_c38).unwrap();
    let drained_38 = voq.drain_ready_batches(&tid);
    let data_rows: usize = drained_38.iter().map(|(_, b)| b.batch.num_rows()).sum();
    assert_eq!(data_rows, 1, "replayed XA START must suppress duplicate replay, emitting 1 row (not 2)");

    // 3. One-phase XA_PREPARE_LOG_EVENT (38, one_phase=1) emits native Begin -> Data -> Commit!
    let b_1p = dec.decode_event(&wrap_binlog_ev(2, 7, 480, &mk_query("XA START 'xa1p'"))[1..]).unwrap().expect("1P Begin");
    let CdcEvent::Begin { xid: xa1p_xid, .. } = b_1p else { panic!("expected Begin") };
    let d_1p = dec.decode_event(&wrap_binlog_ev(30, 7, 520, &w2)[1..]).unwrap().expect("1P Data");
    assert!(matches!(d_1p, CdcEvent::Data { xid: Some(x), .. } if x == xa1p_xid));
    let c_1p = dec.decode_event(&wrap_binlog_ev(38, 7, 560, &mk_xa_prep(1, b"xa1p"))[1..]).unwrap().expect("1P Commit");
    assert!(matches!(c_1p, CdcEvent::Commit { xid, .. } if xid == xa1p_xid));
    assert!(dec.pop_queued_event().is_none());
}

#[test]
fn concurrent_normal_and_xa_txns_never_drop_during_xa_prepare_and_pin_global_min_cursor() {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{TableId, TableSpec, TableVoqSegment, VoqConfig, VoqCoordinator};
    use deltaring_connectors::mysql::MysqlBinlogDecoder;
    use deltaring_state::MemStateStore;

    let uuid = "11111111-1111-1111-1111-111111111111";
    let uuid_bytes: [u8; 16] = [0x11; 16];
    let mk_gtid = |gno: i64| -> Vec<u8> {
        let mut b = vec![0u8];
        b.extend_from_slice(&uuid_bytes);
        b.extend_from_slice(&gno.to_le_bytes());
        b
    };
    let mk_query = |q: &str| -> Vec<u8> {
        let mut b = vec![0u8; 13];
        b.push(0);
        b.extend_from_slice(q.as_bytes());
        b
    };
    let mk_tmap = || -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&10u64.to_le_bytes()[..6]);
        b.extend_from_slice(&0u16.to_le_bytes());
        b.push(2); b.extend_from_slice(b"db\0");
        b.push(1); b.extend_from_slice(b"t\0");
        b.push(1); b.push(8); b.push(0); b.push(0);
        b
    };
    let mk_wrow = |id: i64| -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&10u64.to_le_bytes()[..6]);
        b.extend_from_slice(&0u16.to_le_bytes());
        b.extend_from_slice(&2u16.to_le_bytes());
        b.push(1); b.push(0x01); b.push(0x00);
        b.extend_from_slice(&id.to_le_bytes());
        b
    };

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let tid = TableId::new("db", "t");
    let init = MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None };
    let mut dec = MysqlBinlogDecoder::new(init.clone());
    dec.register_table_schema(tid.clone(), Arc::clone(&schema));
    dec.set_checksum_crc32(true);
    let _ = dec.decode_event(&wrap_binlog_ev(35, 1, 4, &0u64.to_le_bytes())[1..]).unwrap();

    let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    voq.set_initial_safe_cursor(Some(init.to_opaque()));
    voq.register_table(tid.clone(), None);

    let feed = |dec: &mut MysqlBinlogDecoder, voq: &mut VoqCoordinator, pkt: Vec<u8>| {
        if let Some(ev) = dec.decode_event(&pkt[1..]).unwrap() {
            voq.ingest_event(ev).unwrap();
        }
        while let Some(ev) = dec.pop_queued_event() {
            voq.ingest_event(ev).unwrap();
        }
    };
    let drain_ids = |voq: &mut VoqCoordinator| -> Vec<i64> {
        let mut ids = Vec::new();
        while let Some(seg) = voq.pop_next_segment(&tid) {
            match seg {
                TableVoqSegment::Data(items) => {
                    let last = items.last().unwrap().0.clone();
                    for (_, cb) in items {
                        let col = cb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                        for r in 0..col.len() { ids.push(col.value(r)); }
                    }
                    voq.mark_table_committed(&tid, last);
                }
                TableVoqSegment::Control(ctrl) => {
                    let c = match ctrl {
                        deltaring_connector::TableControlEvent::Truncated { cursor }
                        | deltaring_connector::TableControlEvent::SchemaChanged { cursor, .. } => cursor,
                    };
                    voq.mark_table_committed(&tid, c);
                }
            }
        }
        ids
    };

    // 1) Normal txn T0 commits row id=10 at pos=100 (gtid: uuid:1)
    feed(&mut dec, &mut voq, wrap_binlog_ev(33, 1, 60, &mk_gtid(1)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 70, &mk_query("BEGIN")));
    feed(&mut dec, &mut voq, wrap_binlog_ev(19, 1, 80, &mk_tmap()));
    feed(&mut dec, &mut voq, wrap_binlog_ev(30, 1, 90, &mk_wrow(10)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(16, 1, 100, &1u64.to_le_bytes()));
    assert_eq!(drain_ids(&mut voq), vec![10]);
    let min0 = MysqlBinlogCursor::from_opaque(&voq.compute_global_min_cursor().unwrap()).unwrap();
    assert_eq!(min0.pos, 100);
    assert_eq!(min0.gtid.as_deref(), Some(format!("{uuid}:1").as_str()));

    // 2) XA PREPARE 'x1' (row id=1001, gtid: uuid:2) stays open and pins global_min_cursor to pos=100 (uuid:1)!
    feed(&mut dec, &mut voq, wrap_binlog_ev(33, 1, 110, &mk_gtid(2)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 120, &mk_query("XA START 'x1'")));
    feed(&mut dec, &mut voq, wrap_binlog_ev(19, 1, 130, &mk_tmap()));
    feed(&mut dec, &mut voq, wrap_binlog_ev(30, 1, 150, &mk_wrow(1001)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 160, &mk_query("XA END 'x1'")));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 180, &mk_query("XA PREPARE 'x1'")));
    assert_eq!(dec.cursor.pos, 100, "raw decoder reconnect cursor must pin to oldest XA start_cursor");
    assert!(drain_ids(&mut voq).is_empty(), "prepared XA must not drain before XA COMMIT");

    // 3) Three concurrent normal txns (T1=20, T2=30, T3=40) AND a second XA ('x2'=2002) commit while 'x1' is prepared:
    //    VoqCoordinator MUST deliver 100% of rows (zero dropped commits!) while pinning global_min_cursor at pos=100!
    let mut concurrent_ids = Vec::new();
    for (gno, base_pos, row_id, xid_hw) in [(3i64, 210u32, 20i64, 2u64), (4, 260, 30, 3), (5, 310, 40, 4)] {
        feed(&mut dec, &mut voq, wrap_binlog_ev(33, 1, base_pos, &mk_gtid(gno)));
        feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, base_pos + 10, &mk_query("BEGIN")));
        feed(&mut dec, &mut voq, wrap_binlog_ev(30, 1, base_pos + 20, &mk_wrow(row_id)));
        feed(&mut dec, &mut voq, wrap_binlog_ev(16, 1, base_pos + 40, &xid_hw.to_le_bytes()));
        concurrent_ids.extend(drain_ids(&mut voq));
    }
    feed(&mut dec, &mut voq, wrap_binlog_ev(33, 1, 360, &mk_gtid(6)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 370, &mk_query("XA START 'x2'")));
    feed(&mut dec, &mut voq, wrap_binlog_ev(30, 1, 380, &mk_wrow(2002)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 390, &mk_query("XA END 'x2'")));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 400, &mk_query("XA PREPARE 'x2'")));
    feed(&mut dec, &mut voq, wrap_binlog_ev(33, 1, 410, &mk_gtid(7)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 420, &mk_query("XA COMMIT 'x2'")));
    concurrent_ids.extend(drain_ids(&mut voq));

    assert_eq!(concurrent_ids, vec![20, 30, 40, 2002], "100% of concurrent normal & XA commits must survive open XA PREPARE");
    assert_eq!(dec.cursor.pos, 100);
    let min_during = MysqlBinlogCursor::from_opaque(&voq.compute_global_min_cursor().unwrap()).unwrap();
    assert_eq!(min_during.pos, 100, "global_min_cursor must stay pinned to X1 prior_safe (pos=100)");
    assert_eq!(min_during.gtid.as_deref(), Some(format!("{uuid}:1").as_str()), "global_min_cursor GTID must not include prepared X1");

    // 4) Standalone ALTER TABLE SchemaChanged { xid: None, cursor: pos=450 } while 'x1' is still prepared MUST NOT advance global_min_cursor!
    let sc_cur = MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 450, gtid: Some(format!("{uuid}:1-8")) };
    voq.ingest_event(CdcEvent::SchemaChanged {
        xid: None, table: tid.clone(), new_spec: TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["id".into()]),
        cursor: sc_cur.to_opaque(),
    }).unwrap();
    let _ = drain_ids(&mut voq);
    let min_after_ddl = MysqlBinlogCursor::from_opaque(&voq.compute_global_min_cursor().unwrap()).unwrap();
    assert_eq!(min_after_ddl.pos, 100, "standalone DDL while XA PREPARE is open must NOT advance global_min_cursor");
    assert_eq!(min_after_ddl.gtid.as_deref(), Some(format!("{uuid}:1").as_str()));

    // 5) XA COMMIT 'x1' at pos=500 delivers row 1001 and releases both dec.cursor and global_min_cursor to pos=500!
    feed(&mut dec, &mut voq, wrap_binlog_ev(33, 1, 490, &mk_gtid(9)));
    feed(&mut dec, &mut voq, wrap_binlog_ev(2, 1, 500, &mk_query("XA COMMIT 'x1'")));
    assert_eq!(drain_ids(&mut voq), vec![1001]);
    assert_eq!(dec.cursor.pos, 500);
    let min_final = MysqlBinlogCursor::from_opaque(&voq.compute_global_min_cursor().unwrap()).unwrap();
    assert_eq!(min_final.pos, 500, "global_min_cursor must advance to 500 after XA COMMIT 'x1'");
}
