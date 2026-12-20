//! Wave A4 PostgreSQL Cloud & Derivative Hardening Deterministic Test Suite (`wave_a_pg_cloud`).
//!
//! Offline, zero-Docker, zero-flakiness verification of:
//! 1. PG v3 StartupMessage `options` (Neon `endpoint=<ep-id>`, custom options, NUL rejection)
//!    and `ParameterStatus ('S')` capability parsing across PG 16, PG 11, openGauss/GaussDB,
//!    AWS RDS/Aurora, Aliyun PolarDB, Supabase, and Neon.
//! 2. `catalog.rs` PG11 / openGauss legacy catalog queries (omitting `attgenerated`,
//!    `relispartition`, `indnkeyatts`) while preserving PG 12–17 queries byte-for-byte.
//! 3. `pg_fast_snapshot.rs` `pg_stats` permission-denied fallback (idle AND inside open
//!    `REPEATABLE READ` transaction via `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` without aborting tx).
//! 4. Long-tail column type casts (`macaddr`, `macaddr8`, `interval`, `money`, `bit`, `varbit`,
//!    `tsvector`, `int4[]`, `int8[]`, `text[]`, `int4range`, `tstzrange`, `citext`, `vector`)
//!    across DDL (`CREATE`/`ALTER`), DML (`INSERT`/`UPSERT`/partial-mask CTE/`DELETE`), and
//!    injection rejection.
//! 5. Cloud-aware `doctor_cloud` checks: AWS RDS `rds_replication` role acceptance & SQL fixes,
//!    Supabase/Neon transaction pooler warnings (`6543` / `-pooler.`), `max_replication_slots`
//!    headroom, `wal_level`, `REPLICA IDENTITY`, and read-only sink checks.
//! 6. Real `rcgen` + `rustls` multi-cert PEM bundle (`[CA1, CA2]`) + SNI `server_name` TLS
//!    handshake verification over both `PgQueryClient` and `PgReplicationClient`.

#![cfg(feature = "postgres")]
#![forbid(unsafe_code)]

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    parse_job_yaml_expanded, ring_crypto_provider, ColumnEvolution, DoctorCheck, DoctorStatus,
    PgFlavorSpec, PgSinkCommitMode, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan,
    TlsConfigSpec, TlsModeSpec, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::postgres::catalog::{
    discover_database_tables_with_options, discover_single_pg_table, DiscoveredPgTable,
};
use deltaring_connectors::postgres::cloud_compat::{
    canonical_long_tail_pg_type_name, detect_pg_flavor, detect_pooler_endpoint,
    parse_pg_server_version_num, PgServerCapabilities, PG_TYPE_NAME_META_KEY,
};
use deltaring_connectors::postgres::doctor_cloud::{
    check_pg_replication_priv, check_pg_sink_cloud, check_pg_source_cloud,
};
use deltaring_connectors::postgres::pg_fast_snapshot::{
    plan_pk_ranges_from_pg_stats, SnapshotRangeKind,
};
use deltaring_connectors::{
    field_to_pg_sql, pg_col_to_arrow_field, render_pg_alter_table_sql, render_pg_create_table_sql,
    PgColumn, PgQueryClient, PgReplicationClient, PgReplicationClientConfig, PgSqlExecutor,
    PgTransactionalSink, PgWalError, PG_OID_META_KEY,
};
use deltaring_state::ScopedTempDir;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::ServerConfig;

// --- Shared PG v3 Wire Helpers -----------------------------------------------------------------

fn write_pg_frame<W: Write>(w: &mut W, tag: u8, body: &[u8]) {
    let len = (body.len() + 4) as i32;
    w.write_all(&[tag]).unwrap();
    w.write_all(&len.to_be_bytes()).unwrap();
    w.write_all(body).unwrap();
    w.flush().unwrap();
}

fn read_startup_params<R: Read>(r: &mut R) -> Vec<(String, String)> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).unwrap();
    let slen = i32::from_be_bytes(len_buf) as usize;
    let mut sbody = vec![0u8; slen - 4];
    r.read_exact(&mut sbody).unwrap();
    assert_eq!(i32::from_be_bytes([sbody[0], sbody[1], sbody[2], sbody[3]]), 196_608);
    let tokens: Vec<&str> = sbody[4..]
        .split(|&b| b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| std::str::from_utf8(p).unwrap())
        .collect();
    tokens
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| (c[0].to_string(), c[1].to_string()))
        .collect()
}

fn read_frontend_frame<R: Read>(r: &mut R) -> Option<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    r.read_exact(&mut hdr).ok()?;
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len.saturating_sub(4)];
    if !body.is_empty() {
        r.read_exact(&mut body).ok()?;
    }
    Some((hdr[0], body))
}

fn read_query_sql<R: Read>(r: &mut R) -> String {
    let (tag, mut body) = read_frontend_frame(r).expect("expected PG frontend frame");
    assert_eq!(tag, b'Q');
    if body.last() == Some(&0) {
        body.pop();
    }
    String::from_utf8(body).unwrap()
}

fn send_param_status<W: Write>(w: &mut W, key: &str, val: &str) {
    let mut body = Vec::with_capacity(key.len() + val.len() + 2);
    body.extend_from_slice(key.as_bytes());
    body.push(0);
    body.extend_from_slice(val.as_bytes());
    body.push(0);
    write_pg_frame(w, b'S', &body);
}

fn send_pg_error<W: Write>(w: &mut W, code: &str, msg: &str, tx_status: u8) {
    let mut b = Vec::new();
    b.push(b'S');
    b.extend_from_slice(b"ERROR\0");
    b.push(b'C');
    b.extend_from_slice(code.as_bytes());
    b.push(0);
    b.push(b'M');
    b.extend_from_slice(msg.as_bytes());
    b.push(0);
    b.push(0);
    write_pg_frame(w, b'E', &b);
    write_pg_frame(w, b'Z', &[tx_status]);
}

fn send_rows<W: Write>(w: &mut W, cols: &[(&str, u32, i32)], rows: &[Vec<Option<&[u8]>>], tx: u8) {
    let mut td = Vec::new();
    td.extend_from_slice(&(cols.len() as i16).to_be_bytes());
    for &(name, oid, typmod) in cols {
        td.extend_from_slice(name.as_bytes());
        td.push(0);
        td.extend_from_slice(&0u32.to_be_bytes());
        td.extend_from_slice(&0i16.to_be_bytes());
        td.extend_from_slice(&oid.to_be_bytes());
        td.extend_from_slice(&(-1i16).to_be_bytes());
        td.extend_from_slice(&typmod.to_be_bytes());
        td.extend_from_slice(&0i16.to_be_bytes());
    }
    write_pg_frame(w, b'T', &td);
    for row in rows {
        let mut dr = Vec::new();
        dr.extend_from_slice(&(row.len() as i16).to_be_bytes());
        for cell in row {
            match cell {
                None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(v) => {
                    dr.extend_from_slice(&(v.len() as i32).to_be_bytes());
                    dr.extend_from_slice(v);
                }
            }
        }
        write_pg_frame(w, b'D', &dr);
    }
    write_pg_frame(w, b'C', b"SELECT\0");
    write_pg_frame(w, b'Z', &[tx]);
}

fn send_cmd_ok<W: Write>(w: &mut W, tag: &str, tx: u8) {
    let mut b = tag.as_bytes().to_vec();
    b.push(0);
    write_pg_frame(w, b'C', &b);
    write_pg_frame(w, b'Z', &[tx]);
}

fn finish_terminate<R: Read>(r: &mut R) {
    if let Some((tag, _)) = read_frontend_frame(r) {
        assert_eq!(tag, b'X');
    }
}

fn handshake_with_params(s: &mut TcpStream, params: &[(&str, &str)]) -> Vec<(String, String)> {
    let kvs = read_startup_params(s);
    write_pg_frame(s, b'R', &0i32.to_be_bytes());
    for &(k, v) in params {
        send_param_status(s, k, v);
    }
    write_pg_frame(s, b'Z', b"I");
    if !kvs.iter().any(|(k, _)| k == "replication") {
        let guc_sql = read_query_sql(s);
        assert!(guc_sql.contains("SET DateStyle"), "expected post-startup SET GUCs, got: {guc_sql}");
        send_cmd_ok(s, "SET", b'I');
    }
    kvs
}

// --- Test 1: Startup Options + ParameterStatus Capabilities & Flavor Matrix --------------------

#[test]
fn startup_options_and_parameter_status_capabilities_wire_roundtrip() {
    // Pure version & flavor parser matrix
    assert_eq!(parse_pg_server_version_num("16.4 (Debian 16.4-1.pgdg120+1)"), Some(160_004));
    assert_eq!(parse_pg_server_version_num("17beta2"), Some(170_000));
    assert_eq!(parse_pg_server_version_num("12.0"), Some(120_000));
    assert_eq!(parse_pg_server_version_num("11.22"), Some(110_022));
    assert_eq!(parse_pg_server_version_num("9.6.24"), Some(90_624));
    assert_eq!(parse_pg_server_version_num("9.2.4 (openGauss 5.0.0 build a07d57c3)"), Some(90_204));

    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "db.abc.us-east-1.rds.amazonaws.com", "16.2", None), PgFlavorSpec::Rds);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "10.0.0.5", "15.4 Aurora", None), PgFlavorSpec::Rds);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "pc-bp1.pg.rds.aliyuncs.com", "14.9", None), PgFlavorSpec::Polardb);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "10.0.0.6", "14.10 (PolarDB 2.0)", None), PgFlavorSpec::Polardb);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "db.xyz.supabase.co", "15.8", None), PgFlavorSpec::Supabase);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "ep-rain-123.us-east-2.aws.neon.tech", "16.4", None), PgFlavorSpec::Neon);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "127.0.0.1", "16.4", Some("endpoint=ep-rain-123")), PgFlavorSpec::Neon);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "127.0.0.1", "9.2.4 (openGauss 5.0.0)", None), PgFlavorSpec::Opengauss);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Auto, "127.0.0.1", "GaussDB Kernel 505.1", None), PgFlavorSpec::Opengauss);
    assert_eq!(detect_pg_flavor(PgFlavorSpec::Polardb, "db.abc.rds.amazonaws.com", "16.2", None), PgFlavorSpec::Polardb);

    // Wire test across 4 sessions: Query(PG16+Neon options), Replication(PG16+options), Query(PG11), Query(openGauss)
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        // 1. PgQueryClient with Neon startup_options + PG 16.4
        let (mut s1, _) = listener.accept().unwrap();
        let kv1 = handshake_with_params(&mut s1, &[("server_version", "16.4 (Debian 16.4-1)")]);
        assert!(kv1.contains(&("options".into(), "endpoint=ep-cool-rain-123456".into())));
        finish_terminate(&mut s1);

        // 2. PgReplicationClient with startup_options + explicit server_version_num
        let (mut s2, _) = listener.accept().unwrap();
        let kv2 = handshake_with_params(
            &mut s2,
            &[("server_version", "16.3"), ("server_version_num", "160003")],
        );
        assert!(kv2.contains(&("replication".into(), "database".into())));
        assert!(kv2.contains(&("options".into(), "endpoint=ep-cool-rain-123456".into())));
        finish_terminate(&mut s2);

        // 3. PgQueryClient PG 11.22 with blank options (must omit "options" key)
        let (mut s3, _) = listener.accept().unwrap();
        let kv3 = handshake_with_params(&mut s3, &[("server_version", "11.22")]);
        assert!(!kv3.iter().any(|(k, _)| k == "options"));
        finish_terminate(&mut s3);

        // 4. PgQueryClient openGauss
        let (mut s4, _) = listener.accept().unwrap();
        let _ = handshake_with_params(
            &mut s4,
            &[("server_version", "9.2.4 (openGauss 5.0.0 build a07d57c3)")],
        );
        finish_terminate(&mut s4);
    });

    let mut cfg1 = PgReplicationClientConfig::new("127.0.0.1", port, "neon_user", "neondb");
    cfg1.startup_options = Some("  endpoint=ep-cool-rain-123456  ".into());
    let q1 = PgQueryClient::connect(&cfg1).unwrap();
    assert_eq!(q1.capabilities().flavor, PgFlavorSpec::Neon);
    assert_eq!(q1.capabilities().server_version_num, 160_004);
    assert!(q1.capabilities().supports_pg12_catalog());
    q1.close().unwrap();

    let r2 = PgReplicationClient::connect(&cfg1).unwrap();
    assert_eq!(r2.capabilities().flavor, PgFlavorSpec::Neon);
    assert_eq!(r2.capabilities().server_version_num, 160_003);
    assert!(r2.capabilities().supports_pg12_catalog());
    r2.close().unwrap();

    let mut cfg3 = PgReplicationClientConfig::new("127.0.0.1", port, "pg11", "db");
    cfg3.startup_options = Some("   ".into());
    let q3 = PgQueryClient::connect(&cfg3).unwrap();
    assert_eq!(q3.capabilities().server_version_num, 110_022);
    assert!(!q3.capabilities().supports_pg12_catalog());
    assert!(!q3.capabilities().supports_attgenerated);
    assert!(q3.capabilities().supports_indnkeyatts, "PG 11 supports pg_index.indnkeyatts");
    assert!(q3.capabilities().supports_relispartition, "PG 10+ supports pg_class.relispartition");
    q3.close().unwrap();

    // PG 10.23 supports relispartition but NOT indnkeyatts or attgenerated
    let pg10_caps = PgServerCapabilities::detect(PgFlavorSpec::Auto, "127.0.0.1", Some("10.23"), None, None);
    assert!(pg10_caps.supports_relispartition);
    assert!(!pg10_caps.supports_indnkeyatts);
    assert!(!pg10_caps.supports_attgenerated);
    assert!(!pg10_caps.supports_pg12_catalog());

    let cfg4 = PgReplicationClientConfig::new("127.0.0.1", port, "og", "db");
    let q4 = PgQueryClient::connect(&cfg4).unwrap();
    assert_eq!(q4.capabilities().flavor, PgFlavorSpec::Opengauss);
    assert!(q4.capabilities().is_opengauss());
    assert_eq!(q4.capabilities().server_version_num, 90_204);
    assert!(!q4.capabilities().supports_pg12_catalog());
    q4.close().unwrap();

    srv.join().unwrap();

    // NUL byte in startup_options must fail closed without crashing
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let port2 = listener2.local_addr().unwrap().port();
    let _accept = thread::spawn(move || {
        let _ = listener2.accept();
    });
    let mut bad_cfg = PgReplicationClientConfig::new("127.0.0.1", port2, "u", "db");
    bad_cfg.startup_options = Some("endpoint=ep-1\0bad".into());
    assert!(PgQueryClient::connect(&bad_cfg).is_err());

    // GaussDB explicit server_version_num still disables PG12 catalog
    let gauss_caps = PgServerCapabilities::detect(
        PgFlavorSpec::Auto,
        "10.0.0.9",
        Some("GaussDB Kernel 505.1"),
        Some(140_005),
        None,
    );
    assert_eq!(gauss_caps.flavor, PgFlavorSpec::Opengauss);
    assert!(!gauss_caps.supports_pg12_catalog());
}

// --- Test 2: Catalog PG 11 / openGauss vs PG 16 Compatibility ----------------------------------

#[test]
fn catalog_omits_pg12_columns_on_pg11_and_opengauss_while_preserving_pg16() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        for &(version, expect_relispart, expect_indnkey, expect_attgen) in &[
            ("16.4", true, true, true),
            ("11.22", true, true, false),
            ("10.23", true, false, false),
            ("9.2.4 (openGauss 5.0.0 build a07d57c3)", false, false, false),
        ] {
            let (mut s, _) = listener.accept().unwrap();
            let _ = handshake_with_params(&mut s, &[("server_version", version)]);

            // 1. discover_database_tables_with_options(..., fold_partitioned_tables = true)
            let q_tbl = read_query_sql(&mut s);
            assert_eq!(q_tbl.contains("relispartition"), expect_relispart, "version={version} q_tbl={q_tbl}");
            send_rows(
                &mut s,
                &[("oid", 26, -1), ("nspname", 19, -1), ("relname", 19, -1), ("relkind", 18, -1), ("relreplident", 18, -1)],
                &[vec![Some(b"101"), Some(b"public"), Some(b"orders"), Some(b"r"), Some(b"d")]],
                b'I',
            );

            let q_col = read_query_sql(&mut s);
            assert_eq!(q_col.contains("attgenerated"), expect_attgen, "version={version} q_col={q_col}");
            assert_eq!(q_col.contains("relispartition"), expect_relispart, "version={version} q_col={q_col}");
            send_rows(
                &mut s,
                &[("oid", 26, -1), ("attname", 19, -1), ("atttypid", 26, -1), ("atttypmod", 23, -1)],
                &[
                    vec![Some(b"101"), Some(b"tenant_id"), Some(b"20"), Some(b"-1")],
                    vec![Some(b"101"), Some(b"order_id"), Some(b"20"), Some(b"-1")],
                ],
                b'I',
            );

            let q_pk = read_query_sql(&mut s);
            assert_eq!(q_pk.contains("indnkeyatts"), expect_indnkey, "version={version} q_pk={q_pk}");
            assert_eq!(q_pk.contains("WITH ORDINALITY"), expect_indnkey, "version={version} q_pk={q_pk}");
            send_rows(
                &mut s,
                &[("oid", 26, -1), ("attname", 19, -1)],
                &[
                    vec![Some(b"101"), Some(b"order_id")],
                    vec![Some(b"101"), Some(b"tenant_id")],
                ],
                b'I',
            );

            // 2. discover_single_pg_table("public", "orders")
            let _q_s_tbl = read_query_sql(&mut s);
            send_rows(
                &mut s,
                &[("oid", 26, -1), ("relkind", 18, -1), ("relreplident", 18, -1)],
                &[vec![Some(b"101"), Some(b"r"), Some(b"d")]],
                b'I',
            );
            let q_s_col = read_query_sql(&mut s);
            assert_eq!(q_s_col.contains("attgenerated"), expect_attgen, "version={version} q_s_col={q_s_col}");
            send_rows(
                &mut s,
                &[("attname", 19, -1), ("atttypid", 26, -1), ("atttypmod", 23, -1), ("attnotnull", 16, -1)],
                &[
                    vec![Some(b"tenant_id"), Some(b"20"), Some(b"-1"), Some(b"t")],
                    vec![Some(b"order_id"), Some(b"20"), Some(b"-1"), Some(b"t")],
                ],
                b'I',
            );
            let q_s_pk = read_query_sql(&mut s);
            assert_eq!(q_s_pk.contains("indnkeyatts"), expect_indnkey, "version={version} q_s_pk={q_s_pk}");
            send_rows(
                &mut s,
                &[("attname", 19, -1)],
                &[vec![Some(b"order_id")], vec![Some(b"tenant_id")]],
                b'I',
            );

            finish_terminate(&mut s);
        }
    });

    for _ in 0..4 {
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "u", "db");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        let tables = discover_database_tables_with_options(&mut client, Some(&["public"]), true).unwrap();
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].pk_columns, vec!["order_id", "tenant_id"]);
        let single = discover_single_pg_table(&mut client, "public", "orders").unwrap().unwrap();
        assert_eq!(single.pk_columns, vec!["order_id", "tenant_id"]);
        assert_eq!(single.columns.len(), 2);
        client.close().unwrap();
    }
    srv.join().unwrap();
}

// --- Test 3: pg_fast_snapshot pg_stats Permission Fallback (Idle & In-Tx SAVEPOINT) ------------

#[test]
fn fast_snapshot_pg_stats_permission_denied_falls_back_without_aborting_open_tx() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let _ = handshake_with_params(&mut s, &[("server_version", "16.4")]);

        // Case A (idle tx_status='I'): pg_relation_size -> pg_stats 42501 -> MIN/MAX fallback
        let q1 = read_query_sql(&mut s);
        assert!(q1.contains("pg_relation_size"));
        send_rows(&mut s, &[("sz", 20, -1), ("rt", 20, -1)], &[vec![Some(b"268435456"), Some(b"400000")]], b'I');

        let q2 = read_query_sql(&mut s);
        assert!(q2.contains("pg_catalog.pg_stats"));
        send_pg_error(&mut s, "42501", "permission denied for view pg_stats", b'I');

        let q3 = read_query_sql(&mut s);
        assert!(q3.contains("SELECT MIN(\"id\")::text, MAX(\"id\")::text FROM \"public\".\"orders\""));
        send_rows(&mut s, &[("lo", 25, -1), ("hi", 25, -1)], &[vec![Some(b"1"), Some(b"400000")]], b'I');

        // Case B (open REPEATABLE READ tx, tx_status='T'): SAVEPOINT protects outer tx!
        assert_eq!(read_query_sql(&mut s), "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
        send_cmd_ok(&mut s, "BEGIN", b'T');

        assert_eq!(read_query_sql(&mut s), "SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "SAVEPOINT", b'T');
        let q_meta_tx = read_query_sql(&mut s);
        assert!(q_meta_tx.contains("pg_relation_size"));
        send_rows(&mut s, &[("sz", 20, -1), ("rt", 20, -1)], &[vec![Some(b"268435456"), Some(b"1000")]], b'T');
        assert_eq!(read_query_sql(&mut s), "RELEASE SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "RELEASE", b'T');

        assert_eq!(read_query_sql(&mut s), "SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "SAVEPOINT", b'T');

        let q_stats_tx = read_query_sql(&mut s);
        assert!(q_stats_tx.contains("pg_catalog.pg_stats"));
        // Server transitions to aborted tx state 'E' on permission error!
        send_pg_error(&mut s, "42501", "permission denied for view pg_stats", b'E');

        assert_eq!(read_query_sql(&mut s), "ROLLBACK TO SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "ROLLBACK", b'T');
        assert_eq!(read_query_sql(&mut s), "RELEASE SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "RELEASE", b'T');

        assert_eq!(read_query_sql(&mut s), "SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "SAVEPOINT", b'T');
        let q_mm_tx = read_query_sql(&mut s);
        assert!(q_mm_tx.contains("SELECT MIN(\"id\")::text, MAX(\"id\")::text"));
        send_rows(&mut s, &[("lo", 25, -1), ("hi", 25, -1)], &[vec![Some(b"10"), Some(b"409")]], b'T');
        assert_eq!(read_query_sql(&mut s), "RELEASE SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "RELEASE", b'T');

        // Outer snapshot tx MUST still be healthy for follow-up queries + COMMIT!
        assert_eq!(read_query_sql(&mut s), "SELECT 1");
        send_rows(&mut s, &[("ok", 23, -1)], &[vec![Some(b"1")]], b'T');
        assert_eq!(read_query_sql(&mut s), "COMMIT");
        send_cmd_ok(&mut s, "COMMIT", b'I');

        // Case C (non-integer UUID PK with pg_stats denied): single unbounded range fallback
        let _ = read_query_sql(&mut s);
        send_rows(&mut s, &[("sz", 20, -1), ("rt", 20, -1)], &[vec![Some(b"268435456"), Some(b"50000")]], b'I');
        let q_uuid_stats = read_query_sql(&mut s);
        assert!(q_uuid_stats.contains("pg_catalog.pg_stats"));
        send_pg_error(&mut s, "42501", "permission denied for view pg_stats", b'I');

        // Case D (open tx where BOTH pg_stats AND MIN/MAX fail): outer tx stays 'T', 1 unbounded range!
        assert_eq!(read_query_sql(&mut s), "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
        send_cmd_ok(&mut s, "BEGIN", b'T');
        assert_eq!(read_query_sql(&mut s), "SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "SAVEPOINT", b'T');
        let _ = read_query_sql(&mut s);
        send_rows(&mut s, &[("sz", 20, -1), ("rt", 20, -1)], &[vec![Some(b"268435456"), Some(b"1000")]], b'T');
        assert_eq!(read_query_sql(&mut s), "RELEASE SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "RELEASE", b'T');
        assert_eq!(read_query_sql(&mut s), "SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "SAVEPOINT", b'T');
        let _ = read_query_sql(&mut s);
        send_pg_error(&mut s, "42501", "permission denied for view pg_stats", b'E');
        assert_eq!(read_query_sql(&mut s), "ROLLBACK TO SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "ROLLBACK", b'T');
        assert_eq!(read_query_sql(&mut s), "RELEASE SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "RELEASE", b'T');
        assert_eq!(read_query_sql(&mut s), "SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "SAVEPOINT", b'T');
        let _ = read_query_sql(&mut s);
        send_pg_error(&mut s, "42501", "permission denied for table orders", b'E');
        assert_eq!(read_query_sql(&mut s), "ROLLBACK TO SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "ROLLBACK", b'T');
        assert_eq!(read_query_sql(&mut s), "RELEASE SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "RELEASE", b'T');
        assert_eq!(read_query_sql(&mut s), "COMMIT");
        send_cmd_ok(&mut s, "COMMIT", b'I');

        // Case E (open tx where pg_relation_size itself returns 42501): SAVEPOINT rolls back cleanly!
        assert_eq!(read_query_sql(&mut s), "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
        send_cmd_ok(&mut s, "BEGIN", b'T');
        assert_eq!(read_query_sql(&mut s), "SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "SAVEPOINT", b'T');
        let q_sz_err = read_query_sql(&mut s);
        assert!(q_sz_err.contains("pg_relation_size"));
        send_pg_error(&mut s, "42501", "permission denied for function pg_relation_size", b'E');
        assert_eq!(read_query_sql(&mut s), "ROLLBACK TO SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "ROLLBACK", b'T');
        assert_eq!(read_query_sql(&mut s), "RELEASE SAVEPOINT _dr_soft_probe");
        send_cmd_ok(&mut s, "RELEASE", b'T');
        assert_eq!(read_query_sql(&mut s), "COMMIT");
        send_cmd_ok(&mut s, "COMMIT", b'I');

        finish_terminate(&mut s);
    });

    let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "restricted_ro", "db");
    let mut client = PgQueryClient::connect(&cfg).unwrap();

    let int_table = DiscoveredPgTable {
        rel_oid: 16384,
        namespace: "public".into(),
        name: "orders".into(),
        relkind: b'r',
        replica_identity: b'd',
        columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        pk_columns: vec!["id".into()],
    };

    // Case A
    let ranges_a = plan_pk_ranges_from_pg_stats(&mut client, &int_table, 64 * 1024 * 1024, 16).unwrap();
    assert_eq!(ranges_a.len(), 4);
    assert_eq!(client.tx_status(), b'I');

    // Case B
    client.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").unwrap();
    assert_eq!(client.tx_status(), b'T');
    let ranges_b = plan_pk_ranges_from_pg_stats(&mut client, &int_table, 64 * 1024 * 1024, 16).unwrap();
    assert_eq!(ranges_b.len(), 4);
    assert_eq!(client.tx_status(), b'T', "open snapshot tx must remain 'T' after pg_stats permission error");
    assert_eq!(client.query_rows("SELECT 1").unwrap().rows[0][0].as_deref(), Some(b"1".as_slice()));
    client.execute("COMMIT").unwrap();
    assert_eq!(client.tx_status(), b'I');

    // Case C
    let uuid_table = DiscoveredPgTable {
        rel_oid: 16385,
        namespace: "public".into(),
        name: "events".into(),
        relkind: b'r',
        replica_identity: b'd',
        columns: vec![PgColumn { flags: 1, name: "event_id".into(), type_oid: 2950, atttypmod: -1 }],
        pk_columns: vec!["event_id".into()],
    };
    let ranges_c = plan_pk_ranges_from_pg_stats(&mut client, &uuid_table, 64 * 1024 * 1024, 16).unwrap();
    assert_eq!(ranges_c.len(), 1);
    assert_eq!(
        ranges_c[0].kind,
        SnapshotRangeKind::PkRange { pk_col: "event_id".into(), pk_type_oid: 2950, lower_excl: None, upper_incl: None }
    );

    // Case D: both pg_stats and MIN/MAX denied inside open tx -> still healthy tx + 1 unbounded range
    client.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").unwrap();
    let ranges_d = plan_pk_ranges_from_pg_stats(&mut client, &int_table, 64 * 1024 * 1024, 16).unwrap();
    assert_eq!(ranges_d.len(), 1);
    assert_eq!(client.tx_status(), b'T');
    client.execute("COMMIT").unwrap();
    assert_eq!(client.tx_status(), b'I');

    // Case E: pg_relation_size itself denied inside open tx -> savepoint rolls back, outer tx stays 'T'!
    client.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").unwrap();
    let ranges_e = plan_pk_ranges_from_pg_stats(&mut client, &int_table, 64 * 1024 * 1024, 16).unwrap();
    assert_eq!(ranges_e.len(), 1);
    assert_eq!(client.tx_status(), b'T');
    client.execute("COMMIT").unwrap();
    assert_eq!(client.tx_status(), b'I');

    client.close().unwrap();
    srv.join().unwrap();
}

// --- Test 4: Long-Tail Column Type Casts (DDL + DML + Injection Guard) -------------------------

#[derive(Default)]
struct RecordingPgExec {
    sql_log: Vec<String>,
    committed: HashSet<String>,
}

impl PgSqlExecutor for RecordingPgExec {
    fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> {
        if let Some(rest) = sql.split("VALUES ('").nth(1) {
            if let Some(lbl) = rest.split('\'').next() {
                self.committed.insert(lbl.to_string());
            }
        }
        self.sql_log.push(sql.to_string());
        Ok(())
    }
    fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> {
        Ok(self.committed.iter().any(|l| sql.contains(&format!("'{l}'"))))
    }
    fn inspect_pg_table(&mut self, _ns: &str, _tbl: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
        Ok(None)
    }
}

fn pg_type_field(name: &str, pg_type: &str) -> Field {
    let mut meta = HashMap::new();
    meta.insert(PG_TYPE_NAME_META_KEY.to_string(), pg_type.to_string());
    Field::new(name, DataType::Utf8View, true).with_metadata(meta)
}

#[test]
fn long_tail_pg_types_ddl_dml_casts_and_injection_guard() {
    // Injection guard on deltaring:pg_type allowlist
    assert_eq!(canonical_long_tail_pg_type_name("vector(1536)"), Some("vector(1536)".into()));
    assert_eq!(canonical_long_tail_pg_type_name("public.citext"), Some("citext".into()));
    assert_eq!(canonical_long_tail_pg_type_name("bit(8)"), Some("pg_catalog.bit(8)".into()));
    assert_eq!(canonical_long_tail_pg_type_name("bit varying(32)"), Some("pg_catalog.varbit(32)".into()));
    assert_eq!(canonical_long_tail_pg_type_name("vector(0)"), None);
    assert_eq!(canonical_long_tail_pg_type_name("vector(3); DROP TABLE t;--"), None);
    assert_eq!(canonical_long_tail_pg_type_name("citext' OR '1'='1"), None);

    // Arrow native List<Int32> / List<Int64> / List<Utf8> DDL mapping
    assert_eq!(field_to_pg_sql(&Field::new("a", DataType::List(Arc::new(Field::new("item", DataType::Int32, true))), true)).unwrap(), "pg_catalog.int4[]");
    assert_eq!(field_to_pg_sql(&Field::new("b", DataType::List(Arc::new(Field::new("item", DataType::Int64, true))), true)).unwrap(), "pg_catalog.int8[]");
    assert_eq!(field_to_pg_sql(&Field::new("c", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true)).unwrap(), "pg_catalog.text[]");

    // Full schema covering ALL required long-tail types (built-in OIDs + citext/vector extensions)
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        pg_col_to_arrow_field("mac", 829, -1, true),
        pg_col_to_arrow_field("mac8", 774, -1, true),
        pg_col_to_arrow_field("dur", 1186, -1, true),
        pg_col_to_arrow_field("price", 790, -1, true),
        pg_col_to_arrow_field("bits", 1560, -1, true),
        pg_col_to_arrow_field("vbits", 1562, -1, true),
        pg_col_to_arrow_field("tsv", 3614, -1, true),
        pg_col_to_arrow_field("i4_arr", 1007, -1, true),
        pg_col_to_arrow_field("i8_arr", 1016, -1, true),
        pg_col_to_arrow_field("txt_arr", 1009, -1, true),
        pg_col_to_arrow_field("i4_rng", 3904, -1, true),
        pg_col_to_arrow_field("tstz_rng", 3910, -1, true),
        pg_type_field("email", "citext"),
        pg_type_field("emb", "vector(3)"),
        pg_col_to_arrow_field("raw_json", 114, -1, true), // non-long-tail: must still normalize to JSONB
    ]));

    let ddl = render_pg_create_table_sql("public", "long_tail_t", &schema, &["id".into()]).unwrap();
    for expected in [
        "\"mac\" pg_catalog.macaddr",
        "\"mac8\" pg_catalog.macaddr8",
        "\"dur\" pg_catalog.interval",
        "\"price\" pg_catalog.money",
        "\"bits\" pg_catalog.bit",
        "\"vbits\" pg_catalog.varbit",
        "\"tsv\" pg_catalog.tsvector",
        "\"i4_arr\" pg_catalog.int4[]",
        "\"i8_arr\" pg_catalog.int8[]",
        "\"txt_arr\" pg_catalog.text[]",
        "\"i4_rng\" pg_catalog.int4range",
        "\"tstz_rng\" pg_catalog.tstzrange",
        "\"email\" citext",
        "\"emb\" vector(3)",
        "\"raw_json\" JSONB",
    ] {
        assert!(ddl.contains(expected), "CREATE TABLE missing '{expected}': {ddl}");
    }

    let alters = render_pg_alter_table_sql(
        "public",
        "long_tail_t",
        &[ColumnEvolution::AddColumn { field: pg_type_field("emb2", "vector") }],
    )
    .unwrap();
    assert_eq!(alters, vec!["ALTER TABLE \"public\".\"long_tail_t\" ADD COLUMN \"emb2\" vector"]);

    // Run full PgTransactionalSink: apply CreateTable -> normalize_created_pg_schema -> Upsert + partial-mask CTE Upsert
    let tbl_id = TableId::new("public", "long_tail_t");
    let mut sink = PgTransactionalSink::new(RecordingPgExec::default(), tbl_id.clone(), vec!["id".into()]);
    sink.apply_plan(
        &tbl_id,
        &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] },
    )
    .unwrap();

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec!["08:00:2b:01:02:03"])),
            Arc::new(StringViewArray::from(vec!["08:00:2b:ff:fe:01:02:03"])),
            Arc::new(StringViewArray::from(vec!["1 day 02:03:04"])),
            Arc::new(StringViewArray::from(vec!["$19.95"])),
            Arc::new(StringViewArray::from(vec!["1010"])),
            Arc::new(StringViewArray::from(vec!["101101"])),
            Arc::new(StringViewArray::from(vec!["'fat':2 'rat':3"])),
            Arc::new(StringViewArray::from(vec!["{1,2,3}"])),
            Arc::new(StringViewArray::from(vec!["{100,200}"])),
            Arc::new(StringViewArray::from(vec!["{alpha,beta}"])),
            Arc::new(StringViewArray::from(vec!["[1,10)"])),
            Arc::new(StringViewArray::from(vec!["[2026-01-01 00:00:00+00,2026-12-31 00:00:00+00)"])),
            Arc::new(StringViewArray::from(vec!["Alice@Example.COM"])),
            Arc::new(StringViewArray::from(vec!["[0.1,0.2,0.3]"])),
            Arc::new(StringViewArray::from(vec!["{\"k\":1}"])),
        ],
    )
    .unwrap();

    TransactionalTableSink::begin_epoch(&mut sink, "deltaring_p1_t1_e1", 1, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
    let mut partial_mask = vec![false; schema.fields().len()];
    partial_mask[0] = true; // id
    partial_mask[1] = true; // macaddr
    partial_mask[13] = true; // citext
    partial_mask[14] = true; // vector(3)
    sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: Some(&partial_mask) }).unwrap();
    let tok = sink.prepare_epoch("deltaring_p1_t1_e1", 1).unwrap();
    sink.commit_epoch(&tok).unwrap();

    let upsert_sql = sink.executor().sql_log.iter().find(|s| s.contains("ON CONFLICT")).unwrap();
    for expected_cast in [
        "'08:00:2b:01:02:03'::pg_catalog.macaddr",
        "'08:00:2b:ff:fe:01:02:03'::pg_catalog.macaddr8",
        "'1 day 02:03:04'::pg_catalog.interval",
        "'$19.95'::pg_catalog.money",
        "'1010'::pg_catalog.bit",
        "'101101'::pg_catalog.varbit",
        "'''fat'':2 ''rat'':3'::pg_catalog.tsvector",
        "'{1,2,3}'::pg_catalog.int4[]",
        "'{100,200}'::pg_catalog.int8[]",
        "'{alpha,beta}'::pg_catalog.text[]",
        "'[1,10)'::pg_catalog.int4range",
        "'[2026-01-01 00:00:00+00,2026-12-31 00:00:00+00)'::pg_catalog.tstzrange",
        "'Alice@Example.COM'::citext",
        "'[0.1,0.2,0.3]'::vector(3)",
        "'{\"k\":1}'::pg_catalog.jsonb", // normalized from OID 114 -> JSONB!
    ] {
        assert!(upsert_sql.contains(expected_cast), "UPSERT missing cast '{expected_cast}': {upsert_sql}");
    }

    let cte_sql = sink.executor().sql_log.iter().find(|s| s.starts_with("WITH _qv")).unwrap();
    assert!(cte_sql.contains("::pg_catalog.macaddr"), "partial CTE missing macaddr: {cte_sql}");
    assert!(cte_sql.contains("::citext"), "partial CTE missing citext: {cte_sql}");
    assert!(cte_sql.contains("::vector(3)"), "partial CTE missing vector(3): {cte_sql}");

    // Ensure target schema with extension OID (>=16384) inherits validated source deltaring:pg_type
    struct ExtTargetExec {
        inner: RecordingPgExec,
        ext_table: DiscoveredPgTable,
    }
    impl PgSqlExecutor for ExtTargetExec {
        fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> { self.inner.execute_sql(sql) }
        fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> { self.inner.query_has_row(sql) }
        fn inspect_pg_table(&mut self, _ns: &str, _tbl: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
            Ok(Some(self.ext_table.clone()))
        }
    }
    let ext_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        pg_type_field("emb", "vector(3)"),
    ]));
    let ext_batch = RecordBatch::try_new(
        Arc::clone(&ext_schema),
        vec![
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringViewArray::from(vec!["[1,2,3]"])),
        ],
    )
    .unwrap();
    let ext_exec = ExtTargetExec {
        inner: RecordingPgExec::default(),
        ext_table: DiscoveredPgTable {
            rel_oid: 20_000,
            namespace: "public".into(),
            name: "vec_tbl".into(),
            relkind: b'r',
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "emb".into(), type_oid: 16_405, atttypmod: -1 },
            ],
            pk_columns: vec!["id".into()],
        },
    };
    let mut ext_sink = PgTransactionalSink::new(ext_exec, TableId::new("public", "vec_tbl"), vec!["id".into()]);
    TransactionalTableSink::begin_epoch(&mut ext_sink, "deltaring_p1_t2_e1", 1, WriteMode::Upsert).unwrap();
    ext_sink.write_op(SinkWriteOp::Upsert { batch: &ext_batch, changed_cols_mask: None }).unwrap();
    let tok_ext = ext_sink.prepare_epoch("deltaring_p1_t2_e1", 1).unwrap();
    ext_sink.commit_epoch(&tok_ext).unwrap();
    let ext_ins = ext_sink.executor().inner.sql_log.iter().find(|s| s.contains("ON CONFLICT")).unwrap();
    assert!(ext_ins.contains("'[1,2,3]'::vector(3)"), "extension target OID >=16384 must inherit validated pg_type: {ext_ins}");
    assert_eq!(PG_OID_META_KEY, "deltaring:pg_oid");
}

// --- Test 5: Cloud-Aware Doctor (AWS RDS, Supabase, Neon, Slots, Replica Identity, Sink) -------

fn make_pg_job_spec(host: &str, port: u16, mode: &str, flavor: &str) -> deltaring_connector::JobSpec {
    let yaml = format!(
        r#"
version: 1
name: pg-cloud-doctor-test
read_mode: {mode}
write_mode: upsert
source:
  kind: postgres
  host: "{host}"
  port: {port}
  user: sync_user
  database: appdb
  slot_name: dr_slot
  publication: dr_pub
  flavor: {flavor}
tables:
  namespaces: ["public"]
  include: ["public.*"]
sink:
  kind: postgres
  host: "{host}"
  port: {port}
  user: sync_user
  database: appdb
  flavor: {flavor}
state:
  checkpoint_dir: "./scratch/unused_doctor_ckpt"
"#
    );
    parse_job_yaml_expanded(&yaml).unwrap()
}

fn find_check<'a>(checks: &'a [DoctorCheck], name: &str) -> &'a DoctorCheck {
    checks
        .iter()
        .find(|c| c.name == name)
        .unwrap_or_else(|| panic!("missing DoctorCheck '{name}' in {checks:#?}"))
}

#[test]
fn doctor_cloud_rds_supabase_neon_slot_headroom_and_replica_identity() {
    assert!(detect_pooler_endpoint("db.proj.supabase.co", 6543, PgFlavorSpec::Supabase).is_some());
    assert!(detect_pooler_endpoint("ep-cool-pooler.us-east-2.aws.neon.tech", 5432, PgFlavorSpec::Neon).is_some());
    assert!(detect_pooler_endpoint("db.proj.supabase.co", 5432, PgFlavorSpec::Supabase).is_none());

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let srv = thread::spawn(move || {
        // Session 1: AWS RDS healthy (rds_replication member, wal_level=logical, 8/2 slots, PK table OK)
        {
            let (mut s, _) = listener.accept().unwrap();
            let _ = handshake_with_params(&mut s, &[("server_version", "16.4")]);
            // check_pg_replication_priv: rolreplication=f, rolsuper=f -> rds_replication=t
            let q_priv = read_query_sql(&mut s);
            assert!(q_priv.contains("rolreplication"));
            send_rows(&mut s, &[("r", 16, -1), ("s", 16, -1)], &[vec![Some(b"f"), Some(b"f")]], b'I');
            let q_rds = read_query_sql(&mut s);
            assert!(q_rds.contains("pg_has_role(current_user, 'rds_replication', 'MEMBER')"));
            send_rows(&mut s, &[("m", 16, -1), ("e", 16, -1)], &[vec![Some(b"t"), Some(b"t")]], b'I');

            // check_pg_source_cloud: wal_level, slot headroom, replica identity
            assert_eq!(read_query_sql(&mut s), "SHOW wal_level");
            send_rows(&mut s, &[("wal_level", 25, -1)], &[vec![Some(b"logical")]], b'I');
            let q_slots = read_query_sql(&mut s);
            assert!(q_slots.contains("max_replication_slots"));
            send_rows(&mut s, &[("m", 20, -1), ("u", 20, -1), ("h", 20, -1)], &[vec![Some(b"8"), Some(b"2"), Some(b"0")]], b'I');
            let q_ri = read_query_sql(&mut s);
            assert!(q_ri.contains("relreplident"));
            send_rows(
                &mut s,
                &[("n", 19, -1), ("c", 19, -1), ("ri", 25, -1), ("pk", 16, -1)],
                &[vec![Some(b"public"), Some(b"orders"), Some(b"d"), Some(b"t")]],
                b'I',
            );
            finish_terminate(&mut s);
        }

        // Session 2: AWS RDS misconfigured (no rds_replication, wal_level=replica, 0 free slots, bad RI)
        {
            let (mut s, _) = listener.accept().unwrap();
            let _ = handshake_with_params(&mut s, &[("server_version", "15.7")]);
            let _ = read_query_sql(&mut s);
            send_rows(&mut s, &[("r", 16, -1), ("s", 16, -1)], &[vec![Some(b"f"), Some(b"f")]], b'I');
            let _ = read_query_sql(&mut s);
            send_rows(&mut s, &[("m", 16, -1), ("e", 16, -1)], &[vec![Some(b"f"), Some(b"t")]], b'I');

            assert_eq!(read_query_sql(&mut s), "SHOW wal_level");
            send_rows(&mut s, &[("wal_level", 25, -1)], &[vec![Some(b"replica")]], b'I');
            let _ = read_query_sql(&mut s);
            send_rows(&mut s, &[("m", 20, -1), ("u", 20, -1), ("h", 20, -1)], &[vec![Some(b"5"), Some(b"5"), Some(b"0")]], b'I');
            let _ = read_query_sql(&mut s);
            send_rows(
                &mut s,
                &[("n", 19, -1), ("c", 19, -1), ("ri", 25, -1), ("pk", 16, -1)],
                &[
                    vec![Some(b"public"), Some(b"no_ri_tbl"), Some(b"n"), Some(b"t")],
                    vec![Some(b"public"), Some(b"keyless_tbl"), Some(b"d"), Some(b"f")],
                ],
                b'I',
            );
            finish_terminate(&mut s);
        }

        // Session 3: Supabase pooler (port 6543) + Neon pooler (-pooler.) + Sink checks
        {
            let (mut s, _) = listener.accept().unwrap();
            let _ = handshake_with_params(&mut s, &[("server_version", "16.4")]);
            // Supabase source check (low headroom: 4/3 used -> 1 free -> Warn)
            assert_eq!(read_query_sql(&mut s), "SHOW wal_level");
            send_rows(&mut s, &[("wal_level", 25, -1)], &[vec![Some(b"logical")]], b'I');
            let _ = read_query_sql(&mut s);
            send_rows(&mut s, &[("m", 20, -1), ("u", 20, -1), ("h", 20, -1)], &[vec![Some(b"4"), Some(b"3"), Some(b"0")]], b'I');
            let _ = read_query_sql(&mut s);
            send_rows(&mut s, &[("n", 19, -1), ("c", 19, -1), ("ri", 25, -1), ("pk", 16, -1)], &[], b'I');

            // Neon pooler sink check (Prepared2Pc + read-only standby)
            let q_ro = read_query_sql(&mut s);
            assert!(q_ro.contains("pg_is_in_recovery"));
            send_rows(&mut s, &[("rec", 16, -1), ("ro", 25, -1)], &[vec![Some(b"t"), Some(b"on")]], b'I');

            // Healthy primary sink check
            let _ = read_query_sql(&mut s);
            send_rows(&mut s, &[("rec", 16, -1), ("ro", 25, -1)], &[vec![Some(b"f"), Some(b"off")]], b'I');
            finish_terminate(&mut s);
        }

        // Session 4: openGauss compat banner + existing slot at 5/5 capacity (must PASS!)
        {
            let (mut s, _) = listener.accept().unwrap();
            let _ = handshake_with_params(&mut s, &[("server_version", "9.2.4 (openGauss 5.0.0)")]);
            assert_eq!(read_query_sql(&mut s), "SHOW wal_level");
            send_rows(&mut s, &[("wal_level", 25, -1)], &[vec![Some(b"logical")]], b'I');
            let _ = read_query_sql(&mut s);
            // used=5, max=5, but has_our_slot=1 -> Pass!
            send_rows(&mut s, &[("m", 20, -1), ("u", 20, -1), ("h", 20, -1)], &[vec![Some(b"5"), Some(b"5"), Some(b"1")]], b'I');
            let _ = read_query_sql(&mut s);
            send_rows(&mut s, &[("n", 19, -1), ("c", 19, -1), ("ri", 25, -1), ("pk", 16, -1)], &[], b'I');
            finish_terminate(&mut s);
        }
    });

    // 1. Healthy AWS RDS
    let cfg1 = PgReplicationClientConfig::new("127.0.0.1", port, "sync_user", "appdb");
    let mut c1 = PgQueryClient::connect(&cfg1).unwrap();
    let spec_rds = make_pg_job_spec("prod.abc.us-east-1.rds.amazonaws.com", 5432, "snapshot_then_cdc", "rds");
    let mut checks1 = Vec::new();
    check_pg_replication_priv(&mut c1, "sync_user", PgFlavorSpec::Rds, &mut checks1);
    check_pg_source_cloud(&spec_rds, &mut c1, "prod.abc.us-east-1.rds.amazonaws.com", 5432, "sync_user", PgFlavorSpec::Rds, &mut checks1);
    assert_eq!(find_check(&checks1, "source.pg.replication_priv").status, DoctorStatus::Pass);
    assert!(find_check(&checks1, "source.pg.replication_priv").detail.contains("rds_replication"));
    assert_eq!(find_check(&checks1, "source.pg.cloud.wal_level").status, DoctorStatus::Pass);
    assert_eq!(find_check(&checks1, "source.pg.slot_headroom").status, DoctorStatus::Pass);
    assert!(!checks1.iter().any(|c| c.status == DoctorStatus::Fail), "healthy RDS must have zero failures: {checks1:#?}");
    c1.close().unwrap();

    // 2. Misconfigured AWS RDS
    let mut c2 = PgQueryClient::connect(&cfg1).unwrap();
    let mut checks2 = Vec::new();
    check_pg_replication_priv(&mut c2, "sync_user", PgFlavorSpec::Auto, &mut checks2);
    check_pg_source_cloud(&spec_rds, &mut c2, "prod.abc.us-east-1.rds.amazonaws.com", 5432, "sync_user", PgFlavorSpec::Auto, &mut checks2);
    let priv_c = find_check(&checks2, "source.pg.replication_priv");
    assert_eq!(priv_c.status, DoctorStatus::Fail);
    assert!(priv_c.fix_sql.as_deref().unwrap().contains("GRANT rds_replication TO"));
    let wal_c = find_check(&checks2, "source.pg.cloud.wal_level");
    assert_eq!(wal_c.status, DoctorStatus::Fail);
    assert!(wal_c.fix_sql.as_deref().unwrap().contains("rds.logical_replication = 1"));
    assert_eq!(find_check(&checks2, "source.pg.slot_headroom").status, DoctorStatus::Fail);
    assert_eq!(find_check(&checks2, "source.pg.cloud.replica_identity.public.no_ri_tbl").status, DoctorStatus::Fail);
    assert_eq!(find_check(&checks2, "source.pg.cloud.replica_identity.public.keyless_tbl").status, DoctorStatus::Fail);
    c2.close().unwrap();

    // 3. Supabase pooler port 6543 + Neon pooler host & read-only sink
    let mut c3 = PgQueryClient::connect(&cfg1).unwrap();
    let spec_supa = make_pg_job_spec("aws-0-us-east-1.pooler.supabase.com", 6543, "cdc_only", "supabase");
    let mut checks3 = Vec::new();
    check_pg_source_cloud(&spec_supa, &mut c3, "aws-0-us-east-1.pooler.supabase.com", 6543, "sync_user", PgFlavorSpec::Supabase, &mut checks3);
    let pool_c = find_check(&checks3, "source.pg.pooler");
    assert_eq!(pool_c.status, DoctorStatus::Warn);
    assert!(pool_c.detail.contains("5432"));
    assert_eq!(find_check(&checks3, "source.pg.slot_headroom").status, DoctorStatus::Warn);

    let mut sink_bad = Vec::new();
    check_pg_sink_cloud(
        &mut c3,
        "ep-cool-pooler.us-east-2.aws.neon.tech",
        5432,
        PgFlavorSpec::Auto,
        PgSinkCommitMode::Prepared2Pc,
        &mut sink_bad,
    );
    assert_eq!(find_check(&sink_bad, "sink.pg.pooler").status, DoctorStatus::Warn);
    assert_eq!(find_check(&sink_bad, "sink.pg.cloud.prepared_2pc").status, DoctorStatus::Warn);
    assert_eq!(find_check(&sink_bad, "sink.pg.read_only").status, DoctorStatus::Fail);

    let mut sink_ok = Vec::new();
    check_pg_sink_cloud(&mut c3, "db-primary.internal", 5432, PgFlavorSpec::Postgres, PgSinkCommitMode::SingleTxnLedger, &mut sink_ok);
    assert_eq!(find_check(&sink_ok, "sink.pg.read_only").status, DoctorStatus::Pass);
    c3.close().unwrap();

    // 4. openGauss compat warning + full slot table where our slot already exists (Pass!)
    let mut c4 = PgQueryClient::connect(&cfg1).unwrap();
    let spec_og = make_pg_job_spec("10.0.0.8", 5432, "cdc_only", "auto");
    let mut checks4 = Vec::new();
    check_pg_source_cloud(&spec_og, &mut c4, "10.0.0.8", 5432, "sync_user", PgFlavorSpec::Auto, &mut checks4);
    let compat_c = find_check(&checks4, "source.pg.compat");
    assert_eq!(compat_c.status, DoctorStatus::Warn);
    assert!(compat_c.detail.contains("Opengauss"));
    assert_eq!(find_check(&checks4, "source.pg.slot_headroom").status, DoctorStatus::Pass);
    c4.close().unwrap();

    srv.join().unwrap();
}

// --- Test 6: Real Multi-Cert PEM Bundle + SNI server_name TLS Handshake ------------------------

fn make_ca_pair(cn: &str) -> (rcgen::Certificate, CertificateParams, KeyPair) {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(rcgen::DnType::CommonName, cn);
    let key = KeyPair::generate().unwrap();
    let cert = params.self_signed(&key).unwrap();
    (cert, params, key)
}

fn ephemeral_token() -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("ephem_pg_tls_{}_{}", std::process::id(), ns)
}

#[test]
fn real_tls_multi_cert_pem_bundle_and_sni_server_name_handshake() {
    let dir = ScopedTempDir::new("wave_a_pg_multi_ca_tls");
    let sni_host = "ep-neon-prod.us-east-2.aws.neon.tech";
    let cred = ephemeral_token();

    // Build two distinct root CAs (simulating AWS RDS global bundle with multiple regional CAs):
    // CA #1 is a decoy CA placed FIRST; CA #2 signs the server leaf cert!
    let (ca1_cert, _ca1_params, _ca1_key) = make_ca_pair("DeltaRing-Decoy-CA-1");
    let (ca2_cert, ca2_params, ca2_key) = make_ca_pair("DeltaRing-Signing-CA-2");
    let ca2_issuer = Issuer::from_params(&ca2_params, &ca2_key);

    let leaf_params = CertificateParams::new(vec![sni_host.to_string()]).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca2_issuer).unwrap();

    let multi_ca_path = dir.join("rds-multi-bundle.pem");
    std::fs::write(&multi_ca_path, format!("{}\n{}", ca1_cert.pem(), ca2_cert.pem())).unwrap();
    let decoy_only_path = dir.join("decoy-only.pem");
    std::fs::write(&decoy_only_path, ca1_cert.pem()).unwrap();

    let server_cfg = Arc::new(
        ServerConfig::builder_with_provider(ring_crypto_provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(leaf_cert.der().to_vec())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
            )
            .unwrap(),
    );

    let seen_snis: Arc<Mutex<Vec<Option<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen_snis_srv = Arc::clone(&seen_snis);
    let cred_srv = cred.clone();

    let srv = thread::spawn(move || {
        // 4 connections: PgQueryClient OK, PgReplicationClient OK, wrong SNI FAIL, decoy-only CA FAIL
        for _ in 0..4 {
            let (mut sock, _) = listener.accept().unwrap();
            let cfg = Arc::clone(&server_cfg);
            let snis = Arc::clone(&seen_snis_srv);
            let expected_pw = cred_srv.clone();
            thread::spawn(move || {
                let _ = sock.set_read_timeout(Some(Duration::from_secs(3)));
                let _ = sock.set_write_timeout(Some(Duration::from_secs(3)));
                let mut ssl_req = [0u8; 8];
                if sock.read_exact(&mut ssl_req).is_err() {
                    return;
                }
                assert_eq!(&ssl_req, &[0, 0, 0, 8, 0x04, 0xD2, 0x16, 0x2F]);
                let _ = sock.write_all(b"S");
                let _ = sock.flush();

                let mut conn = rustls::ServerConnection::new(cfg).unwrap();
                let mut tls = rustls::Stream::new(&mut conn, &mut sock);
                let mut len_buf = [0u8; 4];
                if tls.read_exact(&mut len_buf).is_err() {
                    return; // Client rejected cert or SNI during TLS handshake!
                }
                let got_sni = tls.conn.server_name().map(str::to_string);
                snis.lock().unwrap().push(got_sni);

                let slen = i32::from_be_bytes(len_buf) as usize;
                let mut sbody = vec![0u8; slen.saturating_sub(4)];
                if tls.read_exact(&mut sbody).is_err() {
                    return;
                }
                let tokens: Vec<&str> = sbody[4..]
                    .split(|&b| b == 0)
                    .filter(|p| !p.is_empty())
                    .map(|p| std::str::from_utf8(p).unwrap())
                    .collect();
                let kv: Vec<(&str, &str)> = tokens.as_chunks::<2>().0.iter().map(|c| (c[0], c[1])).collect();
                assert!(kv.contains(&("options", "endpoint=ep-neon-prod")));

                write_pg_frame(&mut tls, b'R', &3i32.to_be_bytes());
                let Some((b'p', pw)) = read_frontend_frame(&mut tls) else { return };
                assert_eq!(pw, format!("{expected_pw}\0").into_bytes());
                write_pg_frame(&mut tls, b'R', &0i32.to_be_bytes());
                send_param_status(&mut tls, "server_version", "16.4");
                write_pg_frame(&mut tls, b'Z', b"I");

                while let Some((tag, body)) = read_frontend_frame(&mut tls) {
                    if tag == b'X' {
                        break;
                    }
                    if tag == b'Q' {
                        let sql = String::from_utf8_lossy(&body);
                        if sql.starts_with("IDENTIFY_SYSTEM") {
                            let mut d = Vec::new();
                            d.extend_from_slice(&4i16.to_be_bytes());
                            for val in [b"99999".as_slice(), b"1", b"0/2000000", b"neondb"] {
                                d.extend_from_slice(&(val.len() as i32).to_be_bytes());
                                d.extend_from_slice(val);
                            }
                            write_pg_frame(&mut tls, b'D', &d);
                            write_pg_frame(&mut tls, b'C', b"IDENTIFY_SYSTEM\0");
                            write_pg_frame(&mut tls, b'Z', b"I");
                        } else {
                            send_rows(&mut tls, &[("v", 23, -1)], &[vec![Some(b"42")]], b'I');
                        }
                    }
                }
            });
        }
    });

    let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "neon_user", "neondb");
    cfg.auth_credential = Some(cred);
    cfg.startup_options = Some("endpoint=ep-neon-prod".into());
    cfg.tls = Some(TlsConfigSpec {
        mode: TlsModeSpec::VerifyFull,
        ca_cert_path: Some(multi_ca_path.clone()),
        server_name: Some(sni_host.into()),
        ..Default::default()
    });

    // 1. PgQueryClient succeeds with multi-cert bundle (CA #2) + SNI override
    let mut q = PgQueryClient::connect(&cfg).unwrap();
    assert!(q.is_tls());
    assert_eq!(q.capabilities().flavor, PgFlavorSpec::Neon);
    assert_eq!(q.capabilities().server_version_num, 160_004);
    assert_eq!(q.query_rows("SELECT 42").unwrap().rows[0][0].as_deref(), Some(b"42".as_slice()));
    q.close().unwrap();

    // 2. PgReplicationClient succeeds over multi-cert bundle + SNI override
    let mut r = PgReplicationClient::connect(&cfg).unwrap();
    assert!(r.is_tls());
    assert_eq!(r.capabilities().flavor, PgFlavorSpec::Neon);
    assert_eq!(r.identify_system().unwrap().system_id, "99999");
    r.close().unwrap();

    // 3. Wrong SNI server_name MUST fail VerifyFull
    let mut bad_sni = cfg.clone();
    bad_sni.tls.as_mut().unwrap().server_name = Some("wrong-host.aws.neon.tech".into());
    assert!(PgQueryClient::connect(&bad_sni).is_err(), "mismatched SNI must fail VerifyFull");

    // 4. Decoy CA #1 alone (without CA #2) MUST fail VerifyFull
    let mut bad_ca = cfg;
    bad_ca.tls.as_mut().unwrap().ca_cert_path = Some(decoy_only_path);
    assert!(PgQueryClient::connect(&bad_ca).is_err(), "bundle missing signing CA #2 must fail");

    srv.join().unwrap();
    let snis = seen_snis.lock().unwrap();
    assert_eq!(snis.len(), 2, "only the 2 valid TLS handshakes should complete startup");
    assert!(snis.iter().all(|s| s.as_deref() == Some(sni_host)));
}
