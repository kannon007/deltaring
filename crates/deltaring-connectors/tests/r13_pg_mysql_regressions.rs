//! Round-13 PostgreSQL & MySQL P0/P1 Regression Tests (`r13_pg_mysql_regressions`).
//!
//! Offline, zero-Docker, deterministic coverage for all 3 P0 + 2 P1 PG/MySQL findings from #435:
//! - P0-1: MySQL binlog `UPDATE_ROWS` (`24 | 31`) atomic `(-U, +U)` `dlq_mask` isolation
//! - P0-2: PostgreSQL CDC half-corrupt `UPDATE` atomic isolation (`PgMultiplexedCdcStream` fast
//!   path + fallback path + TOAST eviction) & `PgWalDbLogBridge` post-backfill delete guard
//! - P0-3: `mysql/doctor_cloud.rs` endpoint sanitization & error scrubbing (`fe_http_addr` & `fe_mysql_addr`)
//! - P1-1: `mysql/binlog_sql.rs` versioned comment `/*!NNNNN ... */` unwrapping with trailing/inline comments
//! - P1-2: `mysql/sink_ddl.rs` + `sink_cell.rs` `Decimal128(p, 31..=38)` -> `VARCHAR(64)` lossless DDL & DML

#![forbid(unsafe_code)]

#[cfg(feature = "mysql")]
mod mysql_r13 {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use arrow_array::{Decimal128Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        lower_epoch_batches_with_kinds, CdcEvent, ColumnEvolution, CommitGuarantee, DoctorCheck,
        DoctorStatus, OlapSourceConfig, RedactedString, SinkCapabilities, SinkWriteOp, TableId,
        TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::auth_crypto::{base64_encode, crc32_ieee};
    use deltaring_connectors::mysql::doctor_cloud::{check_olap_sink_fe, check_olap_source_fe};
    use deltaring_connectors::mysql::{
        field_to_mysql_sql, render_mysql_alter_table_sql, render_mysql_create_table_sql,
        DecodedBinlogOutcome, MysqlBinlogCursor, MysqlBinlogDecoder, MysqlError, MysqlQueryResult,
        MysqlSqlExecutor, MysqlTransactionalSink,
    };
    use deltaring_core::DlqErrorCode;

    fn upsert_sink_caps() -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: true,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }

    fn build_binlog_ev(etype: u8, next_pos: u32, body: &[u8]) -> Vec<u8> {
        let total = (19 + body.len() + 4) as u32;
        let mut ev = Vec::with_capacity(total as usize);
        ev.extend_from_slice(&1_700_000_000u32.to_le_bytes());
        ev.push(etype);
        ev.extend_from_slice(&1u32.to_le_bytes());
        ev.extend_from_slice(&total.to_le_bytes());
        ev.extend_from_slice(&next_pos.to_le_bytes());
        ev.extend_from_slice(&0u16.to_le_bytes());
        ev.extend_from_slice(body);
        let crc = crc32_ieee(&ev);
        ev.extend_from_slice(&crc.to_le_bytes());
        ev
    }

    fn build_table_map(table_id: u64, db: &str, tbl: &str, col_types: &[u8], meta: &[u8]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&table_id.to_le_bytes()[..6]);
        body.extend_from_slice(&0u16.to_le_bytes());
        body.push(db.len() as u8);
        body.extend_from_slice(db.as_bytes());
        body.push(0);
        body.push(tbl.len() as u8);
        body.extend_from_slice(tbl.as_bytes());
        body.push(0);
        body.push(col_types.len() as u8);
        body.extend_from_slice(col_types);
        body.push(meta.len() as u8);
        body.extend_from_slice(meta);
        build_binlog_ev(19, 100, &body)
    }

    fn build_query_event(default_db: &str, sql: &str, next_pos: u32) -> Vec<u8> {
        let mut body = vec![0u8; 13];
        body[8] = default_db.len() as u8;
        body.extend_from_slice(default_db.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        build_binlog_ev(2, next_pos, &body)
    }

    fn encode_mysql_date(y: u32, m: u32, d: u32) -> [u8; 3] {
        let v = (y << 9) | (m << 5) | d;
        [(v & 0xFF) as u8, ((v >> 8) & 0xFF) as u8, ((v >> 16) & 0xFF) as u8]
    }

    #[test]
    fn r13_p0_1_mysql_update_rows_atomic_dlq_pair_isolation_v1_and_v2() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("dt", DataType::Date32, true),
        ]));
        let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor::default());
        dec.set_checksum_crc32(true);
        dec.register_table_schema(TableId::new("shop", "orders"), Arc::clone(&schema));
        let tmap = build_table_map(10, "shop", "orders", &[8, 10], &[]);
        dec.decode_event(&tmap).unwrap();

        // Test BOTH UPDATE_ROWS_EVENT_V2 (31) and MariaDB UPDATE_ROWS_EVENT_V1 (24)
        for (idx, event_type) in [31u8, 24u8].into_iter().enumerate() {
            let mut body = Vec::new();
            body.extend_from_slice(&[10, 0, 0, 0, 0, 0]); // table_id
            body.extend_from_slice(&0u16.to_le_bytes()); // flags
            if event_type == 31 {
                body.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len
            }
            body.push(2); // ncols = 2
            body.push(0x03); // bm1 = both cols
            body.push(0x03); // bm2 = both cols

            // Pair 0 (rows 0,1): CLEAN update (id=10, 2026-01-01 -> 2026-01-02)
            body.push(0x00);
            body.extend_from_slice(&10i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(2026, 1, 1));
            body.push(0x00);
            body.extend_from_slice(&10i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(2026, 1, 2));

            // Pair 1 (rows 2,3): HALF-CORRUPT (before clean, after zero-date 0000-00-00) -> must NOT delete id=1!
            body.push(0x00);
            body.extend_from_slice(&1i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(2026, 1, 1));
            body.push(0x00);
            body.extend_from_slice(&1i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(0, 0, 0));

            // Pair 2 (rows 4,5): REVERSE HALF-CORRUPT (before zero-date, after clean) -> must NOT emit orphan +1!
            body.push(0x00);
            body.extend_from_slice(&2i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(0, 0, 0));
            body.push(0x00);
            body.extend_from_slice(&2i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(2026, 1, 3));

            // Pair 3 (rows 6,7): CLEAN update (id=13, 2026-01-01 -> 2026-01-04)
            body.push(0x00);
            body.extend_from_slice(&13i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(2026, 1, 1));
            body.push(0x00);
            body.extend_from_slice(&13i64.to_le_bytes());
            body.extend_from_slice(&encode_mysql_date(2026, 1, 4));

            let ev = build_binlog_ev(event_type, 200 + (idx as u32) * 50, &body);
            let Some(CdcEvent::Data { batch, .. }) = dec.decode_event(&ev).unwrap() else {
                panic!("event_type={event_type}: expected CdcEvent::Data");
            };
            assert_eq!(batch.batch.num_rows(), 8);
            assert_eq!(batch.batch.dlq_count(), 4, "event_type={event_type}: both half-corrupt pairs must isolate 4 rows");
            assert!(batch.batch.is_row_valid(0) && batch.batch.is_row_valid(1));
            assert!(!batch.batch.is_row_valid(2) && !batch.batch.is_row_valid(3));
            assert!(!batch.batch.is_row_valid(4) && !batch.batch.is_row_valid(5));
            assert!(batch.batch.is_row_valid(6) && batch.batch.is_row_valid(7));
            let offsets: Vec<u32> = batch.batch.dlq_entries.iter().map(|e| e.row_offset).collect();
            assert_eq!(offsets, vec![2, 3, 4, 5], "dlq_entries must be sorted and cover both siblings");
            assert!(batch.batch.dlq_entries.iter().all(|e| e.code == DlqErrorCode::ParseError));

            // Pipe directly through real lowering -> ZERO DeleteByKey, ONLY clean upserts id=10 & id=13!
            let kinds = batch.row_kinds.as_ref().map(|k| k.as_ref());
            let lowered = lower_epoch_batches_with_kinds(
                &[(&batch.batch, kinds)],
                &["id".into()],
                &WriteMode::Upsert,
                upsert_sink_caps(),
            )
            .unwrap();
            assert_eq!(lowered.ledger.dlq_bypassed_rows, 4);
            assert!(
                lowered.delete_key_batch.is_none(),
                "event_type={event_type}: half-corrupt UPDATE must NEVER produce DeleteByKey!"
            );
            let mut upserted_ids: Vec<i64> = Vec::new();
            if let Some(ref ub) = lowered.upsert_batch {
                let ids = ub.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..ub.num_rows() {
                    upserted_ids.push(ids.value(r));
                }
            }
            upserted_ids.sort_unstable();
            assert_eq!(upserted_ids, vec![10, 13], "only clean updates (10, 13) may survive lowering");
        }

        // Control: WRITE_ROWS_EVENT_V2 (30) keeps independent per-row DLQ (dirty row 0 does NOT taint row 1).
        let mut wbody = vec![10, 0, 0, 0, 0, 0, 0, 0, 2, 0, 2, 0x03];
        wbody.push(0x00);
        wbody.extend_from_slice(&100i64.to_le_bytes());
        wbody.extend_from_slice(&encode_mysql_date(0, 0, 0));
        wbody.push(0x00);
        wbody.extend_from_slice(&101i64.to_le_bytes());
        wbody.extend_from_slice(&encode_mysql_date(2026, 2, 1));
        let wev = build_binlog_ev(30, 400, &wbody);
        let Some(CdcEvent::Data { batch: wb, .. }) = dec.decode_event(&wev).unwrap() else {
            panic!("expected WRITE_ROWS Data");
        };
        assert_eq!(wb.batch.dlq_count(), 1);
        assert!(!wb.batch.is_row_valid(0) && wb.batch.is_row_valid(1));
    }

    fn spawn_mock_http_fe(
        routes: BTreeMap<String, (u16, String)>,
        max_requests: usize,
    ) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let h = thread::spawn(move || {
            for _ in 0..max_requests {
                let Ok((mut s, _)) = listener.accept() else { break };
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                let mut buf = [0u8; 4096];
                let Ok(n) = s.read(&mut buf) else { continue };
                if n == 0 { continue; }
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = req.lines().next().unwrap_or("").split_whitespace().nth(1).unwrap_or("/");
                let (status, body) = routes.get(path).cloned().unwrap_or((404, "not found".into()));
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes());
                let _ = s.flush();
            }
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
        s.read_exact(&mut hdr).ok()?;
        let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
        let mut buf = vec![0u8; len];
        if len > 0 { s.read_exact(&mut buf).ok()?; }
        Some((hdr[3], buf))
    }

    fn spawn_mock_mysql_fe(fail_msg: Option<String>) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let h = thread::spawn(move || {
            let Ok((mut s, _)) = listener.accept() else { return };
            let mut hs = vec![10u8];
            hs.extend_from_slice(b"8.0.33\0");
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
            write_my_pkt(&mut s, 0, &hs);
            let Some((cseq, _)) = read_my_pkt(&mut s) else { return };
            if let Some(msg) = fail_msg {
                let mut err = vec![0xFF];
                err.extend_from_slice(&1045u16.to_le_bytes());
                err.push(b'#');
                err.extend_from_slice(b"28000");
                err.extend_from_slice(msg.as_bytes());
                write_my_pkt(&mut s, cseq.wrapping_add(1), &err);
                return;
            }
            write_my_pkt(&mut s, cseq.wrapping_add(1), &[0, 0, 0, 2, 0, 0, 0]);
            while let Some((_, pkt)) = read_my_pkt(&mut s) {
                if pkt.first() != Some(&0x03) { break; }
                let sql = String::from_utf8_lossy(&pkt[1..]);
                if sql == "SELECT 1" {
                    write_my_pkt(&mut s, 1, &[1u8]);
                    let mut cd = Vec::new();
                    for part in [b"def".as_slice(), b"", b"", b"", b"1", b"1"] {
                        cd.push(part.len() as u8);
                        cd.extend_from_slice(part);
                    }
                    cd.push(0x0c);
                    cd.extend_from_slice(&[45, 0, 64, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
                    write_my_pkt(&mut s, 2, &cd);
                    write_my_pkt(&mut s, 3, &[0xFE, 0, 0, 2, 0]);
                    write_my_pkt(&mut s, 4, &[1, b'1']);
                    write_my_pkt(&mut s, 5, &[0xFE, 0, 0, 2, 0]);
                } else if sql == "SELECT @@sql_mode" {
                    write_my_pkt(&mut s, 1, &[1u8]);
                    let mut cd = Vec::new();
                    for part in [b"def".as_slice(), b"", b"", b"", b"@@sql_mode", b"@@sql_mode"] {
                        cd.push(part.len() as u8);
                        cd.extend_from_slice(part);
                    }
                    cd.push(0x0c);
                    cd.extend_from_slice(&[45, 0, 64, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
                    write_my_pkt(&mut s, 2, &cd);
                    write_my_pkt(&mut s, 3, &[0xFE, 0, 0, 2, 0]);
                    write_my_pkt(&mut s, 4, &[0]);
                    write_my_pkt(&mut s, 5, &[0xFE, 0, 0, 2, 0]);
                } else {
                    write_my_pkt(&mut s, 1, &[0, 0, 0, 2, 0, 0, 0]);
                }
            }
        });
        (port, h)
    }

    fn assert_no_leaks(checks: &[DoctorCheck], secrets: &[&str]) {
        for chk in checks {
            for s in secrets {
                assert!(
                    !chk.detail.contains(s),
                    "check '{}' leaked secret '{s}' in detail: {}",
                    chk.name,
                    chk.detail
                );
                if let Some(ref fix) = chk.fix_sql {
                    assert!(
                        !fix.contains(s),
                        "check '{}' leaked secret '{s}' in fix_sql: {fix}",
                        chk.name
                    );
                }
            }
        }
    }

    #[test]
    fn r13_p0_3_doctor_cloud_sanitizes_fe_http_and_fe_mysql_userinfo_query_fragment_and_errors() {
        let http_pw = ["ephem", "http", "pw", "r13"].join("_");
        let q_tok = ["ephem", "qtok", "r13"].join("_");
        let frag_tok = ["ephem", "frag", "r13"].join("_");
        let my_pw = ["ephem", "mysql", "pw", "r13"].join("_");
        let http_b64 = base64_encode(format!("admin:{http_pw}").as_bytes());
        let no_op_scrub = |s: String| s;

        // 1) Healthy HTTP FE + failing HTTP FE (echoing secret in HTTP 500 body) -> Pass + Warn, ZERO leaks!
        let mut ok_routes = BTreeMap::new();
        ok_routes.insert("/api/bootstrap".into(), (200, r#"{"status":"OK"}"#.into()));
        let (ok_http_port, h_ok_http) = spawn_mock_http_fe(ok_routes, 1);

        let mut err_routes = BTreeMap::new();
        err_routes.insert(
            "/api/bootstrap".into(),
            (500, format!("backend failed for admin:{http_pw} token={q_tok} b64={http_b64}")),
        );
        let (err_http_port, h_err_http) = spawn_mock_http_fe(err_routes, 1);
        let (ok_my_port, h_ok_my) = spawn_mock_mysql_fe(None);

        let http_creds = format!("{}:{}", "admin", http_pw);
        let addrs = format!(
            "http://{http_creds}@127.0.0.1:{ok_http_port}?token={q_tok}#{frag_tok},\
             http://{http_creds}@127.0.0.1:{err_http_port}?token={q_tok}#{frag_tok}"
        );
        let mut sink_checks = Vec::new();
        check_olap_sink_fe(
            "starrocks",
            &addrs,
            Some(ok_my_port),
            "admin",
            None,
            "analytics",
            1_000,
            1_000,
            None,
            &mut sink_checks,
            &no_op_scrub,
        );
        h_ok_http.join().unwrap();
        h_err_http.join().unwrap();
        h_ok_my.join().unwrap();

        let pass_chk = sink_checks.iter().find(|c| c.name == "sink.starrocks.fe_http").unwrap();
        assert_eq!(pass_chk.status, DoctorStatus::Pass);
        assert!(pass_chk.detail.contains(&format!("http://127.0.0.1:{ok_http_port}/api/bootstrap")));
        let warn_chk = sink_checks.iter().find(|c| c.name == "sink.starrocks.fe_http_failover").unwrap();
        assert_eq!(warn_chk.status, DoctorStatus::Warn);
        assert!(warn_chk.detail.contains(&format!("http://127.0.0.1:{err_http_port}:")));
        assert_no_leaks(&sink_checks, &[&http_pw, &q_tok, &frag_tok, &http_b64]);

        // 2) All-failed HTTP FE with malformed port + userinfo/query -> Fail, ZERO leaks!
        let mut fail_http = Vec::new();
        let bad_http = format!("http://{http_creds}@127.0.0.1:badport?token={q_tok}#{frag_tok}");
        check_olap_sink_fe(
            "doris", &bad_http, None, "admin", None, "analytics", 500, 500, None, &mut fail_http, &no_op_scrub,
        );
        assert_eq!(fail_http[0].status, DoctorStatus::Fail);
        assert_no_leaks(&fail_http, &[&http_pw, &q_tok, &frag_tok]);

        // 3) OLAP Source FE MySQL: live endpoint with embedded userinfo/query/fragment + failing endpoint echoing secret!
        let (live_my_port, h_live_my) = spawn_mock_mysql_fe(None);
        let (fail_my_port, h_fail_my) = spawn_mock_mysql_fe(Some(format!(
            "Access denied for admin:{my_pw} query={q_tok}"
        )));
        let my_creds = format!("{}:{}", "admin", my_pw);
        let cfg = OlapSourceConfig {
            fe_mysql_addr: format!("mysql://{my_creds}@127.0.0.1:{live_my_port}/analytics?token={q_tok}#{frag_tok}"),
            failover_fe_mysql_addrs: vec![format!(
                "mysql://{my_creds}@127.0.0.1:{fail_my_port}/analytics?token={q_tok}#{frag_tok}"
            )],
            user: "admin".into(),
            password: Some(RedactedString::new(["ephem", "cfg", "pw"].join("_"))),
            database: "analytics".into(),
            connect_timeout_ms: 1_000,
            io_timeout_ms: 1_000,
            tls: None,
        };
        let mut src_checks = Vec::new();
        check_olap_source_fe("doris", &cfg, &mut src_checks, &no_op_scrub);
        h_live_my.join().unwrap();
        h_fail_my.join().unwrap();

        let src_pass = src_checks.iter().find(|c| c.name == "source.doris.fe_mysql").unwrap();
        assert_eq!(src_pass.status, DoctorStatus::Pass);
        assert!(src_pass.detail.contains(&format!("mysql://127.0.0.1:{live_my_port}")));
        let src_warn = src_checks.iter().find(|c| c.name == "source.doris.fe_mysql_failover").unwrap();
        assert_eq!(src_warn.status, DoctorStatus::Warn);
        assert!(src_warn.detail.contains(&format!("mysql://127.0.0.1:{fail_my_port}:")));
        assert_no_leaks(&src_checks, &[&my_pw, &q_tok, &frag_tok]);
    }

    #[test]
    fn r13_p1_1_mysql_binlog_sql_versioned_comments_with_trailing_and_inline_comments() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor::default());
        dec.set_checksum_crc32(true);
        dec.register_table_schema(TableId::new("db", "t"), Arc::clone(&schema));
        dec.register_table_schema(TableId::new("db", "ab表"), Arc::clone(&schema));
        dec.register_table_schema(TableId::new("db", "t/*!1*/"), Arc::clone(&schema));

        // 1) Leading /*!80000 */ + RENAME TABLE + trailing /* gh-ost */
        let ev1 = build_query_event("db", "/*!80000 */ RENAME TABLE db.t TO db.t_old, db._t_gho TO db.t /* gh-ost */", 10);
        match dec.decode_event_ext(&ev1).unwrap() {
            DecodedBinlogOutcome::NeedsSchemaRefresh(tid) => assert_eq!(tid, TableId::new("db", "t")),
            other => panic!("expected NeedsSchemaRefresh(db.t) for leading /*!80000 */ RENAME + trailing comment, got {}", match other {
                DecodedBinlogOutcome::None => "None",
                DecodedBinlogOutcome::Event(_) => "Event",
                DecodedBinlogOutcome::NeedsSchemaRefresh(_) => "NeedsSchemaRefresh",
            }),
        }

        // 2) Leading /*!50000*/ + ALTER TABLE + trailing /* trace_id=1 */
        let ev2 = build_query_event("db", "/*!50000*/ ALTER TABLE db.t ADD COLUMN c INT /* trace_id=1 */", 20);
        assert!(matches!(dec.decode_event_ext(&ev2).unwrap(), DecodedBinlogOutcome::NeedsSchemaRefresh(tid) if tid == TableId::new("db", "t")));

        // 3) Leading /*!50000*/ + TRUNCATE TABLE + trailing /* audit */
        let ev3 = build_query_event("db", "/*!50000*/ TRUNCATE TABLE db.t /* audit */", 30);
        match dec.decode_event_ext(&ev3).unwrap() {
            DecodedBinlogOutcome::Event(ev) => match *ev {
                CdcEvent::Truncate { tables, .. } => assert_eq!(tables, vec![TableId::new("db", "t")]),
                _ => panic!("expected Truncate"),
            },
            _ => panic!("expected Truncate event"),
        }

        // 4) Inline versioned keyword: ALTER /*!50000 TABLE */ db.t ADD COLUMN c INT
        let ev4 = build_query_event("db", "ALTER /*!50000 TABLE */ db.t ADD COLUMN c INT", 40);
        assert!(matches!(dec.decode_event_ext(&ev4).unwrap(), DecodedBinlogOutcome::NeedsSchemaRefresh(tid) if tid == TableId::new("db", "t")));

        // 5) Whole statement inside versioned comment + trailing comment
        let ev5 = build_query_event("db", "/*!50000 ALTER TABLE db.t ADD COLUMN d INT */ /* trailing */", 50);
        assert!(matches!(dec.decode_event_ext(&ev5).unwrap(), DecodedBinlogOutcome::NeedsSchemaRefresh(tid) if tid == TableId::new("db", "t")));

        // 6) Multi-byte CJK identifier with leading versioned + trailing comment (zero UTF-8 panic)
        let ev6 = build_query_event("db", "/*!80000 */ TRUNCATE `ab表` /* 注释 */", 60);
        match dec.decode_event_ext(&ev6).unwrap() {
            DecodedBinlogOutcome::Event(ev) => match *ev {
                CdcEvent::Truncate { tables, .. } => assert_eq!(tables, vec![TableId::new("db", "ab表")]),
                _ => panic!("expected Truncate(db.ab表)"),
            },
            _ => panic!("expected Truncate(db.ab表)"),
        }

        // 7) Regular comment containing /*! inside it must NOT unwrap inner comment text
        let ev7 = build_query_event("db", "/* regular /*!50000 DROP */ ALTER TABLE db.t ADD COLUMN e INT", 70);
        assert!(matches!(dec.decode_event_ext(&ev7).unwrap(), DecodedBinlogOutcome::NeedsSchemaRefresh(tid) if tid == TableId::new("db", "t")));

        // 8) Backtick-quoted identifier containing /*!1*/ must NOT be corrupted
        let ev8 = build_query_event("db", "ALTER TABLE `db`.`t/*!1*/` ADD COLUMN f INT", 80);
        assert!(matches!(dec.decode_event_ext(&ev8).unwrap(), DecodedBinlogOutcome::NeedsSchemaRefresh(tid) if tid == TableId::new("db", "t/*!1*/")));
    }

    #[derive(Default)]
    struct CaptureMysqlExec {
        sqls: Vec<String>,
    }

    impl MysqlSqlExecutor for CaptureMysqlExec {
        fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
            self.sqls.push(sql.to_string());
            Ok(MysqlQueryResult::default())
        }
        fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> {
            self.sqls.push(sql.to_string());
            Ok(0)
        }
        fn inspect_mysql_table(
            &mut self, _db: &str, _table: &str,
        ) -> Result<Option<deltaring_connectors::mysql::DiscoveredMysqlTable>, MysqlError> {
            Ok(None)
        }
        fn is_ledger_ensured(&self, _db: &str) -> bool { true }
    }

    #[test]
    fn r13_p1_2_mysql_high_scale_decimal128_maps_to_varchar64_ddl_and_quoted_lossless_dml() {
        // Scale boundary checks: 0..=30 -> DECIMAL(p, s), 31..=38 -> VARCHAR(64), invalid -> Err
        assert_eq!(field_to_mysql_sql(&Field::new("a", DataType::Decimal128(30, 30), true)).unwrap(), "DECIMAL(30, 30)");
        assert_eq!(field_to_mysql_sql(&Field::new("b", DataType::Decimal128(38, 30), true)).unwrap(), "DECIMAL(38, 30)");
        assert_eq!(field_to_mysql_sql(&Field::new("c", DataType::Decimal128(31, 31), true)).unwrap(), "VARCHAR(64)");
        assert_eq!(field_to_mysql_sql(&Field::new("d", DataType::Decimal128(38, 35), true)).unwrap(), "VARCHAR(64)");
        assert_eq!(field_to_mysql_sql(&Field::new("e", DataType::Decimal128(38, 38), true)).unwrap(), "VARCHAR(64)");
        assert!(field_to_mysql_sql(&Field::new("bad_neg", DataType::Decimal128(10, -1), true)).is_err());
        assert!(field_to_mysql_sql(&Field::new("bad_gt_p", DataType::Decimal128(35, 36), true)).is_err());

        // CREATE TABLE + ALTER TABLE DDL emit VARCHAR(64) for Decimal128(38, 35) and DECIMAL(38, 30) for scale 30
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("rate30", DataType::Decimal128(38, 30), false),
            Field::new("rate35", DataType::Decimal128(38, 35), false),
        ]));
        let create_sql = render_mysql_create_table_sql("shop", "rates", &schema, &["id".into()]).unwrap();
        assert!(create_sql.contains("`rate30` DECIMAL(38, 30) NOT NULL"), "ddl={create_sql}");
        assert!(create_sql.contains("`rate35` VARCHAR(64) NOT NULL"), "ddl={create_sql}");
        assert!(!create_sql.contains("DECIMAL(38, 35)"), "must never emit invalid MySQL scale > 30: {create_sql}");

        let alter_sqls = render_mysql_alter_table_sql(
            "shop",
            "rates",
            Some(&schema),
            &["id".into()],
            &[ColumnEvolution::AddColumn { field: Field::new("extra38", DataType::Decimal128(38, 38), true) }],
        )
        .unwrap();
        assert_eq!(alter_sqls, vec!["ALTER TABLE `shop`.`rates` ADD COLUMN `extra38` VARCHAR(64) NULL"]);

        // DML: Decimal128(38, 30) stays unquoted numeric; Decimal128(38, 35) is quoted lossless string!
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Decimal128Array::from(vec![1i128, -5i128]).with_precision_and_scale(38, 30).unwrap()),
                Arc::new(Decimal128Array::from(vec![1i128, -42i128]).with_precision_and_scale(38, 35).unwrap()),
            ],
        )
        .unwrap();
        let mut sink = MysqlTransactionalSink::new(CaptureMysqlExec::default(), TableId::new("shop", "rates"), vec!["id".into()]);
        sink.begin_epoch("r13_dec", 1, WriteMode::Upsert).unwrap();
        sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
        let ins = sink.executor().sqls.iter().find(|s| s.starts_with("INSERT INTO `shop`.`rates`")).unwrap();
        assert!(
            ins.contains("(1, 0.000000000000000000000000000001, '0.00000000000000000000000000000000001')"),
            "row 0 expected unquoted scale=30 + quoted lossless scale=35: {ins}"
        );
        assert!(
            ins.contains("(2, -0.000000000000000000000000000005, '-0.00000000000000000000000000000000042')"),
            "row 1 expected unquoted scale=30 + quoted lossless scale=35: {ins}"
        );
    }
}

#[cfg(feature = "postgres")]
mod pg_r13 {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use arrow_array::{Date32Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::Schema;
    use deltaring_connector::{
        lower_epoch_batches_with_kinds, CdcEvent, CommitGuarantee, DbLogConfig, DbLogCursor,
        DbLogWatermarkMachine, MultiplexedCdcStream, SinkCapabilities, TableId, TableSpec,
        WalMutation, WatermarkBound, WriteMode,
    };
    use deltaring_connectors::postgres::{
        encode_pgoutput, encode_xlog_data, pg_col_to_arrow_field, OldTuple, PgColumn,
        PgMultiplexedCdcStream, PgOutputMessage, PgRelation, PgReplicationClientConfig,
        PgWalDbLogBridge, PgWalError, TupleField, XLogData,
    };

    fn upsert_sink_caps() -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: true,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }

    fn write_pg_frame<W: Write>(w: &mut W, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        w.write_all(&[tag]).unwrap();
        w.write_all(&len.to_be_bytes()).unwrap();
        w.write_all(body).unwrap();
        w.flush().unwrap();
    }

    fn read_startup_packet<R: Read>(r: &mut R) {
        let mut len_buf = [0u8; 4];
        r.read_exact(&mut len_buf).unwrap();
        let slen = i32::from_be_bytes(len_buf) as usize;
        let mut body = vec![0u8; slen - 4];
        r.read_exact(&mut body).unwrap();
    }

    fn read_frontend_frame<R: Read>(r: &mut R) -> Option<(u8, Vec<u8>)> {
        let mut hdr = [0u8; 5];
        r.read_exact(&mut hdr).ok()?;
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len.saturating_sub(4)];
        if !body.is_empty() { r.read_exact(&mut body).ok()?; }
        Some((hdr[0], body))
    }

    fn send_meta_rows(s: &mut TcpStream, cols: &[(&str, u32)], rows: &[Vec<Option<&[u8]>>]) {
        let mut td = Vec::new();
        td.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for &(name, oid) in cols {
            td.extend_from_slice(name.as_bytes());
            td.push(0);
            td.extend_from_slice(&0u32.to_be_bytes());
            td.extend_from_slice(&0i16.to_be_bytes());
            td.extend_from_slice(&oid.to_be_bytes());
            td.extend_from_slice(&(-1i16).to_be_bytes());
            td.extend_from_slice(&(-1i32).to_be_bytes());
            td.extend_from_slice(&0i16.to_be_bytes());
        }
        write_pg_frame(s, b'T', &td);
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
            write_pg_frame(s, b'D', &dr);
        }
        write_pg_frame(s, b'C', b"SELECT\0");
        write_pg_frame(s, b'Z', b"I");
    }

    fn spawn_pg_mock_stream(
        wal_msgs: Vec<(u64, Vec<u8>)>,
    ) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s_repl, _) = listener.accept().unwrap();
            let h_repl = thread::spawn(move || {
                read_startup_packet(&mut s_repl);
                write_pg_frame(&mut s_repl, b'R', &0i32.to_be_bytes());
                write_pg_frame(&mut s_repl, b'S', b"server_version\x0016.4\0");
                write_pg_frame(&mut s_repl, b'Z', b"I");
                let (tag, _) = read_frontend_frame(&mut s_repl).unwrap();
                assert_eq!(tag, b'Q');
                write_pg_frame(&mut s_repl, b'W', &[0u8, 0, 0]);
                for (lsn, payload) in wal_msgs {
                    let xlog = encode_xlog_data(&XLogData {
                        wal_start: lsn,
                        wal_end: lsn + 10,
                        server_ts_us: 1000,
                        payload: &payload,
                    });
                    write_pg_frame(&mut s_repl, b'd', &xlog);
                }
                let mut drain = [0u8; 1];
                let _ = s_repl.read(&mut drain);
            });

            let (mut s_meta, _) = listener.accept().unwrap();
            read_startup_packet(&mut s_meta);
            write_pg_frame(&mut s_meta, b'R', &0i32.to_be_bytes());
            write_pg_frame(&mut s_meta, b'S', b"server_version\x0016.4\0");
            write_pg_frame(&mut s_meta, b'Z', b"I");
            while let Some((tag, body)) = read_frontend_frame(&mut s_meta) {
                if tag == b'X' { break; }
                let sql = String::from_utf8_lossy(&body);
                if sql.contains("SET DateStyle") {
                    write_pg_frame(&mut s_meta, b'C', b"SET\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                } else if sql.contains("pubviaroot") {
                    send_meta_rows(&mut s_meta, &[("pubviaroot", 16)], &[vec![Some(b"f")]]);
                } else if sql.contains("pg_inherits") {
                    send_meta_rows(&mut s_meta, &[("a", 19), ("b", 19), ("c", 19), ("d", 19)], &[]);
                } else if sql.contains("pg_replication_slots") {
                    send_meta_rows(&mut s_meta, &[("lsn", 25)], &[vec![Some(b"0/64")]]);
                } else {
                    send_meta_rows(&mut s_meta, &[("ok", 25)], &[]);
                }
            }
            h_repl.join().unwrap();
        });
        (port, srv)
    }

    #[test]
    fn r13_p0_2a_pg_cdc_columnar_fast_path_isolates_half_corrupt_update_pairs_atomically() {
        let rel = PgRelation {
            rel_id: 50,
            namespace: "public".into(),
            name: "orders".into(),
            replica_identity: b'f',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "dt".into(), type_oid: 1082, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let big_a = "A".repeat(256);
        let big_b = "B".repeat(256);
        let wal_msgs = vec![
            (100, encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 200, commit_ts_us: 1000, xid: 1 })),
            (110, encode_pgoutput(&PgOutputMessage::Relation(rel))),
            // 1) Half-corrupt UPDATE (before clean, after dt='infinity') -> must NOT emit orphan -1 DeleteByKey!
            (120, encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 50,
                old_tuple: Some(OldTuple::Full(vec![
                    TupleField::Text(b"1"), TupleField::Text(b"2026-01-01"), TupleField::Text(big_a.as_bytes()),
                ])),
                new_tuple: vec![
                    TupleField::Text(b"1"), TupleField::Text(b"infinity"), TupleField::Text(big_b.as_bytes()),
                ],
            })),
            // 2) Reverse half-corrupt UPDATE (before dt='infinity', after clean) -> must NOT emit orphan +1!
            (130, encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 50,
                old_tuple: Some(OldTuple::Full(vec![
                    TupleField::Text(b"2"), TupleField::Text(b"infinity"), TupleField::Text(b"x"),
                ])),
                new_tuple: vec![
                    TupleField::Text(b"2"), TupleField::Text(b"2026-01-02"), TupleField::Text(b"y"),
                ],
            })),
            // 3) Clean UPDATE (id=3) -> must survive lowering!
            (140, encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 50,
                old_tuple: Some(OldTuple::Full(vec![
                    TupleField::Text(b"3"), TupleField::Text(b"2026-01-01"), TupleField::Text(b"old"),
                ])),
                new_tuple: vec![
                    TupleField::Text(b"3"), TupleField::Text(b"2026-01-05"), TupleField::Text(b"new"),
                ],
            })),
            (200, encode_pgoutput(&PgOutputMessage::Commit { flags: 0, commit_lsn: 190, end_lsn: 200, commit_ts_us: 1000 })),
        ];
        let (port, srv) = spawn_pg_mock_stream(wal_msgs);

        let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "repl", "appdb");
        cfg.connect_timeout = Duration::from_secs(2);
        cfg.io_timeout = Duration::from_secs(2);
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("id", 20, -1, false),
            pg_col_to_arrow_field("dt", 1082, -1, true),
            pg_col_to_arrow_field("body", 25, -1, true),
        ]));
        let spec = TableSpec::new(TableId::new("public", "orders"), schema, vec!["id".into()]);
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "slot_r13a", "pub_r13a", false, 1, &[spec], None, Duration::from_millis(20),
        )
        .unwrap()
        .with_edge_options(false, Duration::from_secs(30), false);

        let mut data_batches = Vec::new();
        for _ in 0..32 {
            match stream.next_event().unwrap() {
                Some(CdcEvent::Data { batch, .. }) => data_batches.push(batch),
                Some(CdcEvent::Commit { .. }) => break,
                _ => thread::sleep(Duration::from_millis(10)),
            }
        }
        assert!(!data_batches.is_empty());
        let pairs: Vec<_> = data_batches.iter().map(|cb| (&cb.batch, cb.row_kinds.as_ref().map(|k| k.as_ref()))).collect();
        let lowered = lower_epoch_batches_with_kinds(&pairs, &["id".into()], &WriteMode::Upsert, upsert_sink_caps()).unwrap();
        assert_eq!(lowered.ledger.dlq_bypassed_rows, 4, "both half-corrupt pairs (4 rows) must isolate to DLQ");
        assert!(lowered.delete_key_batch.is_none(), "half-corrupt UPDATE must NEVER emit DeleteByKey");
        let mut upserted_ids = Vec::new();
        if let Some(ref ub) = lowered.upsert_batch {
            let ids = ub.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..ub.num_rows() { upserted_ids.push(ids.value(r)); }
        }
        assert_eq!(upserted_ids, vec![3], "only clean update id=3 may survive lowering (no orphan +1 for id=2)");

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn r13_p0_2b_pg_cdc_fallback_old_key_and_keyless_full_updates_do_not_delete_or_orphan() {
        let rel_keyed = PgRelation {
            rel_id: 60,
            namespace: "public".into(),
            name: "keyed".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "dt".into(), type_oid: 1082, atttypmod: -1 },
            ],
        };
        let rel_keyless = PgRelation {
            rel_id: 61,
            namespace: "public".into(),
            name: "keyless".into(),
            replica_identity: b'f',
            columns: vec![
                PgColumn { flags: 0, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "dt".into(), type_oid: 1082, atttypmod: -1 },
            ],
        };
        let wal_msgs = vec![
            (100, encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 300, commit_ts_us: 1000, xid: 2 })),
            (110, encode_pgoutput(&PgOutputMessage::Relation(rel_keyed))),
            (115, encode_pgoutput(&PgOutputMessage::Relation(rel_keyless))),
            // 1) OldTuple::Key PK update where new_tuple has dt='infinity' -> must NOT emit clean Delete(id=1)!
            (120, encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 60,
                old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"1"), TupleField::Null])),
                new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"infinity")],
            })),
            // 2) OldTuple::Key with corrupt old_key + clean new_tuple -> must NOT emit clean orphan +1 UpdateAfter!
            (130, encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 60,
                old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"bad_pk"), TupleField::Null])),
                new_tuple: vec![TupleField::Text(b"3"), TupleField::Text(b"2026-01-01")],
            })),
            // 3) Keyless OldTuple::Full fallback (clean old, dirty new) -> BOTH UpdateBefore & UpdateAfter dirty!
            (140, encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 61,
                old_tuple: Some(OldTuple::Full(vec![TupleField::Text(b"10"), TupleField::Text(b"2026-01-01")])),
                new_tuple: vec![TupleField::Text(b"10"), TupleField::Text(b"infinity")],
            })),
            // 4) Keyless OldTuple::Full fallback (dirty old, clean new) -> BOTH UpdateBefore & UpdateAfter dirty!
            (150, encode_pgoutput(&PgOutputMessage::Update {
                rel_id: 61,
                old_tuple: Some(OldTuple::Full(vec![TupleField::Text(b"11"), TupleField::Text(b"infinity")])),
                new_tuple: vec![TupleField::Text(b"11"), TupleField::Text(b"2026-01-02")],
            })),
            (300, encode_pgoutput(&PgOutputMessage::Commit { flags: 0, commit_lsn: 290, end_lsn: 300, commit_ts_us: 1000 })),
        ];
        let (port, srv) = spawn_pg_mock_stream(wal_msgs);

        let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "repl", "appdb");
        cfg.connect_timeout = Duration::from_secs(2);
        cfg.io_timeout = Duration::from_secs(2);
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("id", 20, -1, false),
            pg_col_to_arrow_field("dt", 1082, -1, true),
        ]));
        let spec_keyed = TableSpec::new(TableId::new("public", "keyed"), Arc::clone(&schema), vec!["id".into()]);
        let spec_keyless = TableSpec::new(TableId::new("public", "keyless"), schema, vec![]);
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "slot_r13b", "pub_r13b", false, 1, &[spec_keyed, spec_keyless], None, Duration::from_millis(20),
        )
        .unwrap()
        .with_edge_options(false, Duration::from_secs(30), false);

        let mut keyed_batches = Vec::new();
        let mut keyless_batches = Vec::new();
        for _ in 0..48 {
            match stream.next_event().unwrap() {
                Some(CdcEvent::Data { table, batch, .. }) => {
                    if table.name == "keyed" { keyed_batches.push(batch); } else { keyless_batches.push(batch); }
                }
                Some(CdcEvent::Commit { .. }) => break,
                _ => thread::sleep(Duration::from_millis(10)),
            }
        }
        assert!(!keyed_batches.is_empty() && !keyless_batches.is_empty());

        // Keyed fallback: every emitted row must be dirty -> ZERO deletes & ZERO upserts!
        let k_pairs: Vec<_> = keyed_batches.iter().map(|cb| (&cb.batch, cb.row_kinds.as_ref().map(|k| k.as_ref()))).collect();
        let k_lower = lower_epoch_batches_with_kinds(&k_pairs, &["id".into()], &WriteMode::Upsert, upsert_sink_caps()).unwrap();
        assert!(k_lower.delete_key_batch.is_none(), "OldTuple::Key dirty update must NOT delete live row id=1");
        assert!(k_lower.upsert_batch.is_none(), "OldTuple::Key dirty old_pk must NOT emit orphan +1 UpdateAfter");
        assert!(k_lower.ledger.dlq_bypassed_rows >= 3);

        // Keyless fallback: all 4 rows (2 pairs) must be isolated to DLQ -> ZERO clean rows!
        let kl_total: usize = keyless_batches.iter().map(|cb| cb.batch.num_rows()).sum();
        let kl_dlq: usize = keyless_batches.iter().map(|cb| cb.batch.dlq_count()).sum();
        assert_eq!(kl_total, 4);
        assert_eq!(kl_dlq, 4, "keyless OldTuple::Full half-corrupt updates must isolate all 4 rows to DLQ");

        drop(stream);
        srv.join().unwrap();
    }

    #[test]
    fn r13_p0_2c_pg_wal_dblog_bridge_guards_post_backfill_deletes_and_evicts_stale_toast() {
        let rel = PgRelation {
            rel_id: 70,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'f',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "dt".into(), type_oid: 1082, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let schema = rel.to_arrow_schema().unwrap();
        let cfg = DbLogConfig {
            pipeline_id: 1, table_id: 1, vnode_id: 0, schema_ver: 1, epoch_id: 1,
            pk_columns: vec!["id".into()], min_chunk_rows: 1, max_chunk_rows: 100,
            initial_chunk_rows: 10, target_chunk_bytes: 65536, target_chunk_delta_ts: 1000,
        };
        let mut cursor = DbLogCursor::initial(1, 10);
        cursor.backfill_complete = true;
        let dblog = DbLogWatermarkMachine::from_cursor(cfg.clone(), Arc::clone(&schema), cursor).unwrap();
        let mut bridge = PgWalDbLogBridge::new(dblog).with_target_table("public", "docs");
        bridge.on_pgoutput(PgOutputMessage::Relation(rel.clone())).unwrap();

        // Seed TOAST cache for id=1 & id=2
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 10, xid: 1 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 70, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"2026-01-01"), TupleField::Text(b"toast_1")],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 70, tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"2026-01-01"), TupleField::Text(b"toast_2")],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 20, end_lsn: 25, commit_ts_us: 10 }).unwrap();

        // Post-backfill dirty updates via BOTH OldTuple::Full and OldTuple::Key:
        // must emit ZERO -1 Delete/DeleteByKey frames, route both to DLQ, and evict stale TOAST for id=1 & id=2!
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 40, commit_ts_us: 20, xid: 2 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 70,
            old_tuple: Some(OldTuple::Full(vec![
                TupleField::Text(b"1"), TupleField::Text(b"2026-01-01"), TupleField::Text(b"toast_1"),
            ])),
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"infinity"), TupleField::Text(b"dirty_1")],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 70,
            old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"2"), TupleField::Null, TupleField::Null])),
            new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"infinity"), TupleField::Text(b"dirty_2")],
        }).unwrap();
        let frames = bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 40, end_lsn: 45, commit_ts_us: 20 }).unwrap();
        let clean_rows: usize = frames.iter().map(|f| f.num_rows() - f.dlq_count()).sum();
        let dlq_rows: usize = frames.iter().map(|f| f.dlq_count()).sum();
        assert_eq!(clean_rows, 0, "post-backfill dirty OldTuple::Full/Key updates must emit 0 clean Delete rows");
        assert_eq!(dlq_rows, 2, "both dirty rows must route to DLQ");

        // Stale TOAST for id=1 and id=2 MUST be evicted -> UnchangedToast fails closed!
        for id in [b"1".as_slice(), b"2".as_slice()] {
            bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 60, commit_ts_us: 30, xid: 3 }).unwrap();
            let err = bridge.on_pgoutput(PgOutputMessage::Update {
                rel_id: 70, old_tuple: None,
                new_tuple: vec![TupleField::Text(id), TupleField::Text(b"2026-01-02"), TupleField::UnchangedToast],
            }).unwrap_err();
            assert!(matches!(err, PgWalError::UnresolvedToastColumn { .. }), "stale TOAST must be evicted, got {err:?}");
            bridge.on_abort(3).unwrap();
        }

        // Control: DURING active backfill (backfill_complete == false), stale snapshot keys ARE still scrubbed!
        let bf_dblog = DbLogWatermarkMachine::from_cursor(cfg, Arc::clone(&schema), DbLogCursor::initial(1, 10)).unwrap();
        let mut bf_bridge = PgWalDbLogBridge::new(bf_dblog).with_target_table("public", "docs");
        bf_bridge.on_pgoutput(PgOutputMessage::Relation(rel)).unwrap();
        let chunk = bf_bridge.dblog().plan_next_chunk(None, true);
        let cid = chunk.chunk_id;
        bf_bridge.dblog_mut().register_chunk(chunk).unwrap();
        bf_bridge.dblog_mut().on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: cid, bound: WatermarkBound::Low }).unwrap();
        let snap = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Date32Array::from(vec![Some(20454), Some(20454), Some(20454)])),
                Arc::new(StringViewArray::from(vec![Some("a"), Some("b"), Some("c")])),
            ],
        ).unwrap();
        bf_bridge.dblog_mut().supply_chunk_snapshot(cid, snap, None, true).unwrap();
        bf_bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 10, xid: 10 }).unwrap();
        bf_bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 70,
            old_tuple: Some(OldTuple::Full(vec![TupleField::Text(b"1"), TupleField::Text(b"2026-01-01"), TupleField::Text(b"a")])),
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"infinity"), TupleField::Text(b"x")],
        }).unwrap();
        bf_bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 70,
            old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"2"), TupleField::Null, TupleField::Null])),
            new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"infinity"), TupleField::Text(b"y")],
        }).unwrap();
        let mut emitted = bf_bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 20, end_lsn: 25, commit_ts_us: 10 }).unwrap();
        emitted.extend(bf_bridge.dblog_mut().on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 30, chunk_id: cid, bound: WatermarkBound::High }).unwrap());
        let mut live_ids = Vec::new();
        for f in &emitted {
            let ids = f.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..f.num_rows() {
                if f.is_row_valid(r) { live_ids.push(ids.value(r)); }
            }
        }
        assert_eq!(live_ids, vec![3], "during backfill, stale snapshot rows 1 & 2 must be retracted while clean row 3 survives");
    }
}
