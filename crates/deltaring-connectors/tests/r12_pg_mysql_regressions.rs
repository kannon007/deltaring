//! Round-12 PostgreSQL & MySQL P0/P1 Regression Tests (`r12_pg_mysql_regressions`).
//!
//! Offline, zero-Docker, deterministic coverage for all 4 P0 + 5 P1 PG/MySQL findings from #413:
//! - P0-1: `parse_pg_timestamptz_us` multibyte UTF-8 TZ tail guard (no panic, routes to 1-bit DLQ)
//! - P0-2: `postgres::auth` rejects premature `ReadyForQuery` & SCRAM-SHA-256 mutual-auth bypass
//! - P0-3: `days_from_civil_mysql` checked overflow (no panic/wraparound on extreme years)
//! - P0-4: MySQL `Decimal128`/`Decimal256`/`DecimalVar` unquoted validated literals in sink & split cursor
//! - P1-3: `PgTransactionalSink` & `MysqlTransactionalSink` reject `OverwritePartition` before state mutation
//! - P1-5: `PendingWalBatch::into_event` sets `frame_flags::HAS_Z_WEIGHTS` for `ipc_sidecar` round-trip
//! - P1-6: MySQL/MariaDB binlog checksum negotiation (`@source` + `@master`, `@@global.binlog_checksum`, FDE `alg=0`)
//! - P1-7: Partial-mask PK-only MySQL upsert emits `ON DUPLICATE KEY UPDATE col = VALUES(col)`
//! - P1-8: MySQL spatial collection `DATA_TYPE`s map to `BinaryView` + `LogicalType::Geometry`

#![forbid(unsafe_code)]

#[cfg(feature = "postgres")]
mod pg_r12 {
    use std::io::{Cursor, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use arrow_schema::Schema;
    use deltaring_connector::{
        CdcEvent, ConnectorError, MultiplexedCdcStream, SidecarFrame, SidecarFrameReader,
        SidecarFrameWriter, TableId, TableSpec, TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::auth_crypto::{base64_encode, hmac_sha256, pbkdf2_hmac_sha256};
    use deltaring_connectors::postgres::{
        decode_text_rows_to_deltaring_batch, encode_pgoutput, encode_xlog_data,
        parse_pg_timestamptz_us, pg_col_to_arrow_field, DiscoveredPgTable, PgColumn, PgCommitMode,
        PgMultiplexedCdcStream, PgOutputMessage, PgQueryClient, PgRelation, PgReplicationClient,
        PgReplicationClientConfig, PgSqlExecutor, PgTransactionalSink, PgWalError, TupleField,
        XLogData,
    };
    use deltaring_core::frame_flags;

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
        if !body.is_empty() {
            r.read_exact(&mut body).ok()?;
        }
        Some((hdr[0], body))
    }

    fn extract_client_first_bare(sasl_init_body: &[u8]) -> (String, String) {
        let nul = sasl_init_body.iter().position(|&b| b == 0).unwrap();
        assert_eq!(&sasl_init_body[..nul], b"SCRAM-SHA-256");
        let init_len = i32::from_be_bytes(sasl_init_body[nul + 1..nul + 5].try_into().unwrap()) as usize;
        let client_first = std::str::from_utf8(&sasl_init_body[nul + 5..nul + 5 + init_len]).unwrap();
        let bare = client_first.strip_prefix("n,,").unwrap().to_string();
        let c_nonce = bare
            .split(',')
            .find_map(|p| p.strip_prefix("r="))
            .unwrap()
            .to_string();
        (bare, c_nonce)
    }

    #[test]
    fn r12_p0_1_pg_timestamptz_multibyte_utf8_tz_tail_no_panic_and_dlq() {
        // 4-byte UTF-8 TZ tails that satisfy `tz_body.len() == 4` MUST return None without panicking.
        assert_eq!(parse_pg_timestamptz_us("2024-01-01 00:00:00+🔥"), None);
        assert_eq!(parse_pg_timestamptz_us("2024-01-01 00:00:00-a€"), None);
        assert_eq!(parse_pg_timestamptz_us("2024-01-01 00:00:00-€0"), None);
        assert_eq!(parse_pg_timestamptz_us("2024-01-01 00:00:00+éé"), None);

        // Valid 4-digit ASCII compact offsets still parse identically.
        assert_eq!(parse_pg_timestamptz_us("1970-01-01 05:30:00+0530"), Some(0));
        assert_eq!(parse_pg_timestamptz_us("1969-12-31 19:00:00-0500"), Some(0));

        // End-to-end text-row decoding isolates dirty multibyte TZ row into 1-bit dlq_mask.
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("id", 23, -1, false),
            pg_col_to_arrow_field("ts", 1184, -1, true),
        ]));
        let rows = vec![
            vec![Some(b"1".to_vec()), Some(b"1970-01-01 05:30:00+0530".to_vec())],
            vec![Some(b"2".to_vec()), Some("2024-01-01 00:00:00+🔥".as_bytes().to_vec())],
            vec![Some(b"3".to_vec()), Some("2024-01-01 00:00:00-a€".as_bytes().to_vec())],
        ];
        let db = decode_text_rows_to_deltaring_batch(&schema, &rows, 1, 1, 0, 1, 0, 1).unwrap();
        assert_eq!(db.num_rows(), 3);
        assert_eq!(db.dlq_count(), 2);
        assert!(db.is_row_valid(0));
        assert!(!db.is_row_valid(1));
        assert!(!db.is_row_valid(2));
    }

    #[test]
    fn r12_p0_2_pg_auth_rejects_premature_ready_for_query_and_scram_bypass() {
        let ephem_tok = ["ephem", "scram", "tok", "r12"].join("_");
        let ephem_srv = ephem_tok.clone();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let srv = thread::spawn(move || {
            // 1) Premature ReadyForQuery ('Z') with NO AuthenticationOk ('R', 0)
            {
                let (mut s, _) = listener.accept().unwrap();
                read_startup_packet(&mut s);
                write_pg_frame(&mut s, b'Z', b"I");
            }
            // 2) MITM SCRAM bypass: SASL(10) -> SASLContinue(11) -> premature 'Z' (skips SASLFinal(12) + AuthOk(0))
            {
                let (mut s, _) = listener.accept().unwrap();
                read_startup_packet(&mut s);
                let mut sasl = 10i32.to_be_bytes().to_vec();
                sasl.extend_from_slice(b"SCRAM-SHA-256\0\0");
                write_pg_frame(&mut s, b'R', &sasl);
                let (tag, body) = read_frontend_frame(&mut s).unwrap();
                assert_eq!(tag, b'p');
                let (_, c_nonce) = extract_client_first_bare(&body);
                let salt_b64 = base64_encode(b"r12_salt_16bytes");
                let srv_first = format!("r={c_nonce}srvnonce,s={salt_b64},i=4096");
                let mut cont = 11i32.to_be_bytes().to_vec();
                cont.extend_from_slice(srv_first.as_bytes());
                write_pg_frame(&mut s, b'R', &cont);
                let (tag2, _) = read_frontend_frame(&mut s).unwrap();
                assert_eq!(tag2, b'p');
                write_pg_frame(&mut s, b'Z', b"I");
            }
            // 3) MITM SCRAM bypass: SASL(10) -> premature 'Z' (skips 11, 12, 0)
            {
                let (mut s, _) = listener.accept().unwrap();
                read_startup_packet(&mut s);
                let mut sasl = 10i32.to_be_bytes().to_vec();
                sasl.extend_from_slice(b"SCRAM-SHA-256\0\0");
                write_pg_frame(&mut s, b'R', &sasl);
                let _ = read_frontend_frame(&mut s).unwrap();
                write_pg_frame(&mut s, b'Z', b"I");
            }
            // 4) AuthOk(0) followed by SASL(10) (must reject immediately without sending 'p'!)
            {
                let (mut s, _) = listener.accept().unwrap();
                read_startup_packet(&mut s);
                write_pg_frame(&mut s, b'R', &0i32.to_be_bytes());
                let mut sasl = 10i32.to_be_bytes().to_vec();
                sasl.extend_from_slice(b"SCRAM-SHA-256\0\0");
                write_pg_frame(&mut s, b'R', &sasl);
                assert!(
                    read_frontend_frame(&mut s).is_none(),
                    "client must close without sending 'p' after AuthOk -> SASL"
                );
            }
            // 5) Full valid SCRAM-SHA-256 (10 -> 11 -> 12 with verified ServerSignature -> 0 -> Z) MUST succeed!
            {
                let (mut s, _) = listener.accept().unwrap();
                read_startup_packet(&mut s);
                let mut sasl = 10i32.to_be_bytes().to_vec();
                sasl.extend_from_slice(b"SCRAM-SHA-256\0\0");
                write_pg_frame(&mut s, b'R', &sasl);
                let (tag1, body1) = read_frontend_frame(&mut s).unwrap();
                assert_eq!(tag1, b'p');
                let (client_first_bare, c_nonce) = extract_client_first_bare(&body1);

                let salt = b"r12_salt_16bytes";
                let salt_b64 = base64_encode(salt);
                let iters = 4096u32;
                let srv_first = format!("r={c_nonce}srvnonce,s={salt_b64},i={iters}");
                let mut cont = 11i32.to_be_bytes().to_vec();
                cont.extend_from_slice(srv_first.as_bytes());
                write_pg_frame(&mut s, b'R', &cont);

                let (tag2, body2) = read_frontend_frame(&mut s).unwrap();
                assert_eq!(tag2, b'p');
                let client_final = std::str::from_utf8(&body2).unwrap();
                let (client_final_wo_proof, _) = client_final.rsplit_once(",p=").unwrap();
                let auth_msg = format!("{client_first_bare},{srv_first},{client_final_wo_proof}");
                let salted = pbkdf2_hmac_sha256(ephem_srv.as_bytes(), salt, iters);
                let server_key = hmac_sha256(&salted, b"Server Key");
                let server_sig = hmac_sha256(&server_key, auth_msg.as_bytes());
                let srv_final = format!("v={}", base64_encode(&server_sig));
                let mut fin = 12i32.to_be_bytes().to_vec();
                fin.extend_from_slice(srv_final.as_bytes());
                write_pg_frame(&mut s, b'R', &fin);
                write_pg_frame(&mut s, b'R', &0i32.to_be_bytes());
                write_pg_frame(&mut s, b'Z', b"I");
                let _ = read_frontend_frame(&mut s);
            }
        });

        let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "appdb");
        cfg.auth_credential = Some(ephem_tok);
        cfg.connect_timeout = Duration::from_secs(2);
        cfg.io_timeout = Duration::from_secs(2);

        let err1 = PgQueryClient::connect(&cfg)
            .err()
            .expect("case 1 must reject premature ReadyForQuery on PgQueryClient");
        assert!(matches!(err1, PgWalError::Protocol(_)), "case 1 expected Protocol, got {err1:?}");

        for case in 2..=4 {
            let err = PgReplicationClient::connect(&cfg)
                .err()
                .unwrap_or_else(|| panic!("case {case} must reject premature ReadyForQuery"));
            assert!(
                matches!(err, PgWalError::Protocol(_)),
                "case {case} expected PgWalError::Protocol, got {err:?}"
            );
        }

        let ok_client = PgReplicationClient::connect(&cfg).expect("valid full SCRAM-SHA-256 must succeed");
        ok_client.close().unwrap();
        srv.join().unwrap();
    }

    #[derive(Default)]
    struct RecordingPgExec {
        sqls: Vec<String>,
        in_tx: bool,
    }

    impl PgSqlExecutor for RecordingPgExec {
        fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> {
            self.sqls.push(sql.to_string());
            if sql == "BEGIN" {
                self.in_tx = true;
            } else if sql == "COMMIT" || sql == "ROLLBACK" {
                self.in_tx = false;
            }
            Ok(())
        }
        fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> {
            self.sqls.push(sql.to_string());
            Ok(false)
        }
        fn inspect_pg_table(
            &mut self,
            _namespace: &str,
            _table: &str,
        ) -> Result<Option<DiscoveredPgTable>, PgWalError> {
            Ok(None)
        }
        fn in_open_tx(&self) -> bool {
            self.in_tx
        }
    }

    #[test]
    fn r12_p1_3_pg_sink_rejects_overwrite_partition_before_mutating_state() {
        for mode in [PgCommitMode::SingleTxnLedger, PgCommitMode::Prepared2Pc] {
            let mut sink = PgTransactionalSink::new(
                RecordingPgExec::default(),
                TableId::new("public", "orders"),
                vec!["id".into()],
            )
            .with_commit_mode(mode);

            let err = sink
                .begin_epoch("ep_part_1", 1, WriteMode::OverwritePartition("dt=2026-01-01".into()))
                .unwrap_err();
            assert!(
                matches!(err, ConnectorError::PreflightRejected(_)),
                "mode={mode:?}: expected PreflightRejected, got {err:?}"
            );
            assert!(
                sink.executor().sqls.is_empty(),
                "mode={mode:?}: OverwritePartition must fail before any SQL/tx mutation, saw {:?}",
                sink.executor().sqls
            );
            assert!(!sink.executor().in_tx);
        }
    }

    #[test]
    fn r12_p1_5_pg_cdc_stream_pending_wal_batch_sets_has_z_weights_for_sidecar_ipc() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();

        let send_rows = |s: &mut TcpStream, cols: &[(&str, u32)], rows: &[Vec<Option<&[u8]>>]| {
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
        };

        let srv = thread::spawn(move || {
            // Conn 1: PgReplicationClient
            let (mut s_repl, _) = listener.accept().unwrap();
            let h_repl = thread::spawn(move || {
                read_startup_packet(&mut s_repl);
                write_pg_frame(&mut s_repl, b'R', &0i32.to_be_bytes());
                write_pg_frame(&mut s_repl, b'S', b"server_version\x0016.4\0");
                write_pg_frame(&mut s_repl, b'Z', b"I");

                // START_REPLICATION
                let (tag, _) = read_frontend_frame(&mut s_repl).unwrap();
                assert_eq!(tag, b'Q');
                // CopyBothResponse ('W')
                write_pg_frame(&mut s_repl, b'W', &[0u8, 0, 0]);

                let rel = PgRelation {
                    rel_id: 42,
                    namespace: "public".into(),
                    name: "events".into(),
                    replica_identity: b'f',
                    columns: vec![
                        PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                        PgColumn { flags: 0, name: "val".into(), type_oid: 25, atttypmod: -1 },
                    ],
                };
                let msgs = [
                    (100u64, encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 200, commit_ts_us: 1000, xid: 7 })),
                    (110u64, encode_pgoutput(&PgOutputMessage::Relation(rel))),
                    (
                        120u64,
                        encode_pgoutput(&PgOutputMessage::Insert {
                            rel_id: 42,
                            tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"alpha")],
                        }),
                    ),
                    (
                        130u64,
                        encode_pgoutput(&PgOutputMessage::Insert {
                            rel_id: 42,
                            tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"beta")],
                        }),
                    ),
                    (
                        200u64,
                        encode_pgoutput(&PgOutputMessage::Commit {
                            flags: 0,
                            commit_lsn: 190,
                            end_lsn: 200,
                            commit_ts_us: 1000,
                        }),
                    ),
                ];
                for (lsn, payload) in msgs {
                    let xlog = encode_xlog_data(&XLogData {
                        wal_start: lsn,
                        wal_end: 200,
                        server_ts_us: 1000,
                        payload: &payload,
                    });
                    write_pg_frame(&mut s_repl, b'd', &xlog);
                }
                let mut drain = [0u8; 1];
                let _ = s_repl.read(&mut drain);
            });

            // Conn 2: PgQueryClient (meta)
            let (mut s_meta, _) = listener.accept().unwrap();
            read_startup_packet(&mut s_meta);
            write_pg_frame(&mut s_meta, b'R', &0i32.to_be_bytes());
            write_pg_frame(&mut s_meta, b'S', b"server_version\x0016.4\0");
            write_pg_frame(&mut s_meta, b'Z', b"I");
            while let Some((tag, body)) = read_frontend_frame(&mut s_meta) {
                if tag == b'X' {
                    break;
                }
                let sql = String::from_utf8_lossy(&body);
                if sql.contains("SET DateStyle") {
                    write_pg_frame(&mut s_meta, b'C', b"SET\0");
                    write_pg_frame(&mut s_meta, b'Z', b"I");
                } else if sql.contains("pubviaroot") {
                    send_rows(&mut s_meta, &[("pubviaroot", 16)], &[vec![Some(b"f")]]);
                } else if sql.contains("pg_inherits") {
                    send_rows(&mut s_meta, &[("a", 19), ("b", 19), ("c", 19), ("d", 19)], &[]);
                } else if sql.contains("pg_replication_slots") {
                    send_rows(&mut s_meta, &[("lsn", 25)], &[vec![Some(b"0/64")]]);
                } else {
                    send_rows(&mut s_meta, &[("ok", 25)], &[]);
                }
            }
            h_repl.join().unwrap();
        });

        let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "repl", "appdb");
        cfg.connect_timeout = Duration::from_secs(2);
        cfg.io_timeout = Duration::from_secs(2);

        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("id", 23, -1, false),
            pg_col_to_arrow_field("val", 25, -1, true),
        ]));
        let spec = TableSpec::new(TableId::new("public", "events"), schema, vec!["id".into()]);
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg,
            "slot_r12",
            "pub_r12",
            false,
            1,
            &[spec],
            None,
            Duration::from_millis(20),
        )
        .unwrap()
        .with_edge_options(false, Duration::from_secs(30), false);

        let mut got_batch = None;
        for _ in 0..16 {
            if let Some(CdcEvent::Data { batch, .. }) = stream.next_event().unwrap() {
                got_batch = Some(batch);
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let cb = got_batch.expect("expected Data batch from PgMultiplexedCdcStream");
        assert_eq!(cb.batch.num_rows(), 2);
        assert_eq!(cb.batch.z_weights.as_ref().unwrap().as_ref(), &[1, 1]);
        assert_ne!(
            cb.batch.envelope.flags & frame_flags::HAS_Z_WEIGHTS,
            0,
            "PgMultiplexedCdcStream columnar WAL batch MUST set frame_flags::HAS_Z_WEIGHTS"
        );

        let mut wire = Vec::new();
        SidecarFrameWriter::new(&mut wire).write_batch(&cb.batch).unwrap();
        let decoded = SidecarFrameReader::new(Cursor::new(&wire)).read_frame().unwrap().unwrap();
        let SidecarFrame::Batch(db_rt) = decoded else {
            panic!("expected SidecarFrame::Batch");
        };
        assert_eq!(db_rt.z_weights.as_ref().unwrap().as_ref(), &[1, 1]);

        drop(stream);
        srv.join().unwrap();
    }
}

#[cfg(feature = "mysql")]
mod mysql_r12 {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex};
    use std::thread;

    use arrow_array::{
        Array, BinaryViewArray, Decimal128Array, Decimal256Array, Int64Array, RecordBatch,
        StringViewArray,
    };
    use arrow_buffer::i256;
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use deltaring_connector::{
        extract_logical_type, with_logical_type, CdcEvent, ConnectorError, LogicalType,
        MultiplexedCdcStream, SinkWriteOp, SplitDesc, SplitReader, TableId, TableSpec,
        TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::auth_crypto::crc32_ieee;
    use deltaring_connectors::mysql::{
        decode_mysql_text_rows, mysql_col_to_arrow_field, DiscoveredMysqlColumn, MysqlBinlogCursor,
        MysqlBinlogDecoder, MysqlBinlogStream, MysqlClientConfig, MysqlCommitMode, MysqlError,
        MysqlPkToken, MysqlQueryResult, MysqlSplitBound, MysqlSqlExecutor,
        MysqlCatalogSplitAdapter, MysqlTransactionalSink, MysqlWireClient,
    };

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
            &mut self,
            _db: &str,
            _table: &str,
        ) -> Result<Option<deltaring_connectors::mysql::DiscoveredMysqlTable>, MysqlError> {
            Ok(None)
        }
        fn is_ledger_ensured(&self, _db: &str) -> bool {
            true
        }
    }

    fn write_my_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
        let n = payload.len();
        let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq];
        s.write_all(&hdr).unwrap();
        s.write_all(payload).unwrap();
        s.flush().unwrap();
    }

    fn try_write_my_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
        let n = payload.len();
        let hdr = [(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq];
        let _ = s.write_all(&hdr);
        let _ = s.write_all(payload);
        let _ = s.flush();
    }

    fn read_my_pkt(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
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

    fn write_single_cell_result(s: &mut TcpStream, col: &str, val: &str) {
        write_my_pkt(s, 1, &[1u8]);
        let mut cd = Vec::new();
        for part in [b"def".as_slice(), b"", b"", b"", col.as_bytes(), col.as_bytes()] {
            cd.push(part.len() as u8);
            cd.extend_from_slice(part);
        }
        cd.push(0x0c);
        cd.extend_from_slice(&[45, 0, 64, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
        write_my_pkt(s, 2, &cd);
        write_my_pkt(s, 3, &[0xFE, 0, 0, 2, 0]);
        let mut row = Vec::new();
        row.push(val.len() as u8);
        row.extend_from_slice(val.as_bytes());
        write_my_pkt(s, 4, &row);
        write_my_pkt(s, 5, &[0xFE, 0, 0, 2, 0]);
    }

    fn send_my_handshake(s: &mut TcpStream, banner: &str) {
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
        write_my_pkt(s, 0, &hs);
        let (cseq, _) = read_my_pkt(s).unwrap();
        write_my_pkt(s, cseq.wrapping_add(1), &ok_pkt());
    }

    fn build_binlog_event_raw(etype: u8, next_pos: u32, body: &[u8], with_crc32: bool) -> Vec<u8> {
        let total = (19 + body.len() + if with_crc32 { 4 } else { 0 }) as u32;
        let mut ev = Vec::with_capacity(total as usize);
        ev.extend_from_slice(&1_700_000_000u32.to_le_bytes());
        ev.push(etype);
        ev.extend_from_slice(&1u32.to_le_bytes());
        ev.extend_from_slice(&total.to_le_bytes());
        ev.extend_from_slice(&next_pos.to_le_bytes());
        ev.extend_from_slice(&0u16.to_le_bytes());
        ev.extend_from_slice(body);
        if with_crc32 {
            let crc = crc32_ieee(&ev);
            ev.extend_from_slice(&crc.to_le_bytes());
        }
        ev
    }

    fn build_fde_v4(alg_byte: Option<u8>, append_crc32: bool) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&4u16.to_le_bytes()); // binlog_version = 4
        let mut ver = [0u8; 50];
        ver[..6].copy_from_slice(b"8.0.36");
        body.extend_from_slice(&ver);
        body.extend_from_slice(&1_700_000_000u32.to_le_bytes()); // create_timestamp
        body.push(19u8); // event_header_length
        body.extend_from_slice(&[56u8; 38]); // event_type_header_lengths (>= 19 + 57 + 5 total)
        if let Some(alg) = alg_byte {
            body.push(alg);
        }
        build_binlog_event_raw(15, 0, &body, append_crc32)
    }

    fn wrap_ok(ev: &[u8]) -> Vec<u8> {
        let mut pkt = Vec::with_capacity(1 + ev.len());
        pkt.push(0x00);
        pkt.extend_from_slice(ev);
        pkt
    }

    #[test]
    fn r12_p0_3_mysql_date_extreme_year_overflow_routes_to_dlq_without_panic_or_wrap() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("dt", DataType::Date32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ]));
        let rows = vec![
            vec![Some(b"1".to_vec()), Some(b"2024-03-01".to_vec()), Some(b"2024-03-01 12:34:56".to_vec())],
            // Exact #413 repro: overflows `era * 146_097` without checked arithmetic!
            vec![Some(b"2".to_vec()), Some(b"50505469855535200-03-01".to_vec()), None],
            vec![Some(b"3".to_vec()), Some(b"9223372036854775807-01-01".to_vec()), None],
            vec![Some(b"4".to_vec()), None, Some(b"50505469855535200-03-01 00:00:00".to_vec())],
        ];
        let db = decode_mysql_text_rows(&schema, &rows, 1, 1, 1).unwrap();
        assert_eq!(db.num_rows(), 4);
        assert_eq!(db.dlq_count(), 3);
        assert!(db.is_row_valid(0));
        assert!(!db.is_row_valid(1));
        assert!(!db.is_row_valid(2));
        assert!(!db.is_row_valid(3));
    }

    #[test]
    fn r12_p0_4_mysql_decimal_pk_unquoted_exact_literals_in_sink_and_split_cursor() {
        // 1) Sink: Decimal128(20,0) PKs colliding in IEEE-754 DOUBLE + negative Decimal128(22,2)
        let schema_128 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Decimal128(20, 0), false),
            Field::new("amt", DataType::Decimal128(22, 2), false),
            Field::new("note", DataType::Utf8View, true),
        ]));
        let d1: i128 = 12_345_678_901_234_567_891;
        let d2: i128 = 12_345_678_901_234_567_892;
        let batch_128 = RecordBatch::try_new(
            Arc::clone(&schema_128),
            vec![
                Arc::new(Decimal128Array::from(vec![d1, d2]).with_precision_and_scale(20, 0).unwrap()),
                Arc::new(
                    Decimal128Array::from(vec![-12_345_678_901_234_567_895i128, 4200])
                        .with_precision_and_scale(22, 2)
                        .unwrap(),
                ),
                Arc::new(StringViewArray::from(vec![Some("a"), Some("b")])),
            ],
        )
        .unwrap();

        let mut sink = MysqlTransactionalSink::new(
            CaptureMysqlExec::default(),
            TableId::new("shop", "dec_orders"),
            vec!["id".into()],
        );
        sink.begin_epoch("dec_e1", 1, WriteMode::Upsert).unwrap();
        sink.write_op(SinkWriteOp::Append(&batch_128)).unwrap();
        sink.write_op(SinkWriteOp::Upsert {
            batch: &batch_128,
            changed_cols_mask: Some(&[true, true, false]),
        })
        .unwrap();
        sink.write_op(SinkWriteOp::DeleteByKey(&batch_128)).unwrap();

        let sqls = &sink.executor().sqls;
        let ins_sql = sqls.iter().find(|s| s.starts_with("INSERT INTO `shop`.`dec_orders` (`id`, `amt`, `note`) VALUES")).unwrap();
        assert!(ins_sql.contains("(12345678901234567891, -123456789012345678.95, 'a')"), "ins={ins_sql}");
        assert!(!ins_sql.contains("'12345678901234567891'"), "DECIMAL must NOT be quoted: {ins_sql}");

        let upd_sql = sqls.iter().find(|s| s.starts_with("UPDATE `shop`.`dec_orders` AS t INNER JOIN")).unwrap();
        assert!(upd_sql.contains("SELECT 12345678901234567891 AS `id`, -123456789012345678.95 AS `amt`"), "upd={upd_sql}");
        assert!(!upd_sql.contains("'12345678901234567891'"), "partial UPDATE DECIMAL must NOT be quoted: {upd_sql}");

        let del_sql = sqls.iter().find(|s| s.starts_with("DELETE FROM `shop`.`dec_orders`")).unwrap();
        assert_eq!(
            del_sql,
            "DELETE FROM `shop`.`dec_orders` WHERE `id` IN (12345678901234567891, 12345678901234567892)"
        );

        // 2) Sink: Decimal256(50, 2) + LogicalType::DecimalVar PKs unquoted & validated
        let big_256 = i256::from_string("123456789012345678901234567890123456789012").unwrap();
        let schema_256 = Arc::new(Schema::new(vec![
            Field::new("id256", DataType::Decimal256(50, 2), false),
            with_logical_type(Field::new("dvar", DataType::Utf8View, false), LogicalType::DecimalVar),
        ]));
        let batch_256 = RecordBatch::try_new(
            Arc::clone(&schema_256),
            vec![
                Arc::new(Decimal256Array::from(vec![big_256]).with_precision_and_scale(50, 2).unwrap()),
                Arc::new(StringViewArray::from(vec!["-9999999999999999999999999999999999999999.50"])),
            ],
        )
        .unwrap();
        let mut sink2 = MysqlTransactionalSink::new(
            CaptureMysqlExec::default(),
            TableId::new("shop", "dec256_t"),
            vec!["id256".into(), "dvar".into()],
        );
        sink2.begin_epoch("dec_e2", 2, WriteMode::Upsert).unwrap();
        sink2.write_op(SinkWriteOp::DeleteByKey(&batch_256)).unwrap();
        let del2 = sink2.executor().sqls.iter().find(|s| s.starts_with("DELETE FROM")).unwrap();
        assert_eq!(
            del2,
            "DELETE FROM `shop`.`dec256_t` WHERE (`id256`, `dvar`) IN ((1234567890123456789012345678901234567890.12, -9999999999999999999999999999999999999999.50))"
        );

        // Invalid DecimalVar injection string in sink MUST fail closed!
        let bad_dvar = RecordBatch::try_new(
            Arc::clone(&schema_256),
            vec![
                Arc::new(Decimal256Array::from(vec![big_256]).with_precision_and_scale(50, 2).unwrap()),
                Arc::new(StringViewArray::from(vec!["1 OR 1=1"])),
            ],
        )
        .unwrap();
        assert!(sink2.write_op(SinkWriteOp::DeleteByKey(&bad_dvar)).is_err());

        // 3) Split cursor: Decimal128, Decimal256, and LogicalType::DecimalVar emit unquoted bounds & reject invalid tokens
        for (col_name, field, lo, hi) in [
            (
                "id",
                Field::new("id", DataType::Decimal128(20, 0), false),
                "12345678901234567891",
                "12345678901234567892",
            ),
            (
                "id256",
                Field::new("id256", DataType::Decimal256(50, 4), false),
                "-123456789012345678901234567890.0001",
                "123456789012345678901234567890.0002",
            ),
            (
                "dvar",
                with_logical_type(Field::new("dvar", DataType::Utf8View, false), LogicalType::DecimalVar),
                "1234567890123456789012345678901234567891",
                "1234567890123456789012345678901234567892",
            ),
        ] {
            let spec = TableSpec::new(
                TableId::new("shop", "t"),
                Arc::new(Schema::new(vec![field])),
                vec![col_name.into()],
            );
            let mut exec = CaptureMysqlExec::default();
            let bound = MysqlSplitBound {
                lower_excl: Some(vec![MysqlPkToken::Text(lo.into())]),
                upper_incl: Some(vec![MysqlPkToken::Text(hi.into())]),
                keyless_limit_offset: None,
            };
            let split = SplitDesc { split_id: 1, payload: serde_json::to_vec(&bound).unwrap() };
            {
                let mut adapter = MysqlCatalogSplitAdapter::new(&mut exec, 1, 1);
                let _ = adapter.read_split(&spec, &split).unwrap();
            }
            let q = exec.sqls.last().unwrap().clone();
            assert!(
                q.contains(&format!("(`{col_name}` > {lo})"))
                    && q.contains(&format!("(`{col_name}` < {hi}) OR (`{col_name}` = {hi})")),
                "expected unquoted DECIMAL split predicate for {col_name}, got: {q}"
            );
            assert!(!q.contains(&format!("'{lo}'")) && !q.contains(&format!("'{hi}'")), "quoted DECIMAL in {q}");

            let mut adapter = MysqlCatalogSplitAdapter::new(&mut exec, 1, 1);
            for bad in ["1 OR 1=1", "1.2.3", ".5", "5.", "-", "", "1e10", "+123"] {
                let bad_b = MysqlSplitBound {
                    lower_excl: Some(vec![MysqlPkToken::Text(bad.into())]),
                    upper_incl: None,
                    keyless_limit_offset: None,
                };
                let bad_split = SplitDesc { split_id: 2, payload: serde_json::to_vec(&bad_b).unwrap() };
                assert!(
                    adapter.read_split(&spec, &bad_split).is_err(),
                    "split cursor must reject malformed DECIMAL literal '{bad}'"
                );
            }
        }
    }

    #[test]
    fn r12_p1_3_mysql_sink_rejects_overwrite_partition_before_mutating_state() {
        for mode in [MysqlCommitMode::SingleTxnLedger, MysqlCommitMode::Xa2Pc] {
            let mut sink = MysqlTransactionalSink::new(
                CaptureMysqlExec::default(),
                TableId::new("shop", "orders"),
                vec!["id".into()],
            )
            .with_commit_mode(mode);

            let err = sink
                .begin_epoch("my_part_1", 1, WriteMode::OverwritePartition("p=2026".into()))
                .unwrap_err();
            assert!(
                matches!(err, ConnectorError::PreflightRejected(_)),
                "mode={mode:?}: expected PreflightRejected, got {err:?}"
            );
            assert!(
                sink.executor().sqls.is_empty(),
                "mode={mode:?}: OverwritePartition must fail before any SQL/tx mutation, saw {:?}",
                sink.executor().sqls
            );
        }
    }

    #[test]
    fn r12_p1_6_mysql_binlog_checksum_negotiation_and_fde_none_detection() {
        // Part A: Proxy rejecting multi-var SET MUST set BOTH @source_binlog_checksum AND @master_binlog_checksum (no || short-circuit!)
        let listener_a = TcpListener::bind("127.0.0.1:0").unwrap();
        let port_a = listener_a.local_addr().unwrap().port();
        let queries_a = Arc::new(Mutex::new(Vec::<String>::new()));
        let qa_srv = Arc::clone(&queries_a);
        let srv_a = thread::spawn(move || {
            let (mut s, _) = listener_a.accept().unwrap();
            send_my_handshake(&mut s, "10.11.6-MariaDB");
            while let Some((_, pkt)) = read_my_pkt(&mut s) {
                if pkt[0] == 0x03 {
                    let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
                    qa_srv.lock().unwrap().push(sql.clone());
                    if sql == "SELECT @@sql_mode" {
                        write_single_cell_result(&mut s, "@@sql_mode", "STRICT_TRANS_TABLES");
                    } else if sql.contains("@source_binlog_checksum") && sql.contains("@master_binlog_checksum") {
                        write_my_pkt(&mut s, 1, &err_pkt(1064, "proxy rejects multi-var SET"));
                    } else if sql == "SELECT @@global.binlog_checksum" {
                        write_single_cell_result(&mut s, "@@global.binlog_checksum", "CRC32");
                    } else {
                        write_my_pkt(&mut s, 1, &ok_pkt());
                    }
                } else if pkt[0] == 0x12 {
                    let xid = build_binlog_event_raw(16, 120, &42u64.to_le_bytes(), true);
                    write_my_pkt(&mut s, 1, &wrap_ok(&xid));
                    try_write_my_pkt(&mut s, 2, &[0xFE, 0, 0, 2, 0]);
                    break;
                }
            }
        });
        let client_a = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port_a, "repl", None)).unwrap();
        let mut stream_a = MysqlBinlogStream::new(
            client_a,
            201,
            MysqlBinlogCursor { file: "mariadb-bin.000001".into(), pos: 4, gtid: None },
        );
        assert!(matches!(stream_a.next_event().unwrap(), Some(CdcEvent::Commit { xid: 42, .. })));
        assert!(stream_a.next_event().unwrap().is_none());
        drop(stream_a);
        srv_a.join().unwrap();
        let seen_a = queries_a.lock().unwrap();
        assert!(seen_a.iter().any(|q| q == "SET @source_binlog_checksum = 'CRC32'"));
        assert!(
            seen_a.iter().any(|q| q == "SET @master_binlog_checksum = 'CRC32'"),
            "fallback MUST also set @master_binlog_checksum without || short-circuit: {seen_a:?}"
        );
        assert!(seen_a.iter().any(|q| q == "SELECT @@global.binlog_checksum"));

        // Part B: Server with @@global.binlog_checksum = 'NONE' sends unchecksummed fake ROTATE + FDE([alg=0][4B CRC32]) + unchecksummed XID!
        let listener_b = TcpListener::bind("127.0.0.1:0").unwrap();
        let port_b = listener_b.local_addr().unwrap().port();
        let queries_b = Arc::new(Mutex::new(Vec::<String>::new()));
        let qb_srv = Arc::clone(&queries_b);
        let srv_b = thread::spawn(move || {
            let (mut s, _) = listener_b.accept().unwrap();
            send_my_handshake(&mut s, "8.0.36");
            while let Some((_, pkt)) = read_my_pkt(&mut s) {
                if pkt[0] == 0x03 {
                    let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
                    qb_srv.lock().unwrap().push(sql.clone());
                    if sql == "SELECT @@sql_mode" {
                        write_single_cell_result(&mut s, "@@sql_mode", "STRICT_TRANS_TABLES");
                    } else if sql == "SELECT @@global.binlog_checksum" {
                        write_single_cell_result(&mut s, "@@global.binlog_checksum", "NONE");
                    } else {
                        write_my_pkt(&mut s, 1, &ok_pkt());
                    }
                } else if pkt[0] == 0x12 {
                    // Fake ROTATE_EVENT (type=4, next_pos=0, NO 4B checksum)
                    let mut rot_body = 4u64.to_le_bytes().to_vec();
                    rot_body.extend_from_slice(b"mysql-bin.000007");
                    let rot = build_binlog_event_raw(4, 0, &rot_body, false);
                    write_my_pkt(&mut s, 1, &wrap_ok(&rot));
                    // 5.6.1+/8.0 FDE with [alg=0][4B real CRC32]
                    let fde_none = build_fde_v4(Some(0), true);
                    write_my_pkt(&mut s, 2, &wrap_ok(&fde_none));
                    // Unchecksummed XID_EVENT (type=16, NO 4B checksum)
                    let xid = build_binlog_event_raw(16, 150, &77u64.to_le_bytes(), false);
                    write_my_pkt(&mut s, 3, &wrap_ok(&xid));
                    try_write_my_pkt(&mut s, 4, &[0xFE, 0, 0, 2, 0]);
                    break;
                }
            }
        });
        let client_b = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port_b, "repl", None)).unwrap();
        let mut stream_b = MysqlBinlogStream::new(
            client_b,
            202,
            MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None },
        );
        assert!(matches!(stream_b.next_event().unwrap(), Some(CdcEvent::Commit { xid: 77, .. })));
        assert_eq!(
            stream_b.cursor().file,
            "mysql-bin.000007",
            "unchecksummed fake ROTATE filename must not lose trailing 4 bytes"
        );
        assert!(stream_b.next_event().unwrap().is_none());
        drop(stream_b);
        srv_b.join().unwrap();
        let seen_b = queries_b.lock().unwrap();
        assert!(
            seen_b.iter().any(|q| q == "SET @source_binlog_checksum = 'CRC32', @master_binlog_checksum = 'CRC32'"),
            "primary negotiation must set BOTH @source_binlog_checksum and @master_binlog_checksum: {seen_b:?}"
        );

        // Part C: Direct MysqlBinlogDecoder FDE transitions (CRC32 -> 5.6.1+ NONE -> CRC32 -> pre-5.6 NONE)
        let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor::default());
        dec.set_checksum_crc32(true);

        // 1) Switch 4 -> 0 via 5.6.1+/8.0 FDE [alg=0][4B valid CRC32]
        assert!(dec.decode_event(&build_fde_v4(Some(0), true)).unwrap().is_none());
        let xid_no_crc = build_binlog_event_raw(16, 200, &101u64.to_le_bytes(), false);
        assert!(matches!(dec.decode_event(&xid_no_crc).unwrap(), Some(CdcEvent::Commit { xid: 101, .. })));

        // 2) Switch 0 -> 4 via 5.6.1+/8.0 FDE [alg=1][4B valid CRC32]
        assert!(dec.decode_event(&build_fde_v4(Some(1), true)).unwrap().is_none());
        let mut xid_crc = build_binlog_event_raw(16, 250, &102u64.to_le_bytes(), true);
        assert!(matches!(dec.decode_event(&xid_crc).unwrap(), Some(CdcEvent::Commit { xid: 102, .. })));
        *xid_crc.last_mut().unwrap() ^= 0xFF;
        assert!(dec.decode_event(&xid_crc).is_err(), "corrupt CRC32 must fail when FDE enabled CRC32");

        // 3) Switch 4 -> 0 via pre-5.6 FDE (no 4B CRC32, trailing 0 byte)
        assert!(dec.decode_event(&build_fde_v4(Some(0), false)).unwrap().is_none());
        assert!(matches!(dec.decode_event(&xid_no_crc).unwrap(), Some(CdcEvent::Commit { xid: 101, .. })));
    }

    #[test]
    fn r12_p1_7_mysql_partial_mask_pk_only_upsert_uses_values_without_ambiguity() {
        // Single-PK partial upsert with changed_cols_mask=[true, false] (only PK kept -> non_pk empty)
        let schema1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("bio", DataType::Utf8View, true),
        ]));
        let batch1 = RecordBatch::try_new(
            schema1,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec![Some("ignore_1"), Some("ignore_2")])),
            ],
        )
        .unwrap();
        let mut sink1 = MysqlTransactionalSink::new(
            CaptureMysqlExec::default(),
            TableId::new("app", "users"),
            vec!["id".into()],
        );
        sink1.begin_epoch("pm_e1", 1, WriteMode::Upsert).unwrap();
        sink1
            .write_op(SinkWriteOp::Upsert { batch: &batch1, changed_cols_mask: Some(&[true, false]) })
            .unwrap();
        let dml1: Vec<&String> = sink1
            .executor()
            .sqls
            .iter()
            .filter(|s| s.contains("`users`"))
            .collect();
        assert_eq!(dml1.len(), 1, "PK-only partial upsert must skip empty UPDATE and emit only INSERT: {dml1:?}");
        assert!(
            dml1[0].ends_with("ON DUPLICATE KEY UPDATE `id` = VALUES(`id`)"),
            "must use VALUES(`id`) to avoid MySQL Error 1052 ambiguity, got: {}",
            dml1[0]
        );
        assert!(!dml1[0].contains("ON DUPLICATE KEY UPDATE `id` = `id`"));

        // Composite-PK partial upsert with changed_cols_mask=[true, true, false]
        let schema2 = Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int64, false),
            Field::new("order_id", DataType::Int64, false),
            Field::new("note", DataType::Utf8View, true),
        ]));
        let batch2 = RecordBatch::try_new(
            schema2,
            vec![
                Arc::new(Int64Array::from(vec![10])),
                Arc::new(Int64Array::from(vec![20])),
                Arc::new(StringViewArray::from(vec![Some("skip")])),
            ],
        )
        .unwrap();
        let mut sink2 = MysqlTransactionalSink::new(
            CaptureMysqlExec::default(),
            TableId::new("app", "orders"),
            vec!["tenant_id".into(), "order_id".into()],
        );
        sink2.begin_epoch("pm_e2", 2, WriteMode::Upsert).unwrap();
        sink2
            .write_op(SinkWriteOp::Upsert { batch: &batch2, changed_cols_mask: Some(&[true, true, false]) })
            .unwrap();
        let dml2 = sink2.executor().sqls.iter().find(|s| s.contains("`orders`")).unwrap();
        assert!(
            dml2.ends_with("ON DUPLICATE KEY UPDATE `tenant_id` = VALUES(`tenant_id`)"),
            "composite PK partial upsert must emit VALUES(`tenant_id`), got: {dml2}"
        );
        assert!(!dml2.contains("ON DUPLICATE KEY UPDATE `tenant_id` = `tenant_id`"));
    }

    #[test]
    fn r12_p1_8_mysql_spatial_collection_types_map_to_binary_geometry_without_dlq() {
        let all_spatial = [
            "geometry",
            "point",
            "linestring",
            "polygon",
            "multipoint",
            "multilinestring",
            "multipolygon",
            "geomcollection",
            "geometrycollection",
            "MultiPolygon",
            "GEOMCOLLECTION",
        ];
        let mut fields = Vec::with_capacity(all_spatial.len());
        for (i, dt) in all_spatial.iter().enumerate() {
            let col = DiscoveredMysqlColumn {
                name: format!("g{i}"),
                data_type: (*dt).to_string(),
                column_type: (*dt).to_string(),
                nullable: true,
                char_max_len: None,
                num_precision: None,
                num_scale: None,
                charset_name: None,
            };
            let f = mysql_col_to_arrow_field(&col, false);
            assert_eq!(f.data_type(), &DataType::BinaryView, "DATA_TYPE '{dt}' must map to BinaryView");
            assert_eq!(
                extract_logical_type(&f),
                Some(LogicalType::Geometry),
                "DATA_TYPE '{dt}' must attach LogicalType::Geometry"
            );
            fields.push(f);
        }

        // Binary SRID+WKB containing invalid UTF-8 bytes MUST decode with 0 DLQ rows!
        let wkb_bytes: Vec<u8> = vec![0x00, 0x00, 0x00, 0x00, 0x01, 0x06, 0x00, 0x00, 0x00, 0xFF, 0xFE, 0x80];
        let row: Vec<Option<Vec<u8>>> = (0..fields.len()).map(|_| Some(wkb_bytes.clone())).collect();
        let schema = Arc::new(Schema::new(fields));
        let db = decode_mysql_text_rows(&schema, &[row], 1, 1, 1).unwrap();
        assert_eq!(db.dlq_count(), 0, "spatial collection binary SRID+WKB must not route to DLQ");
        for c in 0..schema.fields().len() {
            let arr = db.payload.column(c).as_any().downcast_ref::<BinaryViewArray>().unwrap();
            assert_eq!(arr.value(0), wkb_bytes.as_slice());
        }
    }
}
