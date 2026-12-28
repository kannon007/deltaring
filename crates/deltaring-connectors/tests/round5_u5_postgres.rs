//! Round-5 Unit `U5` PostgreSQL Regression Tests (`round5_u5_postgres`).
//!
//! Offline loopback coverage for:
//! - `R5-RL-1`: SCRAM-to-cleartext/MD5/duplicate-SASL downgrade & post-`AuthenticationOk` rejection
//! - `#224` #2: Built-in OIDs `19, 600..=604, 628, 718, 3220` DDL/partial-upsert casts + unresolved enum `ON CONFLICT` preserving BOTH `INSERT` and `UPDATE`
//! - `#224` #3: `copy_stream` skips `ROLLBACK` when `in_open_tx=true` and `adapter` enters `Poisoned`
//! - `#224` #4: `probe_single_pk_max` filters `WHERE pk > lo` preventing backwards resume cursor regression
//! - `#224` #5: `apply_session_gucs` sets `extra_float_digits = 3`
//! - `#224` #6: `PgMultiplexedCdcStream` savepoint `TRUNCATE` + `StreamAbort` preserves outer/committed TOAST entries
//! - `#224` #7: `openGauss` `fence_cursor` calls `pg_current_xlog_location()` instead of `pg_current_wal_lsn()`
//! - `#224` #8: Keyset pagination in `catalog` & `adapter_keyless` + `PgCopyTextDecoder` row/byte bounds

#![forbid(unsafe_code)]

#[cfg(test)]
#[cfg(feature = "postgres")]
mod u5_pg {
    use std::collections::{HashMap, HashSet};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        with_logical_type, CdcEvent, LogicalType, MultiplexedCdcStream, NamespaceFilter,
        SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitDesc, SplitEnumerator, SplitReader,
        TableId, TableSchemaPlan, TableSpec, TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::postgres::pg_copy_binary::PgCopyTextDecoder;
    use deltaring_connectors::postgres::{
        encode_pgoutput_v2, encode_xlog_data,
        fetch_table_deltaring_batches_offline, field_to_pg_sql, pg_col_to_arrow_field,
        render_pg_create_table_sql, DiscoveredPgTable, PgCatalogSplitAdapter, PgColumn,
        PgMultiplexedCdcStream, PgOutputMessage, PgQueryClient, PgReplicationClientConfig,
        PgSplitBound, PgSplitCursor, PgSqlExecutor, PgTransactionalSink, PgWalError, TupleField,
        XLogData, PG_OID_META_KEY,
    };

    fn write_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
        s.flush().unwrap();
    }

    fn read_frontend_frame(s: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() {
            s.read_exact(&mut body).unwrap();
        }
        (hdr[0], body)
    }

    fn read_startup(s: &mut TcpStream) {
        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf).unwrap();
        let slen = i32::from_be_bytes(len_buf) as usize;
        let mut sbody = vec![0u8; slen - 4];
        s.read_exact(&mut sbody).unwrap();
    }

    fn accept_trust_startup(listener: &TcpListener) -> (TcpStream, String) {
        let (mut s, _) = listener.accept().unwrap();
        read_startup(&mut s);
        write_frame(&mut s, b'R', &0i32.to_be_bytes());
        write_frame(&mut s, b'Z', b"I");
        let (t, guc) = read_frontend_frame(&mut s);
        assert_eq!(t, b'Q');
        let guc_sql = String::from_utf8_lossy(&guc[..guc.len().saturating_sub(1)]).into_owned();
        write_frame(&mut s, b'C', b"SET\0");
        write_frame(&mut s, b'Z', b"I");
        (s, guc_sql)
    }

    fn encode_row_desc(cols: &[(&str, u32, i32)]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for &(name, oid, typmod) in cols {
            b.extend_from_slice(name.as_bytes());
            b.push(0);
            b.extend_from_slice(&0u32.to_be_bytes());
            b.extend_from_slice(&0i16.to_be_bytes());
            b.extend_from_slice(&oid.to_be_bytes());
            b.extend_from_slice(&(-1i16).to_be_bytes());
            b.extend_from_slice(&typmod.to_be_bytes());
            b.extend_from_slice(&0i16.to_be_bytes());
        }
        b
    }

    fn encode_data_row(fields: &[Option<&[u8]>]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(fields.len() as i16).to_be_bytes());
        for f in fields {
            match f {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(v) => {
                    b.extend_from_slice(&(v.len() as i32).to_be_bytes());
                    b.extend_from_slice(v);
                }
            }
        }
        b
    }

    fn send_rows(s: &mut TcpStream, cols: &[(&str, u32, i32)], rows: &[Vec<Option<&[u8]>>], tx: u8) {
        write_frame(s, b'T', &encode_row_desc(cols));
        for row in rows {
            write_frame(s, b'D', &encode_data_row(row));
        }
        write_frame(s, b'C', format!("SELECT {}\0", rows.len()).as_bytes());
        write_frame(s, b'Z', &[tx]);
    }

    fn write_pg_err(s: &mut TcpStream, code: &str, msg: &str, tx_status: u8) {
        let mut body = Vec::new();
        body.push(b'S');
        body.extend_from_slice(b"ERROR\0");
        body.push(b'C');
        body.extend_from_slice(code.as_bytes());
        body.push(0);
        body.push(b'M');
        body.extend_from_slice(msg.as_bytes());
        body.push(0);
        body.push(0);
        write_frame(s, b'E', &body);
        write_frame(s, b'Z', &[tx_status]);
    }

    #[derive(Default)]
    struct MockPgExec {
        sql_log: Vec<String>,
        committed: HashSet<String>,
        table: Option<DiscoveredPgTable>,
    }

    impl PgSqlExecutor for MockPgExec {
        fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> {
            if let Some(lbl) = sql.split("VALUES ('").nth(1).and_then(|r| r.split('\'').next()) {
                self.committed.insert(lbl.to_string());
            }
            self.sql_log.push(sql.to_string());
            Ok(())
        }
        fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> {
            Ok(self.committed.iter().any(|l| sql.contains(&format!("'{l}'"))))
        }
        fn inspect_pg_table(&mut self, _ns: &str, _tbl: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
            Ok(self.table.clone())
        }
    }

    // 1. R5-RL-1: SCRAM downgrade to cleartext (3), MD5 (5), duplicate SASL (10), and post-Ok (11/12/3/5/10)
    #[test]
    fn r5_rl_1_blocks_scram_downgrade_and_post_auth_ok_frames_without_sending_password() {
        for (name, second_code, extra, after_ok) in [
            ("scram_to_cleartext", 3i32, &[][..], false),
            ("scram_to_md5", 5i32, &[1u8, 2, 3, 4][..], false),
            ("scram_to_dup_sasl", 10i32, b"SCRAM-SHA-256\0\0", false),
            ("ok_to_cleartext", 3i32, &[][..], true),
            ("ok_to_md5", 5i32, &[1u8, 2, 3, 4][..], true),
            ("ok_to_sasl", 10i32, b"SCRAM-SHA-256\0\0", true),
            ("ok_to_sasl_cont", 11i32, b"r=abc,s=AAAA,i=4096", true),
            ("ok_to_sasl_final", 12i32, b"v=AAAA", true),
        ] {
            let leaked = Arc::new(AtomicBool::new(false));
            let leaked_srv = Arc::clone(&leaked);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let srv = thread::spawn(move || {
                let (mut s, _) = listener.accept().unwrap();
                let _ = s.set_read_timeout(Some(Duration::from_millis(250)));
                read_startup(&mut s);
                if after_ok {
                    write_frame(&mut s, b'R', &0i32.to_be_bytes());
                } else {
                    let mut sasl = Vec::new();
                    sasl.extend_from_slice(&10i32.to_be_bytes());
                    sasl.extend_from_slice(b"SCRAM-SHA-256\0\0");
                    write_frame(&mut s, b'R', &sasl);
                    let (tag, _init) = read_frontend_frame(&mut s);
                    assert_eq!(tag, b'p');
                }
                let mut downgraded = Vec::new();
                downgraded.extend_from_slice(&second_code.to_be_bytes());
                downgraded.extend_from_slice(extra);
                write_frame(&mut s, b'R', &downgraded);
                // Client MUST disconnect without sending any b'p' password frame!
                let mut buf = [0u8; 64];
                if let Ok(n) = s.read(&mut buf) {
                    if n > 0 && buf[0] == b'p' {
                        leaked_srv.store(true, Ordering::SeqCst);
                    }
                }
            });

            let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
            cfg.auth_credential = Some("super_secret_pw".into());
            let err = PgQueryClient::connect(&cfg).err().expect(name);
            srv.join().unwrap();
            assert!(!leaked.load(Ordering::SeqCst), "{name}: client leaked credential frame on wire");
            assert!(
                err.to_string().contains("downgrade") || err.to_string().contains("AuthenticationOk"),
                "{name}: unexpected error: {err}"
            );
        }
    }

    // 2. #224 #2: Built-in geom/name/pg_lsn OIDs & unresolved enum partial upsert preserving INSERT + UPDATE
    #[test]
    fn r5_u5_builtin_geom_name_lsn_and_unresolved_enum_partial_upsert() {
        for (oid, expected_sql) in [
            (19u32, "pg_catalog.name"),
            (600, "pg_catalog.point"),
            (601, "pg_catalog.lseg"),
            (602, "pg_catalog.path"),
            (603, "pg_catalog.box"),
            (604, "pg_catalog.polygon"),
            (628, "pg_catalog.line"),
            (718, "pg_catalog.circle"),
            (3220, "pg_catalog.pg_lsn"),
        ] {
            let f = pg_col_to_arrow_field("c", oid, -1, true);
            assert_eq!(f.metadata().get(PG_OID_META_KEY).map(String::as_str), Some(oid.to_string().as_str()));
            assert_eq!(field_to_pg_sql(&f).unwrap(), expected_sql);
        }
        // Bare LogicalType::Geometry without pg_oid still maps to TEXT.
        let bare_geom = with_logical_type(Field::new("g", DataType::Utf8View, true), LogicalType::Geometry);
        assert_eq!(field_to_pg_sql(&bare_geom).unwrap(), "TEXT");

        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("id", 20, -1, false),
            pg_col_to_arrow_field("body", 25, -1, true),
            pg_col_to_arrow_field("pt", 600, -1, true),
            pg_col_to_arrow_field("lsn", 3220, -1, true),
            pg_col_to_arrow_field("nm", 19, -1, true),
        ]));
        let ddl = render_pg_create_table_sql("public", "geo_tbl", &schema, &["id".into()]).unwrap();
        assert!(ddl.contains("\"pt\" pg_catalog.point") && ddl.contains("\"lsn\" pg_catalog.pg_lsn") && ddl.contains("\"nm\" pg_catalog.name"), "{ddl}");

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec!["skip"])),
                Arc::new(StringViewArray::from(vec!["(1,2)"])),
                Arc::new(StringViewArray::from(vec!["0/10"])),
                Arc::new(StringViewArray::from(vec!["rel_a"])),
            ],
        ).unwrap();
        let tbl = TableId::new("public", "geo_tbl");
        let mut sink = PgTransactionalSink::new(MockPgExec::default(), tbl.clone(), vec!["id".into()]);
        sink.apply_plan(&tbl, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();
        TransactionalTableSink::begin_epoch(&mut sink, "dr_geo_e1", 1, WriteMode::Upsert).unwrap();
        sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: Some(&[true, false, true, true, true]) }).unwrap();
        let tok = sink.prepare_epoch("dr_geo_e1", 1).unwrap();
        sink.commit_epoch(&tok).unwrap();
        let sql = sink.executor().sql_log.iter().find(|s| s.starts_with("WITH _qv")).expect("CTE partial upsert");
        assert!(sql.contains("::pg_catalog.point") && sql.contains("::pg_catalog.pg_lsn") && sql.contains("::pg_catalog.name"), "{sql}");
        assert!(!sql.contains("::TEXT"), "built-in geom/lsn/name must not cast to ::TEXT: {sql}");

        // Unresolved custom enum OID >= 16384 with nullable target_schema uses ON CONFLICT (preserving INSERT + UPDATE) with raw literals;
        // without target_schema (cannot prove omitted columns are nullable) it MUST fail closed (R6-RL-3).
        let mut enum_meta = HashMap::new();
        enum_meta.insert(PG_OID_META_KEY.to_string(), "16400".to_string());
        let enum_sc = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("body", DataType::Utf8View, true),
            Field::new("status", DataType::Utf8View, true).with_metadata(enum_meta.clone()),
        ]));
        let enum_batch = RecordBatch::try_new(
            Arc::clone(&enum_sc),
            vec![
                Arc::new(Int64Array::from(vec![10])),
                Arc::new(StringViewArray::from(vec!["ignored"])),
                Arc::new(StringViewArray::from(vec!["active"])),
            ],
        ).unwrap();
        let etbl = TableId::new("public", "enum_tbl");
        let enum_disc = DiscoveredPgTable {
            rel_oid: 20_010, namespace: "public".into(), name: "enum_tbl".into(),
            relkind: b'r', replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "status".into(), type_oid: 16_400, atttypmod: -1 },
            ],
            pk_columns: vec!["id".into()],
        };
        let mut esink = PgTransactionalSink::new(
            MockPgExec { table: Some(enum_disc), ..Default::default() }, etbl.clone(), vec!["id".into()],
        );
        TransactionalTableSink::begin_epoch(&mut esink, "dr_enum_e1", 1, WriteMode::Upsert).unwrap();
        esink.write_op(SinkWriteOp::Upsert { batch: &enum_batch, changed_cols_mask: Some(&[true, false, true]) }).unwrap();
        let etok = esink.prepare_epoch("dr_enum_e1", 1).unwrap();
        esink.commit_epoch(&etok).unwrap();
        let esql = esink.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"enum_tbl\"")).expect("enum upsert SQL");
        assert!(
            esql.starts_with("INSERT INTO \"public\".\"enum_tbl\" (\"id\", \"status\") VALUES (10, 'active') ON CONFLICT (\"id\") DO UPDATE SET \"status\" = EXCLUDED.\"status\""),
            "unresolved enum partial upsert must preserve INSERT + UPDATE without ::TEXT: {esql}"
        );

        let mut esink_no_ts = PgTransactionalSink::new(MockPgExec::default(), etbl.clone(), vec!["id".into()]);
        TransactionalTableSink::begin_epoch(&mut esink_no_ts, "dr_enum_e1b", 1, WriteMode::Upsert).unwrap();
        assert!(esink_no_ts.write_op(SinkWriteOp::Upsert { batch: &enum_batch, changed_cols_mask: Some(&[true, false, true]) }).is_err());

        // Unresolved custom enum PK-only partial upsert with nullable target_schema emits ON CONFLICT ... DO NOTHING without ::TEXT.
        let pk_only_sc = Arc::new(Schema::new(vec![
            Field::new("code", DataType::Utf8View, false).with_metadata(enum_meta),
            Field::new("note", DataType::Utf8View, true),
        ]));
        let pk_only_b = RecordBatch::try_new(
            pk_only_sc,
            vec![
                Arc::new(StringViewArray::from(vec!["vip"])),
                Arc::new(StringViewArray::from(vec!["skip"])),
            ],
        ).unwrap();
        let ptbl = TableId::new("public", "enum_pk_tbl");
        let pk_disc = DiscoveredPgTable {
            rel_oid: 20_011, namespace: "public".into(), name: "enum_pk_tbl".into(),
            relkind: b'r', replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "code".into(), type_oid: 16_400, atttypmod: -1 },
                PgColumn { flags: 0, name: "note".into(), type_oid: 25, atttypmod: -1 },
            ],
            pk_columns: vec!["code".into()],
        };
        let mut psink = PgTransactionalSink::new(
            MockPgExec { table: Some(pk_disc), ..Default::default() }, ptbl.clone(), vec!["code".into()],
        );
        TransactionalTableSink::begin_epoch(&mut psink, "dr_epk_e1", 1, WriteMode::Upsert).unwrap();
        psink.write_op(SinkWriteOp::Upsert { batch: &pk_only_b, changed_cols_mask: Some(&[true, false]) }).unwrap();
        let ptok = psink.prepare_epoch("dr_epk_e1", 1).unwrap();
        psink.commit_epoch(&ptok).unwrap();
        let psql = psink.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"enum_pk_tbl\"")).unwrap();
        assert!(psql.contains("VALUES ('vip') ON CONFLICT (\"code\") DO NOTHING"), "{psql}");
    }

    // 3, 4, 5: extra_float_digits=3, copy_stream skips ROLLBACK + adapter Poisoned, probe_single_pk_max filters > lo
    #[test]
    fn r5_u5_session_gucs_snapshot_poisoned_and_monotonic_pk_max_probe() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s, guc_sql) = accept_trust_startup(&listener);
            assert!(guc_sql.contains("SET extra_float_digits = 3"), "missing extra_float_digits=3: {guc_sql}");

            // Discover `public.orders` (id BIGINT PK)
            assert_eq!(read_frontend_frame(&mut s).0, b'Q');
            send_rows(&mut s, &[("oid", 26, -1), ("nspname", 19, -1), ("relname", 19, -1), ("relkind", 18, -1), ("relreplident", 18, -1)],
                &[vec![Some(b"16384"), Some(b"public"), Some(b"orders"), Some(b"r"), Some(b"d")]], b'I');
            assert_eq!(read_frontend_frame(&mut s).0, b'Q');
            send_rows(&mut s, &[("oid", 26, -1), ("attname", 19, -1), ("atttypid", 26, -1), ("atttypmod", 23, -1)],
                &[vec![Some(b"16384"), Some(b"id"), Some(b"20"), Some(b"-1")]], b'I');
            assert_eq!(read_frontend_frame(&mut s).0, b'Q');
            send_rows(&mut s, &[("oid", 26, -1), ("attname", 19, -1)], &[vec![Some(b"16384"), Some(b"id")]], b'I');

            // Planned PK ranges: 2 ranges -> (None, 100), (100, None); final probe MUST filter > '100'::pg_catalog.int8!
            let (_, q_sz) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_sz).unwrap().contains("pg_relation_size"));
            send_rows(&mut s, &[("sz", 20, -1), ("rt", 20, -1)], &[vec![Some(b"20971520"), Some(b"1000")]], b'I');
            let (_, q_st) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_st).unwrap().contains("pg_stats"));
            send_rows(&mut s, &[("hb", 25, -1)], &[vec![Some(b"{10,100}")]], b'I');
            let (_, q_max) = read_frontend_frame(&mut s);
            let q_max_s = std::str::from_utf8(&q_max).unwrap();
            assert!(q_max_s.contains("WHERE \"id\" > '100'::pg_catalog.int8"), "unfiltered probe_single_pk_max: {q_max_s}");
            send_rows(&mut s, &[("_dr_pk_max", 25, -1)], &[], b'I'); // All rows > 100 deleted!

            // Pin exported snapshot #1 -> COPY returns E+Z('E'); copy_stream MUST NOT emit ROLLBACK!
            let (_, q_beg) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_beg).unwrap().contains("REPEATABLE READ"));
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");
            let (_, q_snap) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_snap).unwrap().contains("SET TRANSACTION SNAPSHOT"));
            write_frame(&mut s, b'C', b"SET\0");
            write_frame(&mut s, b'Z', b"T");

            let (_, q_copy) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_copy).unwrap().starts_with("COPY "));
            write_pg_err(&mut s, "42501", "permission denied for COPY", b'E');

            // Next frame MUST be ROLLBACK from pin_exported_snapshot re-pinning (NOT from copy_stream,
            // and NO second read_split COPY sent while Poisoned!).
            let (_, q_rb) = read_frontend_frame(&mut s);
            assert_eq!(q_rb, b"ROLLBACK;\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0");
            write_frame(&mut s, b'Z', b"I");

            // Re-pin #2 succeeds cleanly.
            let (_, q_beg2) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_beg2).unwrap().contains("REPEATABLE READ"));
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");
            let (_, q_snap2) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_snap2).unwrap().contains("SET TRANSACTION SNAPSHOT"));
            write_frame(&mut s, b'C', b"SET\0");
            write_frame(&mut s, b'Z', b"T");

            // Drop rolls back snapshot #2.
            assert_eq!(read_frontend_frame(&mut s).1, b"ROLLBACK;\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0");
            write_frame(&mut s, b'Z', b"I");
            assert_eq!(read_frontend_frame(&mut s).0, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        {
            let mut adapter = PgCatalogSplitAdapter::new(&mut client, 1, false);
            let tbl = TableId::new("public", "orders");
            let schema = Arc::new(Schema::new(vec![pg_col_to_arrow_field("id", 20, -1, false)]));
            let spec = TableSpec::new(tbl, schema, vec!["id".into()]);

            let (_s0, c0) = adapter.next_split(&spec, None, 100).unwrap().unwrap();
            let (_s1, c1) = adapter.next_split(&spec, Some(&c0), 100).unwrap().unwrap();
            let resume = adapter.extract_incremental_resume_cursor(&c1).unwrap();
            assert_eq!(
                serde_json::from_slice::<PgSplitCursor>(resume.raw_bytes()).unwrap(),
                PgSplitCursor::AfterKeyTuple(vec!["100".into()]),
                "resume cursor must stay >= lo when all rows > lo were deleted"
            );

            adapter.pin_exported_snapshot("00000003-00000001-1").unwrap();
            let bad_split = SplitDesc { split_id: 9, payload: serde_json::to_vec(&PgSplitBound::default()).unwrap() };
            assert!(adapter.read_split(&spec, &bad_split).is_err());
            let err2 = adapter.read_split(&spec, &bad_split).err().expect("Poisoned must fail closed");
            assert!(err2.to_string().contains("poisoned"), "{err2}");
            adapter.pin_exported_snapshot("00000003-00000001-2").unwrap();
        }
        client.close().unwrap();
        srv.join().unwrap();
    }

    // 6 & 7: openGauss pg_current_xlog_location() + PgMultiplexedCdcStream savepoint ClearAll revert
    #[test]
    fn r5_u5_opengauss_lsn_and_stream_savepoint_truncate_abort() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let rel = deltaring_connectors::postgres::PgRelation {
            rel_id: 500,
            namespace: "public".into(),
            name: "docs".into(),
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "tag".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let spec = TableSpec::new(TableId::new("public", "docs"), rel.to_arrow_schema().unwrap(), vec!["id".into()]);
        let saved_body = "SAVED_TOAST_BODY_".repeat(20);
        let mut wal_frames = Vec::new();
        let push_v2 = |out: &mut Vec<Vec<u8>>, lsn: u64, msg: &PgOutputMessage<'_>, sub: Option<u32>| {
            let payload = encode_pgoutput_v2(msg, sub);
            out.push(encode_xlog_data(&XLogData {
                wal_start: lsn,
                wal_end: lsn,
                server_ts_us: 0,
                payload: &payload,
            }));
        };
        // Tx1 commits id=1 -> saved_body in toast_cache
        push_v2(&mut wal_frames, 10, &PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 1 }, None);
        push_v2(&mut wal_frames, 11, &PgOutputMessage::Relation(rel), None);
        push_v2(&mut wal_frames, 12, &PgOutputMessage::Insert {
            rel_id: 500,
            tuple: vec![TupleField::Text(b"1"), TupleField::Text(saved_body.as_bytes()), TupleField::Text(b"init")],
        }, None);
        push_v2(&mut wal_frames, 14, &PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 }, None);
        // Tx2 streamed: savepoint 201 runs TRUNCATE, then StreamAbort(200, 201), then top-level Update(UnchangedToast)
        push_v2(&mut wal_frames, 20, &PgOutputMessage::StreamStart { xid: 200, first_segment: true }, None);
        push_v2(&mut wal_frames, 21, &PgOutputMessage::Truncate { options: 0, rel_ids: vec![500] }, Some(201));
        push_v2(&mut wal_frames, 22, &PgOutputMessage::StreamStop, None);
        push_v2(&mut wal_frames, 23, &PgOutputMessage::StreamAbort { xid: 200, subxid: 201 }, None);
        push_v2(&mut wal_frames, 24, &PgOutputMessage::StreamStart { xid: 200, first_segment: false }, None);
        push_v2(&mut wal_frames, 25, &PgOutputMessage::Update {
            rel_id: 500, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"after_sp_abort")],
        }, Some(200));
        push_v2(&mut wal_frames, 26, &PgOutputMessage::StreamStop, None);
        push_v2(&mut wal_frames, 27, &PgOutputMessage::StreamCommit { flags: 0, xid: 200, commit_lsn: 27, end_lsn: 28, commit_ts_us: 200 }, None);

        let srv = thread::spawn(move || {
            let (mut s_repl, _) = listener.accept().unwrap();
            read_startup(&mut s_repl);
            write_frame(&mut s_repl, b'R', &0i32.to_be_bytes());
            write_frame(&mut s_repl, b'S', b"server_version\x009.2.4 (openGauss 5.0.0)\0");
            write_frame(&mut s_repl, b'Z', b"I");

            let (mut s_meta, _) = listener.accept().unwrap();
            read_startup(&mut s_meta);
            write_frame(&mut s_meta, b'R', &0i32.to_be_bytes());
            write_frame(&mut s_meta, b'S', b"server_version\x009.2.4 (openGauss 5.0.0)\0");
            write_frame(&mut s_meta, b'Z', b"I");
            let (_, _) = read_frontend_frame(&mut s_meta);
            write_frame(&mut s_meta, b'C', b"SET\0");
            write_frame(&mut s_meta, b'Z', b"I");

            let meta_thr = thread::spawn(move || {
                let mut saw_xlog_fn = false;
                loop {
                    let mut hdr = [0u8; 5];
                    if s_meta.read_exact(&mut hdr).is_err() { break; }
                    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                    let mut body = vec![0u8; len.saturating_sub(4)];
                    if !body.is_empty() && s_meta.read_exact(&mut body).is_err() { break; }
                    if hdr[0] != b'Q' { break; }
                    let sql = std::str::from_utf8(&body).unwrap_or("").trim_end_matches('\0');
                    if sql.contains("pg_replication_slots") {
                        send_rows(&mut s_meta, &[("lsn", 25, -1)], &[vec![Some(b"0/10")]], b'I');
                    } else if sql.contains("pg_current_xlog_location") {
                        saw_xlog_fn = true;
                        send_rows(&mut s_meta, &[("lsn", 25, -1)], &[vec![Some(b"0/30")]], b'I');
                    } else if sql.contains("pg_current_wal_lsn") {
                        panic!("openGauss must NOT call pg_current_wal_lsn(): {sql}");
                    } else {
                        write_frame(&mut s_meta, b'C', b"SELECT 0\0");
                        write_frame(&mut s_meta, b'Z', b"I");
                    }
                }
                assert!(saw_xlog_fn, "openGauss fence_cursor must invoke pg_current_xlog_location()");
            });

            let (tag, _start) = read_frontend_frame(&mut s_repl);
            assert_eq!(tag, b'Q');
            write_frame(&mut s_repl, b'W', &[0, 0, 1, 0]);
            for f in wal_frames {
                write_frame(&mut s_repl, b'd', &f);
            }
            let _ = s_repl.read(&mut [0u8; 8]);
            meta_thr.join().unwrap();
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut stream = PgMultiplexedCdcStream::connect(
            &cfg, "dr_slot", "dr_pub", true, 1, &[spec], None, Duration::from_millis(50),
        ).unwrap();
        let _fence = stream.fence_cursor().unwrap();
        let mut resolved_body = None;
        for _ in 0..64 {
            let Some(ev) = stream.next_event().unwrap() else { break; };
            if let CdcEvent::Data { batch, .. } = ev {
                let rb = &batch.batch.payload;
                let tags = rb.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                let bodies = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..rb.num_rows() {
                    if tags.value(r) == "after_sp_abort" && !bodies.is_null(r) {
                        resolved_body = Some(bodies.value(r).to_string());
                    }
                }
                if resolved_body.is_some() { break; }
            }
        }
        assert_eq!(resolved_body.as_deref(), Some(saved_body.as_str()), "rolled-back savepoint TRUNCATE must preserve committed TOAST body");
        drop(stream);
        srv.join().unwrap();
    }

    // 8: Keyset pagination in catalog & adapter_keyless + PgCopyTextDecoder row/byte bounds
    #[test]
    fn r5_u5_keyset_pagination_and_text_copy_bounds() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s, _) = accept_trust_startup(&listener);

            // Composite PK offline pull: page 1 & page 2 must use keyset tuple comparison (no OFFSET!).
            assert_eq!(read_frontend_frame(&mut s).1, b"BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;\0");
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");
            let p1 = String::from_utf8(read_frontend_frame(&mut s).1).unwrap();
            assert!(!p1.contains("OFFSET"), "PK pull must not use OFFSET: {p1}");
            send_rows(&mut s, &[("tenant_id", 20, -1), ("item_id", 20, -1)],
                &[vec![Some(b"1"), Some(b"10")], vec![Some(b"1"), Some(b"20")]], b'T');
            let p2 = String::from_utf8(read_frontend_frame(&mut s).1).unwrap();
            assert!(p2.contains("WHERE (\"tenant_id\", \"item_id\") > ('1'::pg_catalog.int8, '20'::pg_catalog.int8)") && !p2.contains("OFFSET"), "{p2}");
            send_rows(&mut s, &[("tenant_id", 20, -1), ("item_id", 20, -1)], &[vec![Some(b"2"), Some(b"5")]], b'T');
            assert_eq!(read_frontend_frame(&mut s).1, b"COMMIT;\0");
            write_frame(&mut s, b'C', b"COMMIT\0");
            write_frame(&mut s, b'Z', b"I");

            // Discover keyless table (for adapter_keyless read_split keyset check)
            assert_eq!(read_frontend_frame(&mut s).0, b'Q');
            send_rows(&mut s, &[("oid", 26, -1), ("nspname", 19, -1), ("relname", 19, -1), ("relkind", 18, -1), ("relreplident", 18, -1)],
                &[vec![Some(b"16390"), Some(b"public"), Some(b"logs"), Some(b"r"), Some(b"n")]], b'I');
            assert_eq!(read_frontend_frame(&mut s).0, b'Q');
            send_rows(&mut s, &[("oid", 26, -1), ("attname", 19, -1), ("atttypid", 26, -1), ("atttypmod", 23, -1)],
                &[vec![Some(b"16390"), Some(b"msg"), Some(b"25"), Some(b"-1")]], b'I');
            assert_eq!(read_frontend_frame(&mut s).0, b'Q');
            send_rows(&mut s, &[("oid", 26, -1), ("attname", 19, -1)], &[], b'I');

            // read_split on tid_range: page 1 returns 4096 rows, page 2 uses ctid > '(10,42)'::pg_catalog.tid (no OFFSET!).
            assert_eq!(read_frontend_frame(&mut s).1, b"BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;\0");
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");
            let k1 = String::from_utf8(read_frontend_frame(&mut s).1).unwrap();
            assert!(k1.contains("ctid::text AS \"_dr_k_ctid\"") && !k1.contains("OFFSET"), "{k1}");
            let mut batch_rows = Vec::with_capacity(4096);
            for i in 0..4096 {
                let ctid = if i == 4095 { b"(10,42)".as_slice() } else { b"(0,1)".as_slice() };
                batch_rows.push(vec![Some(b"hi".as_slice()), Some(ctid)]);
            }
            send_rows(&mut s, &[("msg", 25, -1), ("_dr_k_ctid", 25, -1)], &batch_rows, b'T');
            let k2 = String::from_utf8(read_frontend_frame(&mut s).1).unwrap();
            assert!(k2.contains("ctid > '(10,42)'::pg_catalog.tid") && !k2.contains("OFFSET"), "{k2}");
            send_rows(&mut s, &[("msg", 25, -1), ("_dr_k_ctid", 25, -1)], &[], b'T');
            assert_eq!(read_frontend_frame(&mut s).1, b"ROLLBACK;\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0");
            write_frame(&mut s, b'Z', b"I");
            assert_eq!(read_frontend_frame(&mut s).0, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        let comp_tbl = DiscoveredPgTable {
            rel_oid: 16385,
            namespace: "public".into(),
            name: "items".into(),
            relkind: b'r',
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "tenant_id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 1, name: "item_id".into(), type_oid: 20, atttypmod: -1 },
            ],
            pk_columns: vec!["tenant_id".into(), "item_id".into()],
        };
        let bs = fetch_table_deltaring_batches_offline(&mut client, &comp_tbl, None, 2, 1, 1, 1, 0).unwrap();
        assert_eq!(bs.len(), 2);
        assert_eq!(bs[0].num_rows() + bs[1].num_rows(), 3);

        {
            let mut adapter = PgCatalogSplitAdapter::new(&mut client, 1, false);
            let tables = adapter.list_tables(&NamespaceFilter::default()).unwrap();
            assert_eq!(tables.len(), 1);
            let logs_spec = adapter.table_spec(&tables[0]).unwrap();
            let split = SplitDesc {
                split_id: 0,
                payload: serde_json::to_vec(&PgSplitBound { tid_range: Some((0, Some(64))), ..Default::default() }).unwrap(),
            };
            let got: Vec<_> = adapter.read_split(&logs_spec, &split).unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].payload.num_columns(), 1, "synthetic _dr_k_ctid must be stripped");
            assert_eq!(got[0].num_rows(), 4096);
        }
        client.close().unwrap();
        srv.join().unwrap();

        // PgCopyTextDecoder: caps batch_rows <= 4096 and flushes on >= 4 MiB buffered text bytes.
        let dec_sc = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
        let mut dec_rows = PgCopyTextDecoder::new(Arc::clone(&dec_sc), 65_536, true);
        let mut chunk = Vec::new();
        for _ in 0..4097 { chunk.extend_from_slice(b"a\n"); }
        let mut out_rows = Vec::new();
        dec_rows.feed_chunk(&chunk, &mut out_rows).unwrap();
        assert_eq!(out_rows.len(), 1, "65536 batch_rows must clamp to <= 4096");
        assert_eq!(out_rows[0].num_rows(), 4096);
        dec_rows.finish(&mut out_rows).unwrap();
        assert_eq!(out_rows.len(), 2);
        assert_eq!(out_rows[1].num_rows(), 1);

        let mut dec_bytes = PgCopyTextDecoder::new(dec_sc, 4096, true);
        let wide = format!("{}\n", "x".repeat(50 * 1024));
        let mut out_bytes = Vec::new();
        for _ in 0..100 {
            dec_bytes.feed_chunk(wide.as_bytes(), &mut out_bytes).unwrap();
        }
        assert!(!out_bytes.is_empty(), "100 x 50 KiB rows (5 MiB) must flush before finish()");
        dec_bytes.finish(&mut out_bytes).unwrap();
        assert_eq!(out_bytes.iter().map(|b| b.num_rows()).sum::<usize>(), 100);
    }
}
