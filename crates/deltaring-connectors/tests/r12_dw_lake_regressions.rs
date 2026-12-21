//! Round 12 Regression Suite for DW / Lakehouse / MongoDB / OLAP / Dialects / Search (4 P0 + 6 P1).
//!
//! Covers:
//! - P0-5: MongoDB `ext_codec` ISO-8601 year overflow & double-sign rejection (`days_from_civil`)
//! - P0-6: ClickHouse `query_tsv` preserving 1-column empty-string PK rows (`"\n"`)
//! - P0-7: Snowflake `try_format_watermark_sql_literal` DATE days range validation
//! - P0-8: MSSQL `AdbcDialectSource::next_split` pinning persisted `last_rowversion` on restart
//! - P1-1: Iceberg `incremental_between` rejecting non-append (`overwrite`/`delete`/`replace`) snapshots
//! - P1-2: Iceberg data commits preserving active columns & order (widening absent `required`, no 409 reorder)
//! - P1-3: 8-sink `WriteMode::OverwritePartition` preflight rejection + `dialects/sink.rs` zero dangling tx
//! - P1-4: 5-sink partial-column `changed_cols_mask` validation & ES `OrderedChangelog` mask propagation
//! - P1-9: MongoDB `decode_mongo_docs_to_batch` relaxing non-nullable fields on DLQ & preserving metadata
//! - P1-10: Dialects `extract_first_u64` scaling `Decimal128Array` by `scale()`

#![forbid(unsafe_code)]

#[cfg(feature = "mongodb")]
mod p0_5_p1_3_p1_9_mongodb {
    use std::collections::HashMap;
    use std::io::Cursor;
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array, StringViewArray, TimestampMillisecondArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use deltaring_connector::{
        SidecarControlReq, SidecarControlResp, SidecarFrame, SidecarFrameReader,
        SidecarFrameWriter, TableId, WriteMode, OVERFLOW_JSON_COLUMN,
    };
    use deltaring_connectors::mongodb::{
        decode_mongo_docs_to_batch, infer_mongo_arrow_schema, serve_mongo_sidecar_loop,
        InMemoryMongoBackend, MongoSchemaMode, MONGO_EXT_OID, MONGO_EXT_TYPE_META_KEY,
    };

    #[test]
    fn p0_5_mongodb_iso8601_year_overflow_and_double_sign_isolated_to_dlq() {
        let docs = vec![
            r#"{"_id":"1","ts":{"$date":"100000000000000000-01-01T00:00:00Z"}}"#.to_string(),
            r#"{"_id":"2","ts":{"$date":"-100000000000000000-01-01T00:00:00Z"}}"#.to_string(),
            r#"{"_id":"3","ts":{"$date":"++2026-01-01T00:00:00Z"}}"#.to_string(),
            r#"{"_id":"4","ts":{"$date":"--2026-01-01T00:00:00Z"}}"#.to_string(),
            r#"{"_id":"5","ts":{"$date":"2026-01-01T00:00:00+-5:00"}}"#.to_string(),
            r#"{"_id":"6","ts":{"$date":"2026-01-01T00:00:00Z"}}"#.to_string(),
        ];

        // Inference must not panic on extreme years or double-sign dates.
        let inferred = infer_mongo_arrow_schema(&docs, MongoSchemaMode::default());
        assert!(inferred.column_with_name("_id").is_some());

        // Strict Timestamp schema (no _overflow_json): all 5 malformed dates isolate to 1-bit dlq_mask.
        let strict = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), true),
        ]));
        let qb = decode_mongo_docs_to_batch(&strict, &docs, None, 1).expect("strict decode");
        assert_eq!(qb.num_rows(), 6);
        assert_eq!(qb.dlq_count(), 5, "all 5 overflow/double-sign rows must route to dlq_mask");
        for r in 0..5 {
            assert!(!qb.is_row_valid(r), "row {r} must be dirty");
        }
        assert!(qb.is_row_valid(5), "valid row 5 must stay clean");
        let ts = qb.payload.column(1).as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
        assert_eq!(ts.value(5), 1_767_225_600_000);

        // ControlledFlatten with _overflow_json: overflow/bad dates spill to _overflow_json (never wraparound).
        let with_ov = Arc::new(Schema::new(vec![
            Field::new("_id", DataType::Utf8View, false),
            Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), true),
            Field::new(OVERFLOW_JSON_COLUMN, DataType::Utf8View, true),
        ]));
        let qb_ov = decode_mongo_docs_to_batch(&with_ov, &docs, None, 2).expect("overflow decode");
        assert_eq!(qb_ov.dlq_count(), 0);
        let ts_ov = qb_ov.payload.column(1).as_any().downcast_ref::<TimestampMillisecondArray>().unwrap();
        let ov_col = qb_ov.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..5 {
            assert!(ts_ov.is_null(r), "row {r} must NOT wraparound to a bogus timestamp");
            assert!(!ov_col.is_null(r), "row {r} must spill into _overflow_json");
        }
        assert_eq!(ts_ov.value(5), 1_767_225_600_000);
        assert!(ov_col.is_null(5));
    }

    #[test]
    fn p1_3_mongodb_worker_rejects_overwrite_partition() {
        let mut be = InMemoryMongoBackend::new(MongoSchemaMode::default(), true);
        let coll = TableId::new("shop", "orders");
        let mut req_buf = Vec::new();
        let mut fw = SidecarFrameWriter::new(&mut req_buf);
        let req = SidecarControlReq::BeginEpoch {
            table: coll.clone(),
            txn_label: "ep_ovp".into(),
            epoch_id: 1,
            mode: WriteMode::OverwritePartition("2026-01-01".into()),
        };
        fw.write_control(&serde_json::to_vec(&req).unwrap()).unwrap();
        // Subsequent PrepareEpoch must fail because BeginEpoch did NOT open active_epoch.
        let prep = SidecarControlReq::PrepareEpoch {
            table: coll,
            txn_label: "ep_ovp".into(),
            epoch_id: 1,
        };
        fw.write_control(&serde_json::to_vec(&prep).unwrap()).unwrap();

        let mut resp_buf = Vec::new();
        serve_mongo_sidecar_loop(&mut be, Cursor::new(req_buf), &mut resp_buf).unwrap();

        let mut fr = SidecarFrameReader::new(Cursor::new(resp_buf));
        let SidecarFrame::Control(b0) = fr.read_frame().unwrap().unwrap() else { panic!("ctrl0") };
        let r0: SidecarControlResp = serde_json::from_slice(&b0).unwrap();
        match r0 {
            SidecarControlResp::Error { message } => {
                assert!(message.contains("OverwritePartition"), "unexpected error: {message}");
            }
            other => panic!("expected Error on OverwritePartition, got {other:?}"),
        }
        let SidecarFrame::Control(b1) = fr.read_frame().unwrap().unwrap() else { panic!("ctrl1") };
        let r1: SidecarControlResp = serde_json::from_slice(&b1).unwrap();
        assert!(matches!(r1, SidecarControlResp::Error { .. }), "PrepareEpoch must fail since BeginEpoch rejected");
    }

    #[test]
    fn p1_9_mongodb_doc_normalizer_relaxes_non_nullable_on_dlq_and_preserves_metadata() {
        let oid_field = Field::new("owner", DataType::Utf8View, false)
            .with_metadata(HashMap::from([(MONGO_EXT_TYPE_META_KEY.into(), MONGO_EXT_OID.into())]));
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("_id", DataType::Utf8View, false),
                Field::new("amount", DataType::Int64, false),
                oid_field,
                Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), false),
            ],
            HashMap::from([("source".into(), "mongo_test".into())]),
        ));
        let docs = vec![
            r#"{"_id":"1","amount":42,"owner":{"$oid":"507f1f77bcf86cd799439011"},"ts":{"$date":"2026-01-01T00:00:00Z"}}"#.to_string(),
            r#"{not valid json"#.to_string(),
            r#"{"amount":10}"#.to_string(),
            r#"{"_id":"4"}"#.to_string(), // delete stub omitting non-nullable fields
            r#"{"_id":"5","amount":"bad_int","owner":{"$oid":"507f1f77bcf86cd799439022"},"ts":{"$date":"bad"}}"#.to_string(),
        ];

        let qb = decode_mongo_docs_to_batch(&schema, &docs, None, 7)
            .expect("corrupt/partial rows on non-nullable schema must NOT fail entire batch");
        assert_eq!(qb.num_rows(), 5);
        assert!(qb.is_row_valid(0));
        assert!(!qb.is_row_valid(1), "corrupt JSON isolated to dlq_mask");
        assert!(!qb.is_row_valid(2), "missing _id isolated to dlq_mask");
        assert!(qb.is_row_valid(3), "delete stub with missing non-nullable fields allowed via relaxed schema");
        assert!(!qb.is_row_valid(4), "bad int/ts isolated to dlq_mask");

        let out_sc = qb.payload.schema();
        assert_eq!(out_sc.metadata().get("source").map(String::as_str), Some("mongo_test"));
        assert!(!out_sc.field(0).is_nullable(), "_id has no nulls -> stays non-nullable");
        assert!(out_sc.field(1).is_nullable(), "amount had nulls -> relaxed to nullable");
        assert!(out_sc.field(2).is_nullable(), "owner had nulls -> relaxed to nullable");
        assert_eq!(
            out_sc.field(2).metadata().get(MONGO_EXT_TYPE_META_KEY).map(String::as_str),
            Some(MONGO_EXT_OID),
            "field metadata must be preserved when relaxing nullability"
        );
        assert!(out_sc.field(3).is_nullable(), "ts had nulls -> relaxed to nullable");
        let amounts = qb.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(amounts.value(0), 42);

        // Clean batch with 0 nulls keeps original non-nullable flags intact; 0-row batch succeeds cleanly.
        let clean = decode_mongo_docs_to_batch(&schema, &docs[..1], None, 8).expect("clean batch");
        assert!(!clean.payload.schema().field(1).is_nullable());
        let empty = decode_mongo_docs_to_batch(&schema, &[], None, 9).expect("empty batch");
        assert_eq!(empty.num_rows(), 0);
    }
}

#[cfg(feature = "olap")]
mod p0_6_p1_3_p1_4_clickhouse_and_olap {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;

    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        ChangelogBatch, ConnectorError, SinkWriteOp, SplitEnumerator, TableId, TableSpec,
        TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::clickhouse::{
        ClickHouseClientConfig, ClickHouseEngine, ClickHouseHttpClient, ClickHouseSink,
        ClickHouseSource,
    };
    use deltaring_connectors::olap::{
        BeginTxnResponse, OlapDdlExecutor, OlapDialect, OlapTableSink, StarRocks2PcCommitter,
        StarRocksTransport,
    };
    use deltaring_connectors::LakehouseError;
    use deltaring_core::{DeltaBatch, FrameEnvelope};

    fn respond_mock_ch(expected: usize, responder: impl Fn(&str) -> Vec<u8> + Send + 'static) -> (String, thread::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = thread::spawn(move || {
            let mut qs = Vec::with_capacity(expected);
            for _ in 0..expected {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| {
                    l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                }).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let q = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                let body = responder(&q);
                qs.push(q);
                write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                s.write_all(&body).unwrap();
            }
            qs
        });
        (format!("http://{addr}"), h)
    }

    #[test]
    fn p0_6_clickhouse_query_tsv_preserves_empty_string_pk_row() {
        // 1: empty table "", 2: single empty-string row "\n", 3: two rows "\nalpha\n"
        // 4-5: inspect_table, 6: boundary "" ("\n"), 7: more check ("1\n"), 8: boundary "alpha" ("alpha\n"), 9: more check ("")
        let (ep, srv) = respond_mock_ch(9, |q| {
            if q.starts_with("SELECT 0") {
                Vec::new()
            } else if q.starts_with("SELECT 1_empty") {
                b"\n".to_vec()
            } else if q.starts_with("SELECT 2_rows") {
                b"\nalpha\n".to_vec()
            } else if q.contains("FROM system.tables") {
                b"MergeTree\tCREATE TABLE t\n".to_vec()
            } else if q.contains("FROM system.columns") {
                b"k\tString\t1\t1\n".to_vec()
            } else if q.contains("ORDER BY `k` DESC LIMIT 1") && !q.contains("WHERE `k` > ''") {
                b"\n".to_vec()
            } else if q.starts_with("SELECT 1 FROM") && q.contains("WHERE `k` > ''") {
                b"1\n".to_vec()
            } else if q.contains("ORDER BY `k` DESC LIMIT 1") && q.contains("WHERE `k` > ''") {
                b"alpha\n".to_vec()
            } else {
                Vec::new()
            }
        });

        let mut cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![ep.clone()], "db")).unwrap();
        assert_eq!(cli.query_tsv("SELECT 0").unwrap(), Vec::<Vec<String>>::new());
        assert_eq!(cli.query_tsv("SELECT 1_empty").unwrap(), vec![vec!["".to_string()]]);
        assert_eq!(cli.query_tsv("SELECT 2_rows").unwrap(), vec![vec!["".to_string()], vec!["alpha".to_string()]]);

        let mut src = ClickHouseSource::new(cli, 1);
        let spec = TableSpec::new(
            TableId::new("db", "str_pk"),
            Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8View, false)])),
            vec!["k".into()],
        );
        let (sp1, cur1) = src.next_split(&spec, None, 1).unwrap().expect("empty-string PK split 1 must NOT be skipped");
        assert!(String::from_utf8_lossy(&sp1.payload).contains("''"), "split 1 high_incl must be ''");
        let (sp2, cur2) = src.next_split(&spec, Some(&cur1), 1).unwrap().expect("split 2 after empty-string PK");
        assert!(String::from_utf8_lossy(&sp2.payload).contains("'alpha'"));
        assert!(src.next_split(&spec, Some(&cur2), 1).unwrap().is_none());
        srv.join().unwrap();
    }

    struct DummyTr;
    impl StarRocksTransport for DummyTr {
        fn begin(&mut self, _: &str) -> Result<BeginTxnResponse, LakehouseError> { Ok(BeginTxnResponse::Started { txn_id: 1 }) }
        fn load(&mut self, _: &str, _: i64, b: &RecordBatch) -> Result<u64, LakehouseError> { Ok(b.num_rows() as u64) }
        fn pre_commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn abort(&mut self, _: &str, _: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
    }
    struct DummyDdl(usize);
    impl OlapDdlExecutor for DummyDdl {
        fn execute_ddl(&mut self, _: &str) -> Result<(), LakehouseError> { self.0 += 1; Ok(()) }
    }

    #[test]
    fn p1_3_and_p1_4_clickhouse_and_olap_reject_overwrite_partition_and_validate_masks() {
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![Some("a")])),
            ],
        ).unwrap();

        // ClickHouseSink
        let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec!["http://127.0.0.1:1".into()], "db")).unwrap();
        let mut ch = ClickHouseSink::new(
            cli,
            TableId::new("db", "t"),
            vec!["id".into()],
            ClickHouseEngine::ReplacingMergeTree { version_column: "_v".into(), is_deleted_column: "_d".into() },
        );
        assert!(matches!(
            ch.begin_epoch("ep_ovp", 1, WriteMode::OverwritePartition("p1".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));
        ch.begin_epoch("ep_ok", 2, WriteMode::Upsert).unwrap();
        let bad_len_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 1), rb.clone(), None, None).unwrap(),
        ).with_changed_cols(vec![true]);
        assert!(ch.write_op(SinkWriteOp::OrderedChangelog(&bad_len_cb)).is_err());

        // OlapTableSink
        let mut olap = OlapTableSink::new(
            OlapDialect::StarRocks, "db", "t",
            StarRocks2PcCommitter::new(1, DummyTr), DummyDdl(0),
        );
        assert!(matches!(
            olap.begin_epoch("ep_ovp", 1, WriteMode::OverwritePartition("p1".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));
        assert_eq!(olap.ddl().0, 0, "rejected begin_epoch must not touch DDL");
        olap.begin_epoch("ep_ok", 2, WriteMode::Upsert).unwrap();
        assert!(olap.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true]) }).is_err());
        assert!(olap.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) }).is_err());
        assert_eq!(olap.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, true]) }).unwrap(), 1);

        let partial_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 0, 2, 1), rb.clone(), None, None).unwrap(),
        ).with_changed_cols(vec![true, false]);
        assert!(olap.write_op(SinkWriteOp::OrderedChangelog(&partial_cb)).is_err());
        assert!(olap.write_op(SinkWriteOp::OrderedChangelog(&bad_len_cb)).is_err());
        let full_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 0, 3, 1), rb, None, None).unwrap(),
        ).with_changed_cols(vec![true, true]);
        assert_eq!(olap.write_op(SinkWriteOp::OrderedChangelog(&full_cb)).unwrap(), 1);
    }
}

#[cfg(feature = "cloud_dw")]
mod p0_7_p1_3_p1_4_cloud_dw {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        BigQueryAuthMode, BigQueryLoadFormat, BigQuerySinkConfig, BigQueryWriteStrategy,
        ChangelogBatch, ConnectorError, DropPolicySpec, RedactedString, SinkWriteOp,
        SnowflakeLoadMode, SnowflakeSinkConfig, TableId, TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::bigquery::BigQuerySink;
    use deltaring_connectors::snowflake::sql::try_format_watermark_sql_literal;
    use deltaring_connectors::snowflake::SnowflakeSink;
    use deltaring_core::{DeltaBatch, FrameEnvelope};
    use rand_core::OsRng;
    use rsa::pkcs8::EncodePrivateKey;
    use rsa::RsaPrivateKey;

    #[test]
    fn p0_7_snowflake_date_watermark_validates_days_range_before_civil_from_days() {
        // Extreme i64 values must return Protocol error instead of overflowing civil_from_days.
        for bad in ["9223372036854775807", "-9223372036854775808", "-719163", "2932897"] {
            assert!(
                matches!(try_format_watermark_sql_literal(bad, &DataType::Date32), Err(ConnectorError::Protocol(_))),
                "Date32 must reject out-of-range days '{bad}'"
            );
            assert!(
                matches!(try_format_watermark_sql_literal(bad, &DataType::Date64), Err(ConnectorError::Protocol(_))),
                "Date64 must reject out-of-range days '{bad}'"
            );
        }
        // Valid boundary dates: 0001-01-01, 1970-01-01, 9999-12-31, plus ISO date string fallback.
        assert_eq!(try_format_watermark_sql_literal("-719162", &DataType::Date32).unwrap(), "DATE '0001-01-01'");
        assert_eq!(try_format_watermark_sql_literal("0", &DataType::Date32).unwrap(), "DATE '1970-01-01'");
        assert_eq!(try_format_watermark_sql_literal("2932896", &DataType::Date64).unwrap(), "DATE '9999-12-31'");
        assert_eq!(try_format_watermark_sql_literal("2026-03-15", &DataType::Date32).unwrap(), "DATE '2026-03-15'");
    }

    #[test]
    fn p1_3_and_p1_4_bigquery_and_snowflake_reject_overwrite_partition_and_partial_masks() {
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![Some("ok")])),
            ],
        ).unwrap();
        let mk_cb = |mask: Option<Vec<bool>>| {
            let db = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1), rb.clone(), None, None).unwrap();
            let cb = ChangelogBatch::from_deltaring(db);
            match mask { Some(m) => cb.with_changed_cols(m), None => cb }
        };

        // 1) BigQuerySink
        let bq_cfg = BigQuerySinkConfig {
            project_id: "proj-r12".into(),
            dataset: "ds".into(),
            table_name: Some("orders".into()),
            location: "US".into(),
            auth_mode: BigQueryAuthMode::BearerToken,
            credentials_path: None,
            credentials_json: None,
            bearer_token: Some(RedactedString::new(["ephem", "bq", "tok"].join("_"))),
            load_format: BigQueryLoadFormat::Parquet,
            write_strategy: BigQueryWriteStrategy::LoadJob,
            staging_expiration_secs: 3600,
            drop_column_policy: Default::default(),
            require_exact_once: false,
            endpoint_override: Some("http://127.0.0.1:1".into()),
            connect_timeout_ms: 1000,
            io_timeout_ms: 1000,
            tls: None,
        };
        let mut bq = BigQuerySink::from_config(&bq_cfg, &TableId::new("ds", "orders"), &["id".into()], 1).unwrap();
        assert!(matches!(
            bq.begin_epoch("bq_ovp", 1, WriteMode::OverwritePartition("2026-01-01".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));
        bq.begin_epoch("bq_ok", 2, WriteMode::Upsert).unwrap();
        assert!(bq.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) }).is_err());
        assert!(bq.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true]) }).is_err());
        assert_eq!(bq.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, true]) }).unwrap(), 1);
        assert!(bq.write_op(SinkWriteOp::OrderedChangelog(&mk_cb(Some(vec![true, false])))).is_err());
        assert!(bq.write_op(SinkWriteOp::OrderedChangelog(&mk_cb(Some(vec![true])))).is_err());
        assert_eq!(bq.write_op(SinkWriteOp::OrderedChangelog(&mk_cb(Some(vec![true, true])))).unwrap(), 1);

        // 2) SnowflakeSink
        let key = RsaPrivateKey::new(&mut OsRng, 1024).unwrap();
        let ephem_pem = key.to_pkcs8_pem(rsa::pkcs8::LineEnding::LF).unwrap().to_string();
        let sf_cfg = SnowflakeSinkConfig {
            account: "xy12345.us-east-1.aws".into(),
            user: "svc_r12".into(),
            role: None,
            warehouse: Some("WH".into()),
            database: "DB".into(),
            schema: "PUBLIC".into(),
            table_name: Some("ORDERS".into()),
            private_key_path: None,
            private_key_pem: Some(RedactedString::new(ephem_pem)),
            load_mode: SnowflakeLoadMode::DirectSql,
            external_stage: None,
            s3: None,
            max_sql_rows_per_stmt: 10,
            drop_column_policy: DropPolicySpec::KeepNullable,
            require_exact_once: false,
            endpoint_override: Some("http://127.0.0.1:1".into()),
            connect_timeout_ms: 1000,
            io_timeout_ms: 1000,
            tls: None,
        };
        let mut sf = SnowflakeSink::from_config(&sf_cfg, &TableId::new("PUBLIC", "ORDERS"), &["id".into()], 1).unwrap();
        assert!(matches!(
            sf.begin_epoch("sf_ovp", 1, WriteMode::OverwritePartition("2026-01-01".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));
        sf.begin_epoch("sf_ok", 2, WriteMode::Upsert).unwrap();
        assert!(sf.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) }).is_err());
        assert!(sf.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true]) }).is_err());
        assert_eq!(sf.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, true]) }).unwrap(), 1);
        assert!(sf.write_op(SinkWriteOp::OrderedChangelog(&mk_cb(Some(vec![true, false])))).is_err());
        assert!(sf.write_op(SinkWriteOp::OrderedChangelog(&mk_cb(Some(vec![true])))).is_err());
        assert_eq!(sf.write_op(SinkWriteOp::OrderedChangelog(&mk_cb(Some(vec![true, true])))).unwrap(), 1);
    }
}

#[cfg(feature = "dialects")]
mod p0_8_p1_3_p1_10_dialects {
    use std::sync::Arc;

    use arrow_array::{Decimal128Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        AdbcPortConfig, ConnectorError, NamespaceFilter, OpaqueCursor, RdbmsDialect, SplitEnumerator,
        TableId, TableSpec, TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::dialects::{
        AdbcDialectExecutor, AdbcDialectSink, AdbcDialectSource, OracleDialect, SqlServerDialect,
    };

    struct MockRvExec {
        rv_upper: i64,
        rv_queries: usize,
        seen_params: Vec<(i64, i64)>,
        lookahead_rows: Vec<i64>,
    }

    impl AdbcDialectExecutor for MockRvExec {
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
        fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn query_batches(&mut self, sql: &str, params: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> {
            if sql.contains("MIN_ACTIVE_ROWVERSION") {
                self.rv_queries += 1;
                let sc = Arc::new(Schema::new(vec![Field::new("safe_rv", DataType::Int64, false)]));
                return Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![self.rv_upper]))]).unwrap()]);
            }
            if let Some(p) = params {
                let lo = p.column_by_name("rv_low").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                let hi = p.column_by_name("rv_high").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                self.seen_params.push((lo, hi));
            }
            let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let rows = std::mem::take(&mut self.lookahead_rows);
            if rows.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(rows))]).unwrap()])
            }
        }
        fn execute_sql(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
        fn bulk_load_stage(&mut self, _: &str, _: &RecordBatch) -> Result<u64, ConnectorError> { Ok(0) }
        fn begin_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn commit_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn rollback_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
    }

    #[test]
    fn p0_8_mssql_next_split_pins_persisted_last_rowversion_on_restart() {
        let spec = TableSpec::new(
            TableId::new("dbo", "orders"),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec!["id".into()],
        );
        let cfg = AdbcPortConfig { pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4, pk_columns: vec!["id".into()] };

        // Split 1: resolves safe_rv = 499, returns 2 lookahead rows (has_more = true) -> persists last_rowversion=499
        let mut src1 = AdbcDialectSource::new(
            SqlServerDialect::new().with_rowversion_column("rv"),
            MockRvExec { rv_upper: 499, rv_queries: 0, seen_params: Vec::new(), lookahead_rows: vec![100, 101] },
            cfg.clone(),
        ).unwrap().with_rowversion_cursor(100);
        let (_sp1, cur1) = src1.next_split(&spec, None, 100).unwrap().unwrap();
        assert_eq!(src1.last_rowversion(), Some(499));
        assert_eq!(src1.executor().rv_queries, 1);
        assert_eq!(src1.executor().seen_params, vec![(100, 499)]);

        // Restart: new source where DB MIN_ACTIVE_ROWVERSION()-1 has moved to 600.
        // Resuming from cur1 MUST pin rv_high=499 and NOT re-query MIN_ACTIVE_ROWVERSION!
        let mut src2 = AdbcDialectSource::new(
            SqlServerDialect::new().with_rowversion_column("rv"),
            MockRvExec { rv_upper: 600, rv_queries: 0, seen_params: Vec::new(), lookahead_rows: vec![200] },
            cfg.clone(),
        ).unwrap().with_rowversion_cursor(100);
        let (_sp2, _cur2) = src2.next_split(&spec, Some(&cur1), 100).unwrap().unwrap();
        assert_eq!(src2.executor().rv_queries, 0, "must NOT re-query MIN_ACTIVE_ROWVERSION on resumed cursor");
        assert_eq!(src2.executor().seen_params, vec![(100, 499)], "must bind persisted rv_high=499");
        assert_eq!(src2.last_rowversion(), Some(499));
        assert_eq!(
            src2.rowversion_opaque_cursor(),
            Some(OpaqueCursor::opaque_token(b"mssql_rv:499".to_vec()))
        );

        // Restart without explicit with_rowversion_cursor MUST restore persisted rowversion_low=100 & rv_high=499.
        let mut src3 = AdbcDialectSource::new(
            SqlServerDialect::new().with_rowversion_column("rv"),
            MockRvExec { rv_upper: 900, rv_queries: 0, seen_params: Vec::new(), lookahead_rows: vec![] },
            cfg.clone(),
        ).unwrap();
        let _ = src3.next_split(&spec, Some(&cur1), 100).unwrap().unwrap();
        assert_eq!(src3.executor().rv_queries, 0);
        assert_eq!(src3.executor().seen_params, vec![(100, 499)]);

        // Backward-compatible legacy cursor JSON (lacking `rowversion_low`) defaults rv_low to 0 while pinning rv_high=499.
        let mut legacy_val: serde_json::Value = serde_json::from_slice(&cur1.0).unwrap();
        legacy_val.as_object_mut().unwrap().remove("rowversion_low");
        let legacy_cur = deltaring_connector::SplitCursor(serde_json::to_vec(&legacy_val).unwrap());
        let mut src4 = AdbcDialectSource::new(
            SqlServerDialect::new().with_rowversion_column("rv"),
            MockRvExec { rv_upper: 900, rv_queries: 0, seen_params: Vec::new(), lookahead_rows: vec![] },
            cfg,
        ).unwrap();
        let _ = src4.next_split(&spec, Some(&legacy_cur), 100).unwrap().unwrap();
        assert_eq!(src4.executor().rv_queries, 0);
        assert_eq!(src4.executor().seen_params, vec![(0, 499)]);
    }

    #[derive(Default)]
    struct TxTrackExec {
        in_tx: bool,
        begins: usize,
        rollbacks: usize,
    }
    impl AdbcDialectExecutor for TxTrackExec {
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
        fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn query_batches(&mut self, _: &str, _: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> { Ok(Vec::new()) }
        fn execute_sql(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
        fn bulk_load_stage(&mut self, _: &str, b: &RecordBatch) -> Result<u64, ConnectorError> { Ok(b.num_rows() as u64) }
        fn begin_tx(&mut self) -> Result<(), ConnectorError> { self.in_tx = true; self.begins += 1; Ok(()) }
        fn commit_tx(&mut self) -> Result<(), ConnectorError> { self.in_tx = false; Ok(()) }
        fn rollback_tx(&mut self) -> Result<(), ConnectorError> { self.in_tx = false; self.rollbacks += 1; Ok(()) }
    }

    #[test]
    fn p1_3_dialects_sink_rejects_overwrite_partition_and_bad_ident_without_dangling_tx() {
        let mut exec = TxTrackExec::default();
        let mut sink = AdbcDialectSink::new(SqlServerDialect::new(), &mut exec, TableId::new("dbo", "t"), vec!["id".into()]);
        assert!(matches!(
            sink.begin_epoch("ep_ovp", 1, WriteMode::OverwritePartition("2026-01-01".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));
        drop(sink);
        assert_eq!(exec.begins, 0, "OverwritePartition rejection must not begin_tx");
        assert!(!exec.in_tx);

        // Unsafe table identifier on OverwriteTable must fail BEFORE begin_tx() (zero dangling tx).
        let mut exec2 = TxTrackExec::default();
        let mut bad_sink = AdbcDialectSink::new(
            SqlServerDialect::new(), &mut exec2, TableId::new("dbo", "bad;DROP"), vec!["id".into()],
        );
        assert!(matches!(
            bad_sink.begin_epoch("ep_bad", 2, WriteMode::OverwriteTable),
            Err(ConnectorError::InvalidInput(_))
        ));
        drop(bad_sink);
        assert_eq!(exec2.begins, 0, "bad quote_ident must reject before begin_tx()");
        assert!(!exec2.in_tx);
    }

    struct ScnDecimalExec {
        val: i128,
        precision: u8,
        scale: i8,
    }
    impl AdbcDialectExecutor for ScnDecimalExec {
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
        fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn query_batches(&mut self, _: &str, _: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> {
            let arr = Decimal128Array::from(vec![self.val])
                .with_precision_and_scale(self.precision, self.scale)
                .unwrap();
            let sc = Arc::new(Schema::new(vec![Field::new("CURRENT_SCN", DataType::Decimal128(self.precision, self.scale), false)]));
            Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(arr)]).unwrap()])
        }
        fn execute_sql(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
        fn bulk_load_stage(&mut self, _: &str, _: &RecordBatch) -> Result<u64, ConnectorError> { Ok(0) }
        fn begin_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn commit_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn rollback_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
    }

    #[test]
    fn p1_10_extract_first_u64_scales_decimal128_oracle_scn() {
        // Positive scale (e.g. Oracle NUMBER returned as Decimal128(38, 2)): divide by 10^2
        let mut e_pos2 = ScnDecimalExec { val: 123_456_700, precision: 38, scale: 2 };
        assert_eq!(OracleDialect::resolve_snapshot_scn(&mut e_pos2).unwrap(), 1_234_567);

        // Positive scale where raw unscaled i128 exceeds u64::MAX, but scaled value fits u64!
        let mut e_big = ScnDecimalExec { val: 123_456_789_000_000_000_000i128, precision: 38, scale: 10 };
        assert_eq!(OracleDialect::resolve_snapshot_scn(&mut e_big).unwrap(), 12_345_678_900);

        // Scale 0
        let mut e_zero = ScnDecimalExec { val: 9_876_543_210, precision: 38, scale: 0 };
        assert_eq!(OracleDialect::resolve_snapshot_scn(&mut e_zero).unwrap(), 9_876_543_210);

        // Negative scale: multiply by 10^|scale|
        let mut e_neg = ScnDecimalExec { val: 500, precision: 38, scale: -2 };
        assert_eq!(OracleDialect::resolve_snapshot_scn(&mut e_neg).unwrap(), 50_000);

        // Overflow on negative scale returns Protocol error cleanly (no panic)
        let mut e_ovf = ScnDecimalExec { val: 1_000, precision: 38, scale: -25 };
        assert!(matches!(OracleDialect::resolve_snapshot_scn(&mut e_ovf), Err(ConnectorError::Protocol(_))));
    }
}

#[cfg(feature = "lakehouse")]
mod p1_1_p1_2_p1_3_p1_4_lakehouse {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        ConnectorError, SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader, TableId,
        TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::lakehouse::iceberg_backend::{
        load_latest_metadata_from_backend, SyncIcebergTransactionalSink, SyncIcebergV2Committer,
    };
    use deltaring_connectors::lakehouse::iceberg_backend_source::SyncIcebergV2Source;
    use deltaring_connectors::lakehouse::iceberg_delete::IcebergEqualityCommitRequest;
    use deltaring_connectors::lakehouse::iceberg_model::{
        IcebergField, IcebergPartitionSpec, IcebergSchema, IcebergSnapshot,
        IcebergSnapshotLogEntry, TableMetadataV2,
    };
    use deltaring_connectors::lakehouse::iceberg_rest::{
        IcebergRestClient, IcebergRestClientConfig, IcebergRestSink,
    };
    use deltaring_connectors::lakehouse::{LocalFsBackend, SyncObjectBackend};
    use serde_json::{json, Value};

    struct TmpDir(PathBuf);
    impl TmpDir {
        fn new(tag: &str) -> Self {
            let p = std::env::temp_dir().join(format!(
                "deltaring_r12_{tag}_{}_{}",
                std::process::id(),
                SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
            ));
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
    }

    #[test]
    fn p1_1_iceberg_incremental_between_rejects_non_append_snapshots() {
        let dir = TmpDir::new("p1_1_inc_op");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let tid = TableId::new("default", "inc_tbl");
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "inc_tbl", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], committer);
        let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mk_b = |ids: Vec<i64>| RecordBatch::try_new(Arc::clone(&sc), vec![Arc::new(Int64Array::from(ids))]).unwrap();

        // Snap 1: append [1, 2]
        sink.set_commit_timestamp_ms(1_700_000_001_000);
        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&mk_b(vec![1, 2]))).unwrap();
        let t1 = sink.prepare_epoch("e1", 1).unwrap();
        sink.commit_epoch(&t1).unwrap();
        let snap1 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

        // Snap 2: append [3]
        sink.set_commit_timestamp_ms(1_700_000_002_000);
        sink.begin_epoch("e2", 2, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&mk_b(vec![3]))).unwrap();
        let t2 = sink.prepare_epoch("e2", 2).unwrap();
        sink.commit_epoch(&t2).unwrap();
        let snap2 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

        // Pure append incremental_between(Some(snap1), snap2) MUST succeed and return [3].
        let mut src_ok = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone())
            .unwrap()
            .incremental_between(Some(snap1), snap2);
        let spec_ok = src_ok.table_spec(&tid).unwrap();
        let (sp, _) = src_ok.next_split(&spec_ok, None, 100).unwrap().unwrap();
        let rows: Vec<i64> = src_ok.read_split(&spec_ok, &sp).unwrap()
            .flat_map(|r| r.unwrap().payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec())
            .collect();
        assert_eq!(rows, vec![3]);

        // Snap 3: 0-row OverwriteTable (TRUNCATE -> operation="overwrite", empty manifest list)
        sink.set_commit_timestamp_ms(1_700_000_003_000);
        sink.begin_epoch("e3", 3, WriteMode::OverwriteTable).unwrap();
        let t3 = sink.prepare_epoch("e3", 3).unwrap();
        sink.commit_epoch(&t3).unwrap();
        let snap3 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

        let mut src_trunc = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone())
            .unwrap()
            .incremental_between(Some(snap2), snap3);
        let spec3 = src_trunc.table_spec(&tid).unwrap();
        assert!(src_trunc.next_split(&spec3, None, 100).is_err(), "0-row overwrite TRUNCATE must fail incremental scan");

        // Snap 4: non-empty OverwriteTable (operation="overwrite")
        sink.set_commit_timestamp_ms(1_700_000_004_000);
        sink.begin_epoch("e4", 4, WriteMode::OverwriteTable).unwrap();
        sink.write_op(SinkWriteOp::Append(&mk_b(vec![10]))).unwrap();
        let t4 = sink.prepare_epoch("e4", 4).unwrap();
        sink.commit_epoch(&t4).unwrap();
        let snap4 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

        let mut src_ow = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone())
            .unwrap()
            .incremental_between(Some(snap3), snap4);
        let spec4 = src_ow.table_spec(&tid).unwrap();
        assert!(src_ow.next_split(&spec4, None, 100).is_err(), "non-empty overwrite must fail incremental scan");

        // Snap 5 (append) -> Snap 6 (synthesized "replace" compaction) -> Snap 7 (synthesized metadata "delete")
        let (v, mut meta, _) = load_latest_metadata_from_backend(be.as_ref()).unwrap().unwrap();
        let ml = meta.snapshots.last().unwrap().manifest_list.clone();
        let sid = meta.current_schema_id;
        let snap6 = snap4 + 10;
        let snap7 = snap4 + 20;
        meta.snapshots.push(IcebergSnapshot {
            snapshot_id: snap6, parent_snapshot_id: Some(snap4), sequence_number: meta.last_sequence_number + 1,
            timestamp_ms: 1_700_000_005_000, manifest_list: ml.clone(), schema_id: sid,
            summary: BTreeMap::from([("operation".into(), "replace".into())]),
        });
        meta.snapshots.push(IcebergSnapshot {
            snapshot_id: snap7, parent_snapshot_id: Some(snap6), sequence_number: meta.last_sequence_number + 2,
            timestamp_ms: 1_700_000_006_000, manifest_list: ml, schema_id: sid,
            summary: BTreeMap::from([("operation".into(), "delete".into())]),
        });
        meta.current_snapshot_id = Some(snap7);
        meta.last_sequence_number += 2;
        meta.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: 1_700_000_005_000, snapshot_id: snap6 });
        meta.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: 1_700_000_006_000, snapshot_id: snap7 });
        let nv = v + 1;
        be.put(&format!("metadata/v{nv}.metadata.json"), &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        be.put("metadata/version-hint.text", format!("{nv}\n").as_bytes()).unwrap();

        let mut src_rep = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone()).unwrap().incremental_between(Some(snap4), snap6);
        let sp6 = src_rep.table_spec(&tid).unwrap();
        assert!(src_rep.next_split(&sp6, None, 100).is_err(), "'replace' compaction snapshot must fail incremental scan");

        let mut src_del = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone()).unwrap().incremental_between(Some(snap6), snap7);
        let sp7 = src_del.table_spec(&tid).unwrap();
        assert!(src_del.next_split(&sp7, None, 100).is_err(), "metadata 'delete' snapshot must fail incremental scan");
    }

    #[test]
    fn p1_2_iceberg_backend_append_and_equality_preserve_active_columns_and_order() {
        let dir = TmpDir::new("p1_2_backend");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let mut w = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "keep_tbl", Vec::new()).unwrap();

        // Active schema: [id(req), qty(opt), obsolete(req!), region(opt)]
        let s0 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("qty", DataType::Int64, true),
            Field::new("obsolete", DataType::Utf8View, false),
            Field::new("region", DataType::Utf8View, true),
        ]));
        w.ensure_schema(&s0, 1_700_000_000_000).unwrap();

        let b1 = RecordBatch::try_new(
            Arc::clone(&s0),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![Some(10)])),
                Arc::new(StringViewArray::from(vec!["keep_me"])),
                Arc::new(StringViewArray::from(vec![Some("US")])),
            ],
        ).unwrap();
        w.commit_append_batches(1, 1_700_000_001_000, &[b1]).unwrap();

        // Append omitting `obsolete` (was required!) and `region`, and adding `new_col`
        let s_part = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("qty", DataType::Int64, true),
            Field::new("new_col", DataType::Utf8View, true),
        ]));
        let b2 = RecordBatch::try_new(
            Arc::clone(&s_part),
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(Int64Array::from(vec![Some(20)])),
                Arc::new(StringViewArray::from(vec![Some("hello")])),
            ],
        ).unwrap();
        w.commit_append_batches(2, 1_700_000_002_000, &[b2]).unwrap();

        let meta = w.current_metadata().unwrap();
        let active = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id).unwrap();
        let names: Vec<&str> = active.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["id", "qty", "obsolete", "region", "new_col"], "must preserve original order + append new col");
        assert!(!active.fields[2].required, "absent required field `obsolete` must be widened to optional");
        assert_eq!(active.fields[4].id, 5);

        // Equality upsert omitting `obsolete` & `region` must STILL preserve all 5 columns in original order!
        let b3 = RecordBatch::try_new(
            s_part,
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(Int64Array::from(vec![Some(99)])),
                Arc::new(StringViewArray::from(vec![Some("updated")])),
            ],
        ).unwrap();
        w.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 3, committed_at_ms: 1_700_000_003_000,
            upsert_batches: &[b3], delete_key_batches: &[], equality_columns: &["id".into()],
        }).unwrap();
        let meta3 = w.current_metadata().unwrap();
        let active3 = meta3.schemas.iter().find(|s| s.schema_id == meta3.current_schema_id).unwrap();
        let names3: Vec<&str> = active3.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names3, vec!["id", "qty", "obsolete", "region", "new_col"]);

        // Read back full table: historical row 1 STILL preserves `obsolete = "keep_me"`!
        let tid = TableId::new("default", "keep_tbl");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cur = None;
        let mut obs_by_id = BTreeMap::new();
        while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
            for item in src.read_split(&spec, &sp).unwrap() {
                let rb = item.unwrap().payload;
                let ids = rb.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                let obs = rb.column_by_name("obsolete").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..rb.num_rows() {
                    obs_by_id.insert(ids.value(r), (!obs.is_null(r)).then(|| obs.value(r).to_string()));
                }
            }
            cur = Some(nc);
        }
        assert_eq!(obs_by_id.get(&1), Some(&Some("keep_me".into())));
        assert_eq!(obs_by_id.get(&2), Some(&None));
    }

    #[test]
    fn p1_2_iceberg_rest_attempt0_and_409_retry_preserve_column_order_and_widen_absent_required() {
        let dir = TmpDir::new("p1_2_rest");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let loc = be.root_uri().to_string();

        let initial_meta = TableMetadataV2 {
            format_version: 2,
            table_uuid: "11111111-1111-4111-8111-111111111111".into(),
            location: loc.clone(),
            last_sequence_number: 0,
            last_updated_ms: 1_700_000_000_000,
            last_column_id: 3,
            current_schema_id: 0,
            schemas: vec![IcebergSchema {
                schema_type: "struct".into(),
                schema_id: 0,
                fields: vec![
                    IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                    IcebergField { id: 2, name: "name".into(), required: true, field_type: "string".into() },
                    IcebergField { id: 3, name: "extra".into(), required: false, field_type: "string".into() },
                ],
            }],
            default_spec_id: 0,
            partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
            last_partition_id: 999,
            default_sort_order_id: 0,
            sort_orders: Vec::new(),
            properties: BTreeMap::new(),
            current_snapshot_id: None,
            refs: BTreeMap::new(),
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
            metadata_log: Vec::new(),
        };

        let meta_state = Arc::new(Mutex::new(initial_meta));
        let commit_bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
        let conflict_phase = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();

        let (ms, cb_log, cp, st_bg) = (
            Arc::clone(&meta_state), Arc::clone(&commit_bodies), Arc::clone(&conflict_phase), Arc::clone(&stop),
        );
        let srv = thread::spawn(move || {
            while !st_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut raw = Vec::new();
                        let mut hdr_end = None;
                        let mut buf = [0u8; 4096];
                        while hdr_end.is_none() {
                            let Ok(n) = s.read(&mut buf) else { break };
                            if n == 0 { break; }
                            raw.extend_from_slice(&buf[..n]);
                            hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                        }
                        let Some(end) = hdr_end else { continue };
                        let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                        let mut first = hdr.lines().next().unwrap_or("").split_whitespace();
                        let method = first.next().unwrap_or("");
                        let path = first.next().unwrap_or("");
                        let clen: usize = hdr.lines().find_map(|l| {
                            l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                        }).unwrap_or(0);
                        while raw.len() < end + clen {
                            let Ok(n) = s.read(&mut buf) else { break };
                            if n == 0 { break; }
                            raw.extend_from_slice(&buf[..n]);
                        }
                        let body = &raw[end..end + clen];
                        let (status, resp_json) = if path.ends_with("/v1/config") {
                            (200, json!({"defaults": {}, "overrides": {}}))
                        } else if method == "GET" && path.contains("/tables/t1") {
                            let m = ms.lock().unwrap().clone();
                            (200, json!({"metadata-location": format!("{}/metadata/v1.metadata.json", m.location), "metadata": m}))
                        } else if method == "POST" && path.contains("/tables/t1") {
                            let v: Value = serde_json::from_slice(body).unwrap();
                            cb_log.lock().unwrap().push(v.clone());
                            let phase = cp.fetch_add(1, Ordering::SeqCst);
                            if phase == 0 {
                                // Epoch 1 attempt 0 -> inject 409 with same schema (bump seq only)
                                let mut m = ms.lock().unwrap();
                                m.last_sequence_number += 1;
                                (409, json!({"error": {"code": 409, "message": "conflict same schema"}}))
                            } else if phase == 2 {
                                // Epoch 2 attempt 0 -> inject 409 AND concurrent writer adds req_col(4, required:true) + opt_col(5)
                                let mut m = ms.lock().unwrap();
                                m.last_sequence_number += 1;
                                m.last_column_id = 5;
                                let next_sid = m.schemas.iter().map(|x| x.schema_id).max().unwrap_or(0) + 1;
                                let mut flds = m.schemas.iter().find(|x| x.schema_id == m.current_schema_id).unwrap().fields.clone();
                                flds.push(IcebergField { id: 4, name: "req_col".into(), required: true, field_type: "string".into() });
                                flds.push(IcebergField { id: 5, name: "opt_col".into(), required: false, field_type: "long".into() });
                                m.schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: next_sid, fields: flds });
                                m.current_schema_id = next_sid;
                                (409, json!({"error": {"code": 409, "message": "conflict concurrent ddl"}}))
                            } else {
                                let mut m = ms.lock().unwrap();
                                if let Some(updates) = v.get("updates").and_then(Value::as_array) {
                                    for u in updates {
                                        match u.get("action").and_then(Value::as_str) {
                                            Some("add-schema") => {
                                                let sc: IcebergSchema = serde_json::from_value(u["schema"].clone()).unwrap();
                                                if let Some(lcid) = u.get("last-column-id").and_then(Value::as_i64) {
                                                    m.last_column_id = lcid as i32;
                                                }
                                                m.schemas.push(sc);
                                            }
                                            Some("set-current-schema") => {
                                                m.current_schema_id = u["schema-id"].as_i64().unwrap() as i32;
                                            }
                                            Some("add-snapshot") => {
                                                let sn: IcebergSnapshot = serde_json::from_value(u["snapshot"].clone()).unwrap();
                                                m.last_sequence_number = sn.sequence_number;
                                                m.current_snapshot_id = Some(sn.snapshot_id);
                                                m.snapshots.push(sn);
                                            }
                                            _ => {}
                                        }
                                    }
                                }
                                let out = m.clone();
                                (200, json!({"metadata-location": format!("{}/metadata/v2.metadata.json", out.location), "metadata": out}))
                            }
                        } else {
                            (404, json!({"error": {"code": 404}}))
                        };
                        let resp_bytes = serde_json::to_vec(&resp_json).unwrap();
                        let _ = write!(
                            s,
                            "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            resp_bytes.len()
                        );
                        let _ = s.write_all(&resp_bytes);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(3)),
                    Err(_) => break,
                }
            }
        });

        let client = IcebergRestClient::connect(IcebergRestClientConfig::new(format!("http://{addr}"))).unwrap();
        let mut sink = IcebergRestSink::new(client, Arc::clone(&be), TableId::new("ns", "t1"), Vec::new(), Vec::new());

        // Case 1: 2-col batch [id, name] omitting `extra`, with 409 retry on same schema ->
        // MUST preserve [id, name, extra] in exact order with ZERO spurious `add-schema`!
        let b1 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8View, false),
            ])),
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["a"]))],
        ).unwrap();
        sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
        let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
        sink.commit_epoch(&tok1).unwrap();
        assert_eq!(sink.last_conflict_retries(), 1);
        {
            let m = meta_state.lock().unwrap();
            assert_eq!(m.current_schema_id, 0, "409 same-schema retry must NOT emit spurious column-reordering add-schema");
            let names: Vec<&str> = m.schemas[0].fields.iter().map(|f| f.name.as_str()).collect();
            assert_eq!(names, vec!["id", "name", "extra"]);
            let commits = commit_bodies.lock().unwrap();
            assert!(
                !commits[1]["updates"].as_array().unwrap().iter().any(|u| u["action"] == "add-schema"),
                "retry commit must NOT send add-schema when active fields match"
            );
        }

        // Case 2: Batch [id, name, my_tag] collides on 409 with concurrent DDL adding req_col(4, req=true) + opt_col(5).
        // Retry MUST preserve [id, name, extra, req_col(req=false!), opt_col] in exact order + append my_tag(id=6)!
        let b2 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8View, false),
                Field::new("my_tag", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringViewArray::from(vec!["b"])),
                Arc::new(StringViewArray::from(vec![Some("tag1")])),
            ],
        ).unwrap();
        sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
        let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
        sink.commit_epoch(&tok2).unwrap();
        assert_eq!(sink.last_conflict_retries(), 1);
        {
            let m = meta_state.lock().unwrap();
            let cur = m.schemas.iter().find(|s| s.schema_id == m.current_schema_id).unwrap();
            let names: Vec<&str> = cur.fields.iter().map(|f| f.name.as_str()).collect();
            assert_eq!(names, vec!["id", "name", "extra", "req_col", "opt_col", "my_tag"]);
            assert!(!cur.fields[3].required, "absent concurrent required field `req_col` must be widened to optional");
            assert_eq!(cur.fields[5].id, 6, "my_tag must receive fresh field_id=6 above concurrent last_column_id=5");
        }

        stop.store(true, Ordering::Relaxed);
        srv.join().unwrap();
    }

    #[test]
    fn p1_3_and_p1_4_iceberg_backend_sink_rejects_overwrite_partition_and_partial_mask() {
        let dir = TmpDir::new("p1_3_4_iceberg_sink");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let committer = SyncIcebergV2Committer::open_or_create(be, "mask_tbl", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(
            TableId::new("default", "mask_tbl"),
            vec!["id".into()],
            committer,
        );
        assert!(matches!(
            sink.begin_epoch("ep_ovp", 1, WriteMode::OverwritePartition("2026-01-01".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));

        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Int64, true),
            ])),
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Int64Array::from(vec![Some(10)]))],
        ).unwrap();
        sink.begin_epoch("ep_ok", 2, WriteMode::Upsert).unwrap();
        assert!(sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) }).is_err());
        assert!(sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true]) }).is_err());
        assert_eq!(sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, true]) }).unwrap(), 1);
    }
}

#[cfg(feature = "search")]
mod p1_3_p1_4_search {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray, UInt8Array};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        ChangelogBatch, ConnectorError, RowKind, SearchAuthMode, SearchSinkConfig, SinkWriteOp,
        TableId, TransactionalTableSink, WriteMode, ORDERED_OP_COLUMN,
    };
    use deltaring_connectors::search::ElasticsearchSink;
    use deltaring_core::{DeltaBatch, FrameEnvelope};
    use serde_json::{json, Value};

    fn make_es_cfg(endpoint: String) -> SearchSinkConfig {
        SearchSinkConfig {
            endpoints: vec![endpoint],
            index: Some("orders".into()),
            auth_mode: SearchAuthMode::None,
            user: None,
            password: None,
            api_key: None,
            token: None,
            sigv4_service: "es".into(),
            sigv4_region: "us-east-1".into(),
            aws_access_key_id: None,
            aws_secret_access_key: None,
            aws_session_token: None,
            id_columns: vec!["id".into()],
            id_delimiter: "_".into(),
            partial_update: false,
            refresh: "wait_for".into(),
            max_bulk_docs: 100,
            max_bulk_bytes: 1024 * 1024,
            parallel_workers: 1,
            drop_column_policy: Default::default(),
            require_exact_once: false,
            connect_timeout_ms: 2_000,
            io_timeout_ms: 5_000,
            tls: None,
        }
    }

    #[test]
    fn p1_3_and_p1_4_search_rejects_overwrite_partition_and_propagates_ordered_changelog_mask() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let cap_bg = Arc::clone(&captured);
        let srv = thread::spawn(move || {
            for _ in 0..2 {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| {
                    l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())
                }).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let body = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                cap_bg.lock().unwrap().push(body);
                let resp = serde_json::to_vec(&json!({"errors": false, "items": []})).unwrap();
                write!(s, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", resp.len()).unwrap();
                s.write_all(&resp).unwrap();
            }
        });

        let mut sink = ElasticsearchSink::from_config(
            &make_es_cfg(format!("http://{addr}")),
            &TableId::new("default", "orders"),
            &["id".into()],
            1,
        ).unwrap();

        // P1-3: OverwritePartition rejected with PreflightRejected
        assert!(matches!(
            sink.begin_epoch("es_ovp", 1, WriteMode::OverwritePartition("2026-01-01".into())),
            Err(ConnectorError::PreflightRejected(_))
        ));

        // P1-4: OrderedChangelog without __op -> wrong mask length rejected; partial mask omits unchanged `name`!
        let sc = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
            Field::new("amount", DataType::Float64, true),
        ]));
        let rb = RecordBatch::try_new(
            sc,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![None::<&str>])),
                Arc::new(Float64Array::from(vec![Some(99.5)])),
            ],
        ).unwrap();
        let bad_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 1), rb.clone(), None, None).unwrap(),
        ).with_changed_cols(vec![true, false]);
        sink.begin_epoch("es_ord_1", 2, WriteMode::Upsert).unwrap();
        assert!(sink.write_op(SinkWriteOp::OrderedChangelog(&bad_cb)).is_err(), "mismatched mask len must fail");

        let partial_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 0, 2, 1), rb, None, None).unwrap(),
        )
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateAfter as u8]))
        .with_changed_cols(vec![false, false, true]);
        assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&partial_cb)).unwrap(), 1);
        let tok1 = sink.prepare_epoch("es_ord_1", 2).unwrap();
        sink.commit_epoch(&tok1).unwrap();

        // P1-4 with __op column present: mask aligns cleanly after __op is stripped!
        let sc_op = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
            Field::new("name", DataType::Utf8View, true),
            Field::new("amount", DataType::Float64, true),
        ]));
        let rb_op = RecordBatch::try_new(
            sc_op,
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(UInt8Array::from(vec![0])),
                Arc::new(StringViewArray::from(vec![None::<&str>])),
                Arc::new(Float64Array::from(vec![Some(77.0)])),
            ],
        ).unwrap();
        let partial_op_cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 3, 0, 1, 1), rb_op, None, None).unwrap(),
        ).with_changed_cols(vec![true, true, false, true]);
        sink.begin_epoch("es_ord_2", 3, WriteMode::Upsert).unwrap();
        assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&partial_op_cb)).unwrap(), 1);
        let tok2 = sink.prepare_epoch("es_ord_2", 3).unwrap();
        sink.commit_epoch(&tok2).unwrap();

        srv.join().unwrap();
        let bodies = captured.lock().unwrap();
        assert_eq!(bodies.len(), 2);
        for (idx, body) in bodies.iter().enumerate() {
            let lines: Vec<&str> = body.lines().collect();
            assert_eq!(lines.len(), 2, "expected action + doc line in bulk body {idx}: {body}");
            let act: Value = serde_json::from_str(lines[0]).unwrap();
            let doc: Value = serde_json::from_str(lines[1]).unwrap();
            assert!(act.get("update").is_some(), "partial mask must use ES update action: {act}");
            assert_eq!(doc["doc_as_upsert"], json!(true));
            assert!(doc["doc"].get("name").is_none(), "unchanged column `name` must NOT be overwritten with null: {doc}");
            assert!(doc["doc"].get("amount").is_some());
        }
    }
}
