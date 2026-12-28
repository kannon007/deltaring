//! Round-5 Unit `U7` regression suite covering `#219` #1–#10 (ClickHouse, OLAP, BigQuery, Snowflake).

#![cfg(all(feature = "olap", feature = "cloud_dw", feature = "lakehouse", feature = "formats"))]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use arrow_array::{
    Array, Decimal256Array, FixedSizeBinaryArray, Int64Array, RecordBatch, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64NanosecondArray, TimestampNanosecondArray,
    UInt64Array,
};
use arrow_buffer::{i256, Buffer};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use deltaring_connector::{
    with_logical_type, BigQueryAuthMode, BigQueryLoadFormat, BigQuerySinkConfig,
    BigQueryWriteStrategy, ColumnEvolution, LogicalType, RedactedString, SinkSchemaAdmin,
    SinkWriteOp, SplitReader, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink,
    WriteMode,
};
use deltaring_connectors::bigquery::{arrow_type_to_bq_type, BigQueryClient, BigQuerySink};
use deltaring_connectors::clickhouse::{
    arrow_type_to_clickhouse_sql, clickhouse_type_to_arrow, ClickHouseClientConfig,
    ClickHouseHttpClient, ClickHouseSource,
};
use deltaring_connectors::olap::olap_ddl::render_olap_alter_table_sql_with_keys;
use deltaring_connectors::olap::{
    BeginTxnResponse, HttpStarRocksConfig, HttpStarRocksTransport, LakehouseError,
    NoopOlapDdlExecutor, OlapDdlExecutor, OlapDialect, OlapTableSink, StarRocks2PcCommitter,
    StarRocksTransport,
};
use deltaring_connectors::snowflake::sql::format_arrow_sql_literal;
use deltaring_connectors::snowflake::{
    decode_sf_rows_to_delta_batch, snowflake_type_to_arrow_field,
};
use serde_json::Value;

fn read_http_req(s: &mut TcpStream) -> (String, Vec<(String, String)>, Vec<u8>) {
    let mut raw = Vec::new();
    let mut buf = [0u8; 8192];
    let hdr_end = loop {
        let n = s.read(&mut buf).unwrap();
        assert!(n > 0, "unexpected EOF reading HTTP headers");
        raw.extend_from_slice(&buf[..n]);
        if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break p + 4;
        }
    };
    let hdr_text = String::from_utf8_lossy(&raw[..hdr_end]).into_owned();
    let mut lines = hdr_text.lines();
    let req_line = lines.next().unwrap_or("").to_string();
    let mut headers = Vec::new();
    let mut clen = 0usize;
    let mut expect_100 = false;
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            let kl = k.trim().to_ascii_lowercase();
            let vt = v.trim().to_string();
            if kl == "content-length" { clen = vt.parse().unwrap_or(0); }
            if kl == "expect" && vt.eq_ignore_ascii_case("100-continue") { expect_100 = true; }
            headers.push((kl, vt));
        }
    }
    if expect_100 {
        let _ = s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = s.flush();
    }
    while raw.len() < hdr_end + clen {
        let n = s.read(&mut buf).unwrap();
        if n == 0 { break; }
        raw.extend_from_slice(&buf[..n]);
    }
    (req_line, headers, raw[hdr_end..raw.len().min(hdr_end + clen)].to_vec())
}

fn write_http_resp(s: &mut TcpStream, status: u16, reason: &str, body: &[u8]) {
    write!(
        s,
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .unwrap();
    s.write_all(body).unwrap();
}

#[test]
fn clickhouse_decimal256_reflection_and_validation() {
    assert_eq!(clickhouse_type_to_arrow("Decimal(38, 10)").unwrap(), (DataType::Decimal128(38, 10), false));
    assert_eq!(clickhouse_type_to_arrow("Decimal(76, 10)").unwrap(), (DataType::Decimal256(76, 10), false));
    assert_eq!(clickhouse_type_to_arrow("Nullable(Decimal(76, 40))").unwrap(), (DataType::Decimal256(76, 40), true));
    assert_eq!(clickhouse_type_to_arrow("Decimal256(8)").unwrap(), (DataType::Decimal256(76, 8), false));
    assert_eq!(clickhouse_type_to_arrow("LowCardinality(Decimal256(0))").unwrap(), (DataType::Decimal256(76, 0), false));
    assert_eq!(arrow_type_to_clickhouse_sql(&DataType::Decimal256(76, 10), false).unwrap(), "Decimal(76, 10)");
    assert_eq!(arrow_type_to_clickhouse_sql(&DataType::Decimal256(50, 5), true).unwrap(), "Nullable(Decimal(50, 5))");
    for bad in ["Decimal(10, 20)", "Decimal(77, 0)", "Decimal(0, 0)", "Decimal(10, -1)", "Decimal(76)", "Decimal256(77)", "Decimal32(10)", "Decimal64(19)", "Decimal128(39)"] {
        assert!(clickhouse_type_to_arrow(bad).is_err(), "expected error for {bad}");
    }
}

#[test]
fn clickhouse_and_olap_scrub_and_truncate_large_http_errors() {
    let pw = ["u7", "ch", "ephem", "secret"].join("_");
    let user = "ch_admin";
    let basic_tok = B64.encode(format!("{user}:{pw}").as_bytes());
    let big_body = format!("echo pw={pw} auth={basic_tok} {}", "x".repeat(1024 * 1024));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let body_srv = big_body.clone();
    let h = thread::spawn(move || {
        for _ in 0..4 {
            let (mut s, _) = listener.accept().unwrap();
            let _ = read_http_req(&mut s);
            write_http_resp(&mut s, 500, "Internal Server Error", body_srv.as_bytes());
        }
    });

    let mut cfg = ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db");
    cfg.user = user.into();
    cfg.password = pw.clone();
    let mut cli = ClickHouseHttpClient::new(cfg).unwrap();

    let e1 = cli.execute("SELECT 1").unwrap_err().to_string();
    let e2 = cli.query_arrow_stream_iter("SELECT 1").err().unwrap().to_string();
    for e in [&e1, &e2] {
        assert!(!e.contains(&pw), "ClickHouse error leaked raw pw: {e}");
        assert!(!e.contains(&basic_tok), "ClickHouse error leaked basic token: {e}");
        assert!(e.len() < 600, "ClickHouse error not truncated: len={}", e.len());
        assert!(e.contains("***REDACTED***"), "expected redaction marker: {e}");
    }

    let sr_cfg = HttpStarRocksConfig::new(format!("http://{addr}"), "db", "t", user, &pw);
    let mut tr = HttpStarRocksTransport::new(sr_cfg).unwrap();
    let e3 = tr.begin("lbl").unwrap_err().to_string();
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    ).unwrap();
    let e4 = tr.load("lbl", 1, &rb).unwrap_err().to_string();
    for e in [&e3, &e4] {
        assert!(!e.contains(&pw), "OLAP error leaked raw pw: {e}");
        assert!(!e.contains(&basic_tok), "OLAP error leaked basic token: {e}");
        assert!(e.len() < 600, "OLAP error not truncated: len={}", e.len());
        assert!(e.contains("***REDACTED***"), "expected redaction marker: {e}");
    }
    h.join().unwrap();
}

#[test]
fn clickhouse_read_rows_by_pks_checks_arity_reorders_and_chunks() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<String>::new()));
    let cap_srv = Arc::clone(&captured);
    let empty_schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8View, false),
    ]));
    let h = thread::spawn(move || {
        // 2 inspect queries + 1 reordered composite query + 2 chunked byte-size queries + 2 chunked row-count queries
        // + 2 inspect queries + 2 single-PK 16_384 row-cap queries
        for _ in 0..11 {
            let (mut s, _) = listener.accept().unwrap();
            let (_, _, body) = read_http_req(&mut s);
            let q = String::from_utf8_lossy(&body).into_owned();
            cap_srv.lock().unwrap().push(q.clone());
            let resp: Vec<u8> = if q.contains("FROM system.tables") {
                b"MergeTree\tCREATE TABLE t\n".to_vec()
            } else if q.contains("FROM system.columns") && q.contains("'single'") {
                b"a\tInt64\t1\t1\n".to_vec()
            } else if q.contains("FROM system.columns") {
                b"a\tInt64\t1\t1\nb\tString\t2\t2\n".to_vec()
            } else {
                let mut ipc = Vec::new();
                let mut w = StreamWriter::try_new(&mut ipc, empty_schema.as_ref()).unwrap();
                w.finish().unwrap();
                ipc
            };
            write_http_resp(&mut s, 200, "OK", &resp);
        }
    });

    let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db")).unwrap();
    let mut src = ClickHouseSource::new(cli, 1);
    let spec = TableSpec::new(
        TableId::new("db", "comp"),
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8View, false),
        ])),
        vec!["a".into(), "b".into()],
    );

    // Extra column rejected
    let extra = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8View, false),
            Field::new("c", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec!["x"])),
            Arc::new(Int64Array::from(vec![9])),
        ],
    ).unwrap();
    assert!(src.read_rows_by_pks(&spec, &extra).is_err());

    // Wrong column name rejected
    let wrong_name = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("z", DataType::Utf8View, false),
        ])),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["x"]))],
    ).unwrap();
    assert!(src.read_rows_by_pks(&spec, &wrong_name).is_err());

    // Reordered composite PK resolved by name -> (a, b) = (42, 'k')
    let reordered = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("b", DataType::Utf8View, false),
            Field::new("a", DataType::Int64, false),
        ])),
        vec![Arc::new(StringViewArray::from(vec!["k"])), Arc::new(Int64Array::from(vec![42]))],
    ).unwrap();
    assert!(src.read_rows_by_pks(&spec, &reordered).unwrap().is_some());

    // Byte-size chunking: 200 rows x ~1 KiB string PK > 128 KiB -> >= 2 queries each <= 128 KiB
    let big_str = "z".repeat(1000);
    let byte_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8View, false),
        ])),
        vec![
            Arc::new(Int64Array::from((0..200i64).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(vec![big_str.as_str(); 200])),
        ],
    ).unwrap();
    assert!(src.read_rows_by_pks(&spec, &byte_batch).unwrap().is_some());

    // Row-count chunking: 16_385 rows -> 2 queries (16_384 + 1)
    let row_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8View, false),
        ])),
        vec![
            Arc::new(Int64Array::from((0..16_385i64).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(vec!["v"; 16_385])),
        ],
    ).unwrap();
    assert!(src.read_rows_by_pks(&spec, &row_batch).unwrap().is_some());

    // Single-PK 16_385 rows stays < 128 KiB and specifically hits the 16_384-row cap (16_384 + 1)
    let single_spec = TableSpec::new(
        TableId::new("db", "single"),
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)])),
        vec!["a".into()],
    );
    let single_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from((0..16_385i64).collect::<Vec<_>>()))],
    ).unwrap();
    assert!(src.read_rows_by_pks(&single_spec, &single_batch).unwrap().is_some());
    h.join().unwrap();

    let qs = captured.lock().unwrap();
    assert!(qs[2].contains("(`a`, `b`) IN ((42, 'k'))"), "reordered PK mismatch: {}", qs[2]);
    assert!(qs[3].len() <= 128 * 1024 && qs[4].len() <= 128 * 1024, "SQL chunk exceeded 128 KiB");
    assert!(qs[5].len() <= 128 * 1024 && qs[6].len() <= 128 * 1024, "row batch SQL chunk exceeded 128 KiB");
    assert!(qs[5].contains("(0, 'v')") && !qs[5].contains("(16384, 'v')"));
    assert!(qs[6].contains("(16384, 'v')"));
    let total_v = qs[5].matches(", 'v')").count() + qs[6].matches(", 'v')").count();
    assert_eq!(total_v, 16_385, "expected all 16,385 PK tuples across chunks, got {total_v}");
    assert!(qs[9].len() <= 128 * 1024 && qs[9].contains("16383") && !qs[9].contains("16384"));
    assert!(qs[10].contains("IN (16384)"));
}

#[test]
fn olap_jsonpaths_escapes_special_cols_and_rejects_unselected_or_short_loads() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_jp = Arc::new(Mutex::new(Vec::<String>::new()));
    let cap_srv = Arc::clone(&captured_jp);
    let h = thread::spawn(move || {
        let responses = [
            r#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":0,"NumberUnselectedRows":0}"#,
            r#"{"Status":"OK","NumberLoadedRows":1,"NumberFilteredRows":0,"NumberUnselectedRows":1}"#,
            r#"{"Status":"OK","NumberFilteredRows":0}"#,
            r#"{"Status":"OK","NumberLoadedRows":0,"NumberFilteredRows":0,"NumberUnselectedRows":0}"#,
        ];
        for body in responses {
            let (mut s, _) = listener.accept().unwrap();
            let (_, hdrs, _) = read_http_req(&mut s);
            if let Some((_, jp)) = hdrs.iter().find(|(k, _)| k == "jsonpaths") {
                cap_srv.lock().unwrap().push(jp.clone());
            }
            write_http_resp(&mut s, 200, "OK", body.as_bytes());
        }
    });

    let cfg = HttpStarRocksConfig::new(format!("http://{addr}"), "db", "t", "root", "");
    let mut tr = HttpStarRocksTransport::new(cfg).unwrap();
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("user.id", DataType::Utf8View, true),
            Field::new("a'b\\c", DataType::BinaryView, true),
            Field::new("0col", DataType::Utf8View, true),
            Field::new("$meta", DataType::Utf8View, true),
            Field::new("__op", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("u")])),
            Arc::new(arrow_array::BinaryViewArray::from(vec![Some(b"\xde\xad".as_slice())])),
            Arc::new(StringViewArray::from(vec![Some("z")])),
            Arc::new(StringViewArray::from(vec![Some("m")])),
            Arc::new(Int64Array::from(vec![0])),
        ],
    ).unwrap();
    assert_eq!(tr.load("l1", 1, &rb).unwrap(), 1);
    assert!(tr.load("l2", 2, &rb).unwrap_err().to_string().contains("unselected"));
    assert!(tr.load("l3", 3, &rb).unwrap_err().to_string().contains("missing NumberLoadedRows"));
    assert!(tr.load("l4", 4, &rb).unwrap_err().to_string().contains("row count mismatch"));
    h.join().unwrap();

    let jps: Vec<String> = serde_json::from_str(&captured_jp.lock().unwrap()[0]).unwrap();
    assert_eq!(jps, vec!["$.id", "$['user.id']", "$['a\\'b\\\\c']", "$['0col']", "$['$meta']", "$.__op"]);

    // OlapTableSink rejects short count even from non-HTTP transport
    struct ShortTr;
    impl StarRocksTransport for ShortTr {
        fn begin(&mut self, _: &str) -> Result<BeginTxnResponse, LakehouseError> { Ok(BeginTxnResponse::Started { txn_id: 9 }) }
        fn load(&mut self, _: &str, _: i64, _: &RecordBatch) -> Result<u64, LakehouseError> { Ok(0) }
        fn pre_commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn abort(&mut self, _: &str, _: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
    }
    let mut sink = OlapTableSink::new(OlapDialect::StarRocks, "db", "t", StarRocks2PcCommitter::new(1, ShortTr), NoopOlapDdlExecutor);
    sink.begin_epoch("short", 1, WriteMode::Append).unwrap();
    let simple_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    ).unwrap();
    assert!(sink.write_op(SinkWriteOp::Append(&simple_rb)).unwrap_err().to_string().contains("row count mismatch"));
}

#[test]
fn olap_alter_drops_stale_logical_type_and_preserves_key_varchar_on_doris() {
    let existing = Schema::new(vec![
        with_logical_type(Field::new("k", DataType::Utf8View, false), LogicalType::Varchar(20)),
        with_logical_type(Field::new("note", DataType::Utf8View, true), LogicalType::Varchar(20)),
        with_logical_type(Field::new("doc", DataType::Utf8View, true), LogicalType::Json),
        with_logical_type(Field::new("num", DataType::UInt64, true), LogicalType::UInt64),
    ]);
    let actions = vec![
        ColumnEvolution::WidenType { name: "note".into(), from: DataType::Utf8View, to: DataType::Utf8View },
        ColumnEvolution::WidenType { name: "num".into(), from: DataType::UInt64, to: DataType::Int64 },
        ColumnEvolution::WidenType { name: "doc".into(), from: DataType::Utf8View, to: DataType::Utf8View },
        ColumnEvolution::RelaxNullable { name: "k".into() },
    ];
    let stmts = render_olap_alter_table_sql_with_keys(
        OlapDialect::Doris, "db", "t", Some(&existing), &["k".into()], &actions,
    ).unwrap();
    assert_eq!(stmts[0], "ALTER TABLE `db`.`t` MODIFY COLUMN `note` STRING NULL");
    assert_eq!(stmts[1], "ALTER TABLE `db`.`t` MODIFY COLUMN `num` BIGINT NULL");
    assert_eq!(stmts[2], "ALTER TABLE `db`.`t` MODIFY COLUMN `doc` JSON NULL");
    assert_eq!(stmts[3], "ALTER TABLE `db`.`t` MODIFY COLUMN `k` VARCHAR(20) NULL");

    // Unbounded Utf8 key column on Doris emits VARCHAR(1024) on RelaxNullable & WidenType
    let key_schema = Schema::new(vec![Field::new("uk", DataType::Utf8View, false)]);
    let key_stmts = render_olap_alter_table_sql_with_keys(
        OlapDialect::Doris, "db", "t", Some(&key_schema), &["uk".into()],
        &[
            ColumnEvolution::WidenType { name: "uk".into(), from: DataType::Utf8View, to: DataType::Utf8View },
            ColumnEvolution::RelaxNullable { name: "uk".into() },
        ],
    ).unwrap();
    assert_eq!(key_stmts[0], "ALTER TABLE `db`.`t` MODIFY COLUMN `uk` VARCHAR(1024) NOT NULL");
    assert_eq!(key_stmts[1], "ALTER TABLE `db`.`t` MODIFY COLUMN `uk` VARCHAR(1024) NULL");

    // Keyless Doris OlapTableSink tracks fallback DUPLICATE KEY column on Evolve
    struct CapDdl(Vec<String>);
    impl OlapDdlExecutor for CapDdl {
        fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> { self.0.push(sql.to_string()); Ok(()) }
    }
    struct OkTr;
    impl StarRocksTransport for OkTr {
        fn begin(&mut self, _: &str) -> Result<BeginTxnResponse, LakehouseError> { Ok(BeginTxnResponse::Started { txn_id: 1 }) }
        fn load(&mut self, _: &str, _: i64, b: &RecordBatch) -> Result<u64, LakehouseError> { Ok(b.num_rows() as u64) }
        fn pre_commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn abort(&mut self, _: &str, _: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
    }
    let tid = TableId::new("db", "kl");
    let mut sink = OlapTableSink::new(OlapDialect::Doris, "db", "kl", StarRocks2PcCommitter::new(1, OkTr), CapDdl(Vec::new()));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::new(key_schema), pk_columns: vec![] }).unwrap();
    sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![ColumnEvolution::RelaxNullable { name: "uk".into() }])).unwrap();
    assert_eq!(sink.ddl().0[1], "ALTER TABLE `db`.`kl` MODIFY COLUMN `uk` VARCHAR(1024) NULL");
}

#[test]
fn bigquery_ndjson_truncates_ns_encodes_decimal256_fsb_and_sets_timeout_cancel_backoff() {
    assert_eq!(arrow_type_to_bq_type(&DataType::FixedSizeBinary(4)), "BYTES");

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured_reqs = Arc::new(Mutex::new(Vec::<(String, Vec<u8>)>::new()));
    let cap_srv = Arc::clone(&captured_reqs);
    let h = thread::spawn(move || {
        // 1: streaming insertAll (verify NDJSON/JSON payload cells)
        // 2: run_query_job (returns DONE immediately, verify jobTimeoutMs)
        // 3..7: get_query_results returning jobComplete: false x5, then true
        // 8+: poll_job_done returning RUNNING until cancel is sent
        let mut gqr = 0u32;
        let mut saw_cancel = false;
        while !saw_cancel {
            let (mut s, _) = listener.accept().unwrap();
            let (req_line, _, body) = read_http_req(&mut s);
            cap_srv.lock().unwrap().push((req_line.clone(), body));
            if req_line.contains("/insertAll") {
                write_http_resp(&mut s, 200, "OK", br#"{}"#);
            } else if req_line.starts_with("POST ") && req_line.contains("/cancel") {
                saw_cancel = true;
                write_http_resp(&mut s, 200, "OK", br#"{"job":{}}"#);
            } else if req_line.starts_with("POST ") && req_line.contains("/jobs") {
                write_http_resp(&mut s, 200, "OK", br#"{"jobReference":{"jobId":"q1"},"status":{"state":"DONE"}}"#);
            } else if req_line.contains("/queries/") {
                gqr += 1;
                if gqr <= 5 {
                    write_http_resp(&mut s, 200, "OK", br#"{"jobComplete":false}"#);
                } else {
                    write_http_resp(&mut s, 200, "OK", br#"{"jobComplete":true,"rows":[]}"#);
                }
            } else {
                write_http_resp(&mut s, 200, "OK", br#"{"jobReference":{"jobId":"hang"},"status":{"state":"RUNNING"}}"#);
            }
        }
    });

    let cfg = BigQuerySinkConfig {
        project_id: "proj".into(),
        dataset: "ds".into(),
        table_name: Some("tbl".into()),
        location: "US".into(),
        auth_mode: BigQueryAuthMode::BearerToken,
        credentials_path: None,
        credentials_json: None,
        bearer_token: Some(RedactedString::new("ephem_bq_tok")),
        load_format: BigQueryLoadFormat::Ndjson,
        write_strategy: BigQueryWriteStrategy::StreamingInsert,
        staging_expiration_secs: 3600,
        drop_column_policy: Default::default(),
        require_exact_once: false,
        endpoint_override: Some(format!("http://{addr}")),
        connect_timeout_ms: 3000,
        io_timeout_ms: 5000,
        tls: None,
    };

    let schema = Arc::new(Schema::new(vec![
        Field::new("ts_utc", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), true),
        Field::new("ts_neg", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), true),
        Field::new("ts_naive", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        Field::new("dec", DataType::Decimal256(50, 10), true),
        Field::new("bin4", DataType::FixedSizeBinary(4), true),
    ]));
    let big_dec = i256::from_string("12345678901234567890123456789012345678901234567890").unwrap();
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(TimestampNanosecondArray::from(vec![Some(1_704_067_200_123_456_789i64)]).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from(vec![Some(-1i64)]).with_timezone("UTC")),
            Arc::new(TimestampNanosecondArray::from(vec![Some(1_704_067_200_123_456_789i64)])),
            Arc::new(Decimal256Array::from(vec![Some(big_dec)]).with_precision_and_scale(50, 10).unwrap()),
            Arc::new(FixedSizeBinaryArray::try_new(4, Buffer::from_slice_ref([0xdeu8, 0xad, 0xbe, 0xef]), None).unwrap()),
        ],
    ).unwrap();
    let tid = TableId::new("ds", "tbl");
    let mut sink = BigQuerySink::from_config(&cfg, &tid, &[], 1).unwrap();
    sink.begin_epoch("bq_u7", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let tok = sink.prepare_epoch("bq_u7", 1).unwrap();
    sink.commit_epoch(&tok).unwrap();

    // run_query_job sets jobTimeoutMs; get_query_results backs off exponentially (20+40+80+160+320=620ms)
    let cli = BigQueryClient::from_sink_config(&cfg).unwrap();
    cli.run_query_job("q1", "SELECT 1", &[]).unwrap();
    let t0 = Instant::now();
    cli.get_query_results("q1", 10, None).unwrap();
    let elapsed_ms = t0.elapsed().as_millis();
    assert!(elapsed_ms >= 500, "expected exponential backoff >=500ms, got {elapsed_ms}ms");

    // poll_job_done sends POST .../jobs/hang/cancel on timeout
    let err = cli.poll_job_done("hang").unwrap_err().to_string();
    assert!(err.contains("timed out"), "unexpected err: {err}");
    h.join().unwrap();

    let reqs = captured_reqs.lock().unwrap();
    let ins_json: Value = serde_json::from_slice(&reqs.iter().find(|(l, _)| l.contains("/insertAll")).unwrap().1).unwrap();
    let row = &ins_json["rows"][0]["json"];
    assert_eq!(row["ts_utc"], "2024-01-01T00:00:00.123456Z");
    assert_eq!(row["ts_neg"], "1969-12-31T23:59:59.999999Z");
    assert_eq!(row["ts_naive"], "2024-01-01T00:00:00.123456");
    assert_eq!(row["dec"], "1234567890123456789012345678901234567890.1234567890");
    assert_eq!(row["bin4"], B64.encode([0xde, 0xad, 0xbe, 0xef]));

    let q_json: Value = serde_json::from_slice(&reqs.iter().find(|(l, _)| l.starts_with("POST ") && l.contains("/jobs") && !l.contains("/cancel")).unwrap().1).unwrap();
    assert_eq!(q_json["configuration"]["jobTimeoutMs"], "5000");
    assert!(reqs.iter().any(|(l, _)| l.starts_with("POST ") && l.contains("/jobs/hang/cancel")));
}

#[test]
fn snowflake_number20_uint64_number38_int64_and_time_fixed_binary_roundtrip() {
    // Decision #4 Option B: NUMBER(20,0) -> UInt64, NUMBER(38,0) -> Int64, NUMBER(20,2) -> Decimal128(20,2)
    assert_eq!(snowflake_type_to_arrow_field("u", "NUMBER(20,0)", None, None, false).data_type(), &DataType::UInt64);
    assert_eq!(snowflake_type_to_arrow_field("u", "NUMBER", Some(20), Some(0), false).data_type(), &DataType::UInt64);
    assert_eq!(snowflake_type_to_arrow_field("i", "NUMBER(38,0)", None, None, false).data_type(), &DataType::Int64);
    assert_eq!(snowflake_type_to_arrow_field("i", "NUMBER", Some(38), Some(0), false).data_type(), &DataType::Int64);
    assert_eq!(snowflake_type_to_arrow_field("d", "NUMBER(20,2)", None, None, false).data_type(), &DataType::Decimal128(20, 2));

    let schema = Arc::new(Schema::new(vec![
        Field::new("u", DataType::UInt64, true),
        Field::new("i", DataType::Int64, true),
        Field::new("ts_s", DataType::Time32(TimeUnit::Second), true),
        Field::new("ts_ms", DataType::Time32(TimeUnit::Millisecond), true),
        Field::new("ts_ns", DataType::Time64(TimeUnit::Nanosecond), true),
        Field::new("b4", DataType::FixedSizeBinary(4), true),
    ]));
    let u_max = u64::MAX.to_string();
    let rows = vec![
        vec![Some(u_max), Some("42".into()), Some("01:02:03".into()), Some("01:02:03.456".into()), Some("01:02:03.123456789".into()), Some("DEADBEEF".into())],
        vec![Some("0".into()), Some("-7".into()), Some("3723".into()), Some("3723.456".into()), Some("3723.123456789".into()), Some("0x01020304".into())],
        vec![Some("1".into()), Some("1".into()), None, None, None, Some("AABB".into())], // wrong byte width -> DLQ row 2
    ];
    let db = decode_sf_rows_to_delta_batch(&rows, &schema, 1, 1, 1).unwrap();
    assert_eq!(db.payload.column(0).as_any().downcast_ref::<UInt64Array>().unwrap().value(0), u64::MAX);
    assert_eq!(db.payload.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
    assert_eq!(db.payload.column(2).as_any().downcast_ref::<Time32SecondArray>().unwrap().value(0), 3723);
    assert_eq!(db.payload.column(2).as_any().downcast_ref::<Time32SecondArray>().unwrap().value(1), 3723);
    assert_eq!(db.payload.column(3).as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(0), 3_723_456);
    assert_eq!(db.payload.column(3).as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(1), 3_723_456);
    assert_eq!(db.payload.column(4).as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(0), 3_723_123_456_789);
    assert_eq!(db.payload.column(4).as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(1), 3_723_123_456_789);
    assert_eq!(db.payload.column(5).as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(0), &[0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(db.payload.column(5).as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(1), &[1, 2, 3, 4]);
    assert!(db.payload.column(5).is_null(2));
    assert!(db.is_row_valid(0) && db.is_row_valid(1) && !db.is_row_valid(2));

    // direct_sql literal encoding for Time32(s/ms), Time64(ns), FixedSizeBinary
    let t_s = Time32SecondArray::from(vec![3723]);
    let t_ms = Time32MillisecondArray::from(vec![3_723_456]);
    let t_ns = Time64NanosecondArray::from(vec![3_723_123_456_789]);
    let fb = FixedSizeBinaryArray::try_new(4, Buffer::from_slice_ref([0xdeu8, 0xad, 0xbe, 0xef]), None).unwrap();
    assert_eq!(format_arrow_sql_literal(&t_s, 0, schema.field(2), false).unwrap(), "TIME '01:02:03'");
    assert_eq!(format_arrow_sql_literal(&t_ms, 0, schema.field(3), false).unwrap(), "TIME '01:02:03.456'");
    assert_eq!(format_arrow_sql_literal(&t_ns, 0, schema.field(4), false).unwrap(), "TIME '01:02:03.123456789'");
    assert_eq!(format_arrow_sql_literal(&fb, 0, schema.field(5), false).unwrap(), "TO_BINARY('deadbeef', 'HEX')");
}
