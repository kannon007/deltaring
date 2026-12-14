//! Deterministic Fuzz & Dialect Resilience Tests for `deltaring-connectors`
//! (`pg_wal` wire + `pgoutput`, `avro_ocf` manifest list/file, and `SqlServerDialect` / `OracleDialect`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::Schema;
use deltaring_connector::{DmlKind, LogicalType, RdbmsDialect, TableId, TableSpec};
use deltaring_connectors::lakehouse::{
    decode_manifest_file, decode_manifest_list, encode_manifest_file, encode_manifest_list,
    ManifestDataFile, ManifestEntryRecord, ManifestListEntry, PartitionFieldSummary,
};
use deltaring_connectors::pg_wal::{
    decode_copy_data, decode_pgoutput, decode_standby_status_update, encode_pgoutput,
    encode_xlog_data, parse_dblog_watermark_scoped, OldTuple, PgColumn, PgOutputMessage,
    PgRelation, TupleField, XLogData, DBLOG_WATERMARK_PREFIX,
};
use deltaring_connectors::{
    canonical_id_to_json_value, decode_bson_doc_extjson, decode_decimal128_bid,
    encode_decimal128_bid, encode_extjson_doc, extract_canonical_id, extract_raw_bson_doc_array,
    extract_raw_bson_doc_field, parse_callout_json_response, parse_http_callout_wire_bytes,
    parse_http_url, CalloutValue, CalloutValueKind, OracleDialect, SqlServerDialect,
    DECIMAL128_MAX_SIGNIFICAND, DEFAULT_CALLOUT_MAX_RESPONSE_BYTES,
};

struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self { Self(seed) }
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn next_usize(&mut self, max_excl: usize) -> usize {
        (self.next_u64() as usize) % max_excl.max(1)
    }
    fn random_bytes(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.next_usize(max_len + 1);
        let mut out = vec![0u8; len];
        for b in &mut out {
            *b = (self.next_u64() & 0xFF) as u8;
        }
        out
    }
    fn mutate(&mut self, seed: &[u8]) -> Vec<u8> {
        let mut buf = seed.to_vec();
        let ops = 1 + self.next_usize(4);
        for _ in 0..ops {
            match self.next_usize(5) {
                0 if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] ^= (1u8 << self.next_usize(8)) | (self.next_u64() as u8);
                }
                1 if !buf.is_empty() => {
                    let cut = self.next_usize(buf.len());
                    buf.truncate(cut);
                }
                2 => buf.extend_from_slice(&self.random_bytes(16)),
                3 if buf.len() >= 4 => {
                    let idx = self.next_usize(buf.len() - 3);
                    let bomb = if self.next_u64() & 1 == 0 { [0x7F, 0xFF, 0xFF, 0xFF] } else { [0xFF; 4] };
                    buf[idx..idx + 4].copy_from_slice(&bomb);
                }
                _ if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] = 0;
                }
                _ => {}
            }
        }
        buf
    }
}

#[test]
fn fuzz_pg_wal_wire_and_pgoutput_never_panics_or_ooms() {
    let mut rng = XorShift64::new(0xDEAD_BEEF_CAFE_0001);
    let seeds = [
        encode_pgoutput(&PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 1 }),
        encode_pgoutput(&PgOutputMessage::Commit { flags: 0, commit_lsn: 100, end_lsn: 120, commit_ts_us: 10 }),
        encode_pgoutput(&PgOutputMessage::Relation(PgRelation {
            rel_id: 1,
            namespace: "public".into(),
            name: "t".into(),
            replica_identity: b'd',
            columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
        })),
        encode_pgoutput(&PgOutputMessage::Insert { rel_id: 1, tuple: vec![TupleField::Text(b"42")] }),
        encode_pgoutput(&PgOutputMessage::Update {
            rel_id: 1,
            old_tuple: Some(OldTuple::Key(vec![TupleField::Text(b"1")])),
            new_tuple: vec![TupleField::UnchangedToast],
        }),
        encode_pgoutput(&PgOutputMessage::Delete { rel_id: 1, old_tuple: OldTuple::Full(vec![TupleField::Null]) }),
        encode_pgoutput(&PgOutputMessage::Truncate { options: 3, rel_ids: vec![1, 2] }),
        encode_pgoutput(&PgOutputMessage::Origin { commit_lsn: 200, name: "orig" }),
        encode_pgoutput(&PgOutputMessage::Type { type_oid: 25000, namespace: "public", name: "mood" }),
        encode_pgoutput(&PgOutputMessage::Message { flags: 1, lsn: 99, prefix: DBLOG_WATERMARK_PREFIX, content: b"LOW:0" }),
    ];

    for bomb in [[b'T', 0xFF, 0xFF, 0xFF, 0xFF, 0x00], [b'T', 0x7F, 0xFF, 0xFF, 0xFF, 0x01]] {
        assert!(decode_pgoutput(&bomb).is_err());
    }

    for i in 0..3_000 {
        let payload = if i % 2 == 0 { rng.mutate(&seeds[i % seeds.len()]) } else { rng.random_bytes(192) };
        let _ = decode_pgoutput(&payload);
        let wrapped = encode_xlog_data(&XLogData {
            wal_start: i as u64,
            wal_end: i as u64 + 10,
            server_ts_us: 100,
            payload: &payload,
        });
        let _ = decode_copy_data(&rng.mutate(&wrapped));
        let _ = decode_standby_status_update(&payload);
        let _ = parse_dblog_watermark_scoped(DBLOG_WATERMARK_PREFIX, &payload);
    }
}

#[test]
fn fuzz_avro_ocf_and_rdbms_dialects_sql_injection_guards() {
    let mut rng = XorShift64::new(0xDEAD_BEEF_CAFE_0004);
    let ml_seed = encode_manifest_list(
        &[ManifestListEntry {
            manifest_path: "s3://bucket/warehouse/t/metadata/abc-m0.avro".into(),
            manifest_length: 2048,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 123_456,
            added_files_count: 1,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: 50,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            partitions: Some(vec![PartitionFieldSummary {
                contains_null: false,
                contains_nan: Some(false),
                lower_bound: Some(vec![1, 0, 0, 0]),
                upper_bound: Some(vec![9, 0, 0, 0]),
            }]),
            key_metadata: None,
        }],
        123_456,
        None,
        1,
    );
    let mf_seed = encode_manifest_file(
        &[ManifestEntryRecord {
            status: 1,
            snapshot_id: Some(123_456),
            sequence_number: None,
            file_sequence_number: None,
            data_file: ManifestDataFile {
                content: 0,
                file_path: "s3://bucket/warehouse/t/data/e1.parquet".into(),
                file_format: "PARQUET".into(),
                record_count: 50,
                file_size_in_bytes: 4096,
                column_sizes: Some(BTreeMap::from([(1, 1024)])),
                value_counts: Some(BTreeMap::from([(1, 50)])),
                null_value_counts: Some(BTreeMap::from([(1, 0)])),
                nan_value_counts: Some(BTreeMap::from([(2, 0)])),
                lower_bounds: Some(BTreeMap::from([(1, 1i64.to_le_bytes().to_vec())])),
                upper_bounds: Some(BTreeMap::from([(1, 50i64.to_le_bytes().to_vec())])),
                key_metadata: None,
                split_offsets: Some(vec![4]),
                equality_ids: None,
                sort_order_id: Some(0),
            },
        }],
        r#"{"type":"struct","schema-id":0,"fields":[]}"#,
        0,
    );

    let bombs: Vec<Vec<u8>> = vec![
        b"Obj\x01\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01".to_vec(),
        b"Obj\x01\xfe\xff\xff\xff\x0f\x00".to_vec(),
        b"Obj\x01\x01\x01\x00\x00\x00".to_vec(),
    ];
    for bomb in &bombs {
        let _ = decode_manifest_list(bomb);
        let _ = decode_manifest_file(bomb);
    }
    for i in 0..3_000 {
        let ml_in = if i % 2 == 0 { rng.mutate(&ml_seed) } else { rng.random_bytes(256) };
        let _ = decode_manifest_list(&ml_in);
        let mf_in = if i % 2 == 0 { rng.mutate(&mf_seed) } else { rng.random_bytes(256) };
        let _ = decode_manifest_file(&mf_in);
    }

    // Verify SqlServerDialect & OracleDialect LogicalType roundtrip and SQL injection rejection
    let mssql = SqlServerDialect::default();
    let ora = OracleDialect::default();
    assert!(mssql.quote_ident("orders; DROP TABLE x").is_err());
    assert!(ora.quote_ident("orders\"--").is_err());

    let f_uuid = mssql.to_logical_field("uid", "uniqueidentifier", None, None);
    assert_eq!(mssql.render_sql_type(&f_uuid).unwrap(), "UNIQUEIDENTIFIER");
    let f_vc = ora.to_logical_field("code", "VARCHAR2", Some(120), None);
    assert_eq!(deltaring_connector::extract_logical_type(&f_vc), Some(LogicalType::Varchar(120)));
    assert_eq!(ora.render_sql_type(&f_vc).unwrap(), "VARCHAR2(120 CHAR)");

    let spec = TableSpec::new(
        TableId::new("dbo", "order_items"),
        Arc::new(Schema::new(vec![
            mssql.to_logical_field("order_id", "bigint", None, None),
            f_uuid,
            f_vc,
        ])),
        vec!["order_id".into(), "uid".into()],
    );
    let next_q = mssql.build_next_split_query(&spec, true, 50_000).unwrap();
    assert!(next_q.contains("FETCH NEXT 1 ROWS ONLY"));
    assert!(next_q.contains("[order_id] = @p1 AND [uid] > @p2"), "must preserve composite PK keyset: {next_q}");

    // First split (`has_lower_excl=false, has_upper_incl=true`) MUST NOT contain `> @low`!
    let first_split = deltaring_connector::SplitDesc {
        split_id: 0,
        payload: serde_json::to_vec(&deltaring_connectors::DialectSplitBounds::pk_bounds(false, true))
            .unwrap(),
    };
    let first_sql = mssql.build_read_split_query(&spec, &first_split).unwrap();
    assert!(!first_sql.contains("@low") && first_sql.contains("@high0"), "first split SQL: {first_sql}");

    // Oracle MERGE MUST expand explicit columns and EXCLUDE composite PK columns from `UPDATE SET` (preventing ORA-38104)!
    let ora_merge = ora.build_dml_sql(&spec, DmlKind::UpsertByPk).unwrap();
    assert!(ora_merge.contains("ON (t.\"order_id\" = s.\"order_id\" AND t.\"uid\" = s.\"uid\")"), "ora merge: {ora_merge}");
    assert!(ora_merge.contains("WHEN MATCHED THEN UPDATE SET t.\"code\" = s.\"code\" "), "ora merge: {ora_merge}");
    assert!(!ora_merge.contains("UPDATE SET t.\"order_id\""), "PK must not appear in UPDATE SET: {ora_merge}");

    let ora_del = ora.build_dml_sql(&spec, DmlKind::DeleteByPk).unwrap();
    assert!(ora_del.contains("s.\"order_id\" = t.\"order_id\" AND s.\"uid\" = t.\"uid\""), "composite delete: {ora_del}");

    // Verify PG LogicalType annotations (`VARCHAR(50)` -> `LogicalType::Varchar(50)`)
    let pg_vc = deltaring_connectors::pg_col_to_arrow_field("title", 1043, 50 + 4, true);
    assert_eq!(deltaring_connector::extract_logical_type(&pg_vc), Some(LogicalType::Varchar(50)));
}

#[test]
fn fuzz_bson_codec_and_ieee754_bid_decimal128_edge_vectors() {
    use serde_json::{json, Value};

    // 1. Canonical Extended JSON v2 bijective roundtrip across all BSON 1.1 types & `_id` algebra
    let full_doc = json!({
        "_id": { "$oid": "65a1b2c3d4e5f60708090a0b" },
        "i32": { "$numberInt": "-42" },
        "i64": { "$numberLong": "9007199254740993" },
        "dbl": { "$numberDouble": "12.5" },
        "neg_zero": { "$numberDouble": "-0.0" },
        "inf": { "$numberDouble": "Infinity" },
        "ninf": { "$numberDouble": "-Infinity" },
        "nan": { "$numberDouble": "NaN" },
        "dec": { "$numberDecimal": "9999999999999999999999999999999999" },
        "dt": { "$date": { "$numberLong": "1704153600123" } },
        "bin": { "$binary": { "base64": "AQIDBA==", "subType": "00" } },
        "ts": { "$timestamp": { "t": 1704153600, "i": 7 } },
        "rx": { "$regularExpression": { "pattern": "^foo.*$", "options": "im" } },
        "mink": { "$minKey": 1 },
        "maxk": { "$maxKey": 1 },
        "flag": true,
        "nil": null,
        "arr": [{ "$numberInt": "1" }, "two", { "nested": { "$numberDecimal": "-0.00" } }]
    });
    let encoded = encode_extjson_doc(full_doc.as_object().unwrap()).unwrap();
    let decoded = decode_bson_doc_extjson(&encoded).unwrap();
    assert_eq!(Value::Object(decoded), full_doc);

    // ISO-8601 $date accepted on encode and normalized to Canonical `$date.$numberLong`
    let iso_doc = json!({ "d": { "$date": "2024-01-02T00:00:00.123Z" } });
    let iso_dec = decode_bson_doc_extjson(&encode_extjson_doc(iso_doc.as_object().unwrap()).unwrap()).unwrap();
    assert_eq!(iso_dec["d"], json!({ "$date": { "$numberLong": "1704153600123" } }));

    // Exact Canonical Extended JSON v2 `_id` bijective roundtrip (ObjectId, Int32, Int64, String, `$ext:`, composite)
    for id_val in [
        json!({ "$oid": "65a1b2c3d4e5f60708090a0b" }),
        json!({ "$numberInt": "77" }),
        json!({ "$numberLong": "9223372036854775807" }),
        json!("plain_key"),
        json!("$ext:literal_prefix"),
        json!({ "region": "us", "seq": { "$numberInt": "9" } }),
    ] {
        let cid = extract_canonical_id(&id_val).unwrap();
        let restored = canonical_id_to_json_value(&cid).unwrap();
        let wrap = json!({ "_id": restored });
        let rt = decode_bson_doc_extjson(&encode_extjson_doc(wrap.as_object().unwrap()).unwrap()).unwrap();
        assert_eq!(rt["_id"], id_val, "lossless BSON _id roundtrip failed for {id_val}");
    }

    // 2. Explicit IEEE 754-2008 BID `Decimal128` edge vectors (`comb < 24`, `comb in 24..=29`, >10^34-1 -> 0, ±Inf/NaN)
    let bid_vectors = [
        "0", "-0", "0.00", "-0.00", "1", "-1", "123.456789", "0.000001", "1E-7", "1.23E+4",
        "2596148429267413814265248164610048", // 2^111 (high-bit 113-bit significand)
        "5192296858534827628530496329220096", // 2^112 (bit 112 set!)
        "9999999999999999999999999999999999", // 10^34 - 1 max canonical
        "-9999999999999999999999999999999999",
        "9.999999999999999999999999999999999E+6144",
        "1E-6176",
        "Infinity", "-Infinity", "NaN",
    ];
    for v in bid_vectors {
        let raw = encode_decimal128_bid(v).expect(v);
        assert_eq!(decode_decimal128_bid(raw), v, "BID Decimal128 mismatch for {v}");
    }
    // `comb in 24..=29` (non-canonical implicit `100` significand): exponent from bits 60..=47, sig -> 0!
    for comb in 24u64..=29 {
        let exp_offset = (comb - 24) as i32; // test multiple exponents within valid biased range
        let biased_exp = (6176 - exp_offset) as u64;
        // High bits: [sign=0 | 11 | biased_exp(14b at 60..=47) | payload(47b)]
        let high = (0b11u64 << 61) | ((biased_exp & 0x3FFF) << 47) | 0x0000_5555_AAAA_1234;
        let mut raw = [0u8; 16];
        raw[0..8].copy_from_slice(&0xFFFF_FFFF_FFFF_FFFFu64.to_le_bytes());
        raw[8..16].copy_from_slice(&high.to_le_bytes());
        let expected = if exp_offset == 0 { "0".to_string() } else { format!("0.{}", "0".repeat(exp_offset as usize)) };
        assert_eq!(decode_decimal128_bid(raw), expected, "comb={comb} non-canonical BID failed");
        raw[15] |= 0x80; // negative sign bit
        assert_eq!(decode_decimal128_bid(raw), format!("-{expected}"), "negative comb={comb} BID failed");
    }
    // `comb < 24` with raw significand > 10^34 - 1 clamps to 0!
    for over in [DECIMAL128_MAX_SIGNIFICAND + 1, (1u128 << 113) - 1] {
        let mut raw = [0u8; 16];
        let high = (6176u64 << 49) | ((over >> 64) as u64);
        raw[0..8].copy_from_slice(&(over as u64).to_le_bytes());
        raw[8..16].copy_from_slice(&high.to_le_bytes());
        assert_eq!(decode_decimal128_bid(raw), "0", "over-max BID must clamp to 0");
    }
    // Verify `NaN`/`Infinity` in `$numberDecimal` is isolated to 1-bit `dlq_mask` on numeric coercion!
    let dec_schema = Arc::new(Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("px", arrow_schema::DataType::Utf8View, true),
    ]));
    let tgt_schema = Arc::new(Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("px", arrow_schema::DataType::Float64, true),
    ]));
    let src_rb = arrow_array::RecordBatch::try_new(
        Arc::clone(&dec_schema),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3])),
            Arc::new(arrow_array::StringViewArray::from(vec!["12.34", "NaN", "Infinity"])),
        ],
    ).unwrap();
    let qb = deltaring_core::DeltaBatch::try_new(
        deltaring_core::FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3), src_rb, None, None,
    ).unwrap();
    let tgt_spec = TableSpec::new(TableId::new("d", "t"), tgt_schema, vec!["id".into()]);
    let aligned = deltaring_connector::align_batch_to_sink_spec(&qb, &tgt_spec, None, true).unwrap();
    assert_eq!(aligned.0.dlq_count(), 2, "NaN and Infinity Decimal128 strings must isolate to 1-bit dlq_mask");

    // 3. Malformed / non-ASCII ISO-8601 `$date` regression + deterministic fuzzing: ZERO panics!
    for bad_date in [
        "2024-01-02T00:00:0é",
        "2024-01-02T00:00:00+0é:00",
        "2024-01-02T-5:-1:-9Z",
        "2024-01-02T00:00:00+99:99",
        "2024-01-02T00:00:00.Z",
        "2024-01-02T00:00:00+24:00",
        "2024-01-02T00:00:00-00:60",
    ] {
        let mut d = serde_json::Map::new();
        d.insert("d".into(), serde_json::json!({ "$date": bad_date }));
        assert!(encode_extjson_doc(&d).is_err(), "malformed $date '{bad_date}' must return Err without panic");
    }
    let mut ok_date_doc = serde_json::Map::new();
    ok_date_doc.insert("d".into(), serde_json::json!({ "$date": "2024-01-02T03:04:05.678+02:30" }));
    assert!(encode_extjson_doc(&ok_date_doc).is_ok());

    let mut deep = Vec::new();
    for _ in 0..70 { deep.extend_from_slice(&[9, 0, 0, 0, 3, b'a', 0]); }
    assert!(decode_bson_doc_extjson(&deep).is_err());

    let mut rng = XorShift64::new(0xB50C_D128_2026_0001);
    for i in 0..5_000 {
        let payload = if i % 2 == 0 { rng.mutate(&encoded) } else { rng.random_bytes(256) };
        let _ = decode_bson_doc_extjson(&payload);
        let _ = extract_raw_bson_doc_field(&payload, &["cursor", "postBatchResumeToken"]);
        let _ = extract_raw_bson_doc_array(&payload, &["cursor", "firstBatch"]);
        if payload.len() >= 16 {
            let mut b16 = [0u8; 16];
            b16.copy_from_slice(&payload[..16]);
            let s = decode_decimal128_bid(b16);
            assert!(!s.is_empty());
        }
        let rand_s = String::from_utf8_lossy(&payload);
        let _ = encode_decimal128_bid(&rand_s);
        let mut fuzz_date = serde_json::Map::new();
        fuzz_date.insert("d".into(), serde_json::json!({ "$date": rand_s.as_ref() }));
        let _ = encode_extjson_doc(&fuzz_date);
    }
}

#[test]
fn fuzz_http_callout_parser_and_wire_never_panics_or_ooms() {
    // 1. Valid JSON object & bare array decoding + per-item fault isolation across all 4 types
    let f64_out = parse_callout_json_response(
        br#"{"values":[1.5, null, "bad", 2.25]}"#,
        4,
        "values",
        CalloutValueKind::Float64,
    )
    .unwrap();
    assert_eq!(
        f64_out,
        vec![
            Some(CalloutValue::Float64(1.5)),
            Some(CalloutValue::Null),
            None,
            Some(CalloutValue::Float64(2.25)),
        ]
    );
    let i64_out = parse_callout_json_response(br#"[42, -7, 1.5, null]"#, 4, "values", CalloutValueKind::Int64).unwrap();
    assert_eq!(i64_out, vec![Some(CalloutValue::Int64(42)), Some(CalloutValue::Int64(-7)), None, Some(CalloutValue::Null)]);
    let str_out = parse_callout_json_response(br#"{"res":["ok", 99, null]}"#, 3, "res", CalloutValueKind::Utf8View).unwrap();
    assert_eq!(str_out, vec![Some(CalloutValue::Utf8("ok".into())), None, Some(CalloutValue::Null)]);
    let bin_out = parse_callout_json_response(
        br#"{"values":["AQID", "A=AA", "!!!", "A", null]}"#,
        5,
        "values",
        CalloutValueKind::BinaryView,
    )
    .unwrap();
    assert_eq!(bin_out, vec![Some(CalloutValue::Binary(vec![1, 2, 3])), None, None, None, Some(CalloutValue::Null)]);

    // Length mismatch, wrong top-level type, and https:// URL rejection
    assert!(parse_callout_json_response(br#"{"values":[1.0]}"#, 2, "values", CalloutValueKind::Float64).is_err());
    assert!(parse_callout_json_response(br#"123"#, 1, "values", CalloutValueKind::Float64).is_err());
    assert!(parse_http_url("https://api.example.com/score").is_err());

    // Wire HTTP/1.1 framing: valid Content-Length & chunked + bomb rejection
    let cl_wire = b"HTTP/1.1 200 OK\r\nContent-Length: 14\r\n\r\n{\"values\":[1]}";
    let parsed_cl = parse_http_callout_wire_bytes(cl_wire, DEFAULT_CALLOUT_MAX_RESPONSE_BYTES).unwrap();
    assert_eq!(parsed_cl.status, 200);
    assert_eq!(parsed_cl.body, br#"{"values":[1]}"#);

    let chunked_wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n7\r\n{\"val\":\r\n4\r\n[1]}\r\n0\r\n\r\n";
    let parsed_ch = parse_http_callout_wire_bytes(chunked_wire, DEFAULT_CALLOUT_MAX_RESPONSE_BYTES).unwrap();
    assert_eq!(parsed_ch.body, br#"{"val":[1]}"#);

    assert!(parse_http_callout_wire_bytes(
        b"HTTP/1.1 200 OK\r\nContent-Length: 999999999\r\n\r\nhi",
        DEFAULT_CALLOUT_MAX_RESPONSE_BYTES
    ).is_err());
    assert!(parse_http_callout_wire_bytes(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffff\r\nhi",
        DEFAULT_CALLOUT_MAX_RESPONSE_BYTES
    ).is_err());
    // Missing trailing CRLF after chunk payload must be rejected strictly
    assert!(parse_http_callout_wire_bytes(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhiXX0\r\n\r\n",
        DEFAULT_CALLOUT_MAX_RESPONSE_BYTES
    ).is_err());
    // Header-only flood > 64 KiB without `\r\n\r\n` must fail bounded without OOM
    let mut huge_header = b"HTTP/1.1 200 OK\r\nX-Pad: ".to_vec();
    huge_header.resize(72 * 1024, b'A');
    assert!(parse_http_callout_wire_bytes(&huge_header, DEFAULT_CALLOUT_MAX_RESPONSE_BYTES).is_err());

    // 2. Deterministic 5,000-iteration fuzzing: ZERO panics, ZERO OOMs
    let seeds: [&[u8]; 4] = [
        br#"{"values":[1.0,2.5,null,"bad"]}"#,
        br#"[10,-20,30]"#,
        cl_wire,
        chunked_wire,
    ];
    let kinds = [
        CalloutValueKind::Float64,
        CalloutValueKind::Int64,
        CalloutValueKind::Utf8View,
        CalloutValueKind::BinaryView,
    ];
    let mut rng = XorShift64::new(0xC011_007F_2026_0001);
    for i in 0..5_000 {
        let payload = if i % 2 == 0 {
            rng.mutate(seeds[i % seeds.len()])
        } else {
            rng.random_bytes(256)
        };
        let _ = parse_callout_json_response(&payload, i % 5, "values", kinds[i % kinds.len()]);
        let _ = parse_http_callout_wire_bytes(&payload, 64 * 1024);
        let url_s = String::from_utf8_lossy(&payload);
        let _ = parse_http_url(&url_s);
    }
}
