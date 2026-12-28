#![cfg(all(
    feature = "formats",
    feature = "kafka",
    feature = "nats",
    feature = "search",
    feature = "http_sink"
))]
#![forbid(unsafe_code)]

//! Round-5 Unit `U3` Regression Suite (`R5-SN-1`..`R5-SN-6`):
//! - Protobuf non-map `repeated` roundtrip (scalars, strings, bytes, nested Message, empty `[]`,
//!   non-finite float `null -> NaN`, strict rejection of invalid JSON / null ints) & `map_entry` name collision
//! - Protobuf DoS caps (`MAX_PROTO_ITEMS`, `MAX_PROTO_JSON_BYTES`, `MAX_PROTO_MAP_ENTRY_BYTES`) with 1-bit `dlq_mask`
//! - `search/doctor.rs` 1 MiB error scrubbing/truncation & URL userinfo `base64(user:pass)` scrubbing in search & `http_sink`
//! - Kafka `encode_record_batch_v2` timestamp-delta overflow & `client_id` / topic `i16::MAX` wire length checks
//! - Avro decimal malformed `"scale"` rejection
//! - NATS doctor `filter_subject` preflight & `ElasticsearchSink` `last_committed`, forged `noop`, `__op`-excluding mask, 64 KiB `already_exists`.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{
    Array, BinaryViewArray, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt8Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ChangelogBatch, ConnectorError, DoctorStatus, HttpSinkAuthMode, HttpSinkBodyFormat,
    HttpSinkConfig, HttpSinkMethod, NatsAuthMode, NatsSourceConfig, RowKind,
    SearchAuthMode, SearchSinkConfig, SearchSourceConfig, SinkSchemaAdmin, SinkWriteOp,
    StreamFormatConfig, TableId, TableSchemaPlan, TransactionalTableSink, WriteMode,
    ORDERED_OP_COLUMN,
};
use deltaring_connectors::auth_crypto::base64_encode;
use deltaring_connectors::formats::proto_text::compile_proto_text_to_codec;
use deltaring_connectors::http_sink::HttpBulkSink;
use deltaring_connectors::kafka::record_batch::{encode_record_batch_v2, RecordBatchEncodeMeta};
use deltaring_connectors::kafka::wire_proto::KafkaBrokerConn;
use deltaring_connectors::nats::doctor::check_nats_source;
use deltaring_connectors::search::doctor::check_search_source;
use deltaring_connectors::{AvroWireCodec, ElasticsearchSink, StreamFormatCodec};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use serde_json::{json, Value};

fn make_cb(rb: RecordBatch, ts: i64) -> ChangelogBatch {
    let n = rb.num_rows();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, ts, 1, n as u32);
    ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).unwrap())
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8; n]))
}

fn push_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[derive(Clone)]
struct MockHttpReq {
    method: String,
    path: String,
    body: Vec<u8>,
}

struct MockHttpResp {
    status: u16,
    body: Vec<u8>,
}

struct MockHttpSrv {
    url: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpSrv {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(MockHttpReq) -> MockHttpResp + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let h_fn = Arc::new(handler);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let cb = Arc::clone(&h_fn);
                        workers.push(thread::spawn(move || serve_http(stream, &*cb)));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for w in workers {
                let _ = w.join();
            }
        });
        Self { url: format!("http://{addr}"), stop, handle: Some(handle) }
    }
}

impl Drop for MockHttpSrv {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn serve_http(mut stream: TcpStream, handler: &dyn Fn(MockHttpReq) -> MockHttpResp) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    let head_end = loop {
        let Ok(n) = stream.read(&mut tmp) else { return };
        if n == 0 { return; }
        raw.extend_from_slice(&tmp[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&raw[..head_end]).into_owned();
    let mut lines = head.lines();
    let mut parts = lines.next().unwrap_or("").split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut clen = 0usize;
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                clen = v.trim().parse().unwrap_or(0);
            }
        }
    }
    while raw.len() < head_end + clen {
        let Ok(n) = stream.read(&mut tmp) else { break };
        if n == 0 { break; }
        raw.extend_from_slice(&tmp[..n]);
    }
    let body = raw[head_end..(head_end + clen).min(raw.len())].to_vec();
    let resp = handler(MockHttpReq { method, path, body });
    let hdr = format!(
        "HTTP/1.1 {} Status\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        resp.status, resp.body.len()
    );
    let _ = stream.write_all(hdr.as_bytes());
    let _ = stream.write_all(&resp.body);
    let _ = stream.flush();
}

// ===========================================================================
// R5-SN-1: Protobuf repeated roundtrip, non-finite float null, map_entry name
// ===========================================================================

#[test]
fn r5_sn_1_protobuf_repeated_roundtrip_and_map_entry_collision() {
    let proto = r#"
        syntax = "proto3";
        message map_entry { int64 x = 1; }
        message Sub { int64 k = 1; }
        message R {
            repeated string tags = 1;
            repeated int32 nums = 2;
            repeated uint64 u64s = 3;
            repeated bool flags = 4;
            repeated bytes blobs = 5;
            repeated Sub subs = 6;
            repeated float floats = 7;
            repeated double doubles = 8;
            repeated map_entry fake_map = 9;
            map<string, int64> real_map = 10;
        }
    "#;
    let (codec, schema, _) = compile_proto_text_to_codec(proto, Some("R")).unwrap();
    assert!(!codec.is_map_field("fake_map"), "user message named map_entry is NOT a map");
    assert!(codec.is_map_field("real_map"), "map<string,int64> MUST be detected as map");
    assert_eq!(schema.field(8).data_type(), &DataType::Utf8View);
    assert_eq!(schema.field(9).data_type(), &DataType::BinaryView);

    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec![r#"["a","b"]"#, "[]"])),
            Arc::new(StringViewArray::from(vec!["[-1,0,7]", "[]"])),
            Arc::new(StringViewArray::from(vec!["[1,18446744073709551615]", "[]"])),
            Arc::new(StringViewArray::from(vec!["[true,false,true]", "[]"])),
            Arc::new(StringViewArray::from(vec![r#"["0xdead","0xbeef"]"#, "[]"])),
            Arc::new(StringViewArray::from(vec![format!(r#"["0x{}"]"#, "082a"), "[]".into()])),
            Arc::new(StringViewArray::from(vec!["[1.5,null]", "[]"])),
            Arc::new(StringViewArray::from(vec!["[2.25,null]", "[]"])),
            Arc::new(StringViewArray::from(vec![r#"["0x0805"]"#, "[]"])),
            Arc::new(BinaryViewArray::from(vec![b"".as_slice(), b"".as_slice()])),
        ],
    )
    .unwrap();
    let enc = codec.encode_batch(&make_cb(rb, 100), &[]).expect("encode repeated");
    assert_eq!(enc.len(), 2);
    assert!(enc[1].value.as_ref().unwrap().is_empty(), "empty [] MUST emit zero wire bytes");

    let recs: Vec<(&[u8], i64)> = enc.iter().map(|m| (m.value.as_deref().unwrap(), 100)).collect();
    let dec = codec.decode_batch(&recs, &schema, 1, 1, 1).expect("decode repeated");
    assert_eq!(dec.batch.dlq_count(), 0);
    let p = &dec.batch.payload;
    let s_col = |i| p.column(i).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(s_col(0).value(0), r#"["a","b"]"#);
    assert_eq!(s_col(0).value(1), "[]");
    assert_eq!(s_col(1).value(0), "[-1,0,7]");
    assert_eq!(s_col(2).value(0), "[1,18446744073709551615]");
    assert_eq!(s_col(3).value(0), "[true,false,true]");
    assert_eq!(s_col(4).value(0), r#"["0xdead","0xbeef"]"#);
    assert_eq!(s_col(5).value(0), r#"["0x082a"]"#);
    assert_eq!(s_col(6).value(0), r#"[1.5,"NaN"]"#);
    assert_eq!(s_col(7).value(0), r#"[2.25,"NaN"]"#);
    assert_eq!(s_col(8).value(0), r#"["0x0805"]"#);

    // Non-finite float/double wire bytes roundtrip losslessly via ProtoJSON string tokens.
    let mut nf_wire = Vec::new();
    push_varint(&mut nf_wire, (7 << 3) | 2);
    push_varint(&mut nf_wire, 12);
    nf_wire.extend_from_slice(&f32::INFINITY.to_le_bytes());
    nf_wire.extend_from_slice(&f32::NEG_INFINITY.to_le_bytes());
    nf_wire.extend_from_slice(&f32::NAN.to_le_bytes());
    let nf_dec = codec.decode_batch(&[(nf_wire.as_slice(), 1)], &schema, 1, 1, 2).unwrap();
    assert_eq!(
        nf_dec.batch.payload.column(6).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        r#"["Infinity","-Infinity","NaN"]"#
    );
    let nf_re = codec.encode_batch(&nf_dec, &[]).expect("non-finite float tokens roundtrip");
    let nf_dec2 = codec.decode_batch(&[(nf_re[0].value.as_deref().unwrap(), 1)], &schema, 1, 1, 3).unwrap();
    assert_eq!(
        nf_dec2.batch.payload.column(6).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        r#"["Infinity","-Infinity","NaN"]"#
    );

    // Strict rejection: non-JSON-array string & null in non-float repeated fields
    let bad_str_proto = "syntax = \"proto3\"; message S { repeated string tags = 1; repeated int32 n = 2; repeated bool b = 3; repeated bytes y = 4; }";
    let (bc, bs, _) = compile_proto_text_to_codec(bad_str_proto, Some("S")).unwrap();
    for (col_idx, bad_val) in [(0, "fast"), (0, "[null]"), (1, "[null]"), (2, "[null]"), (3, "[null]")] {
        let mut cols: Vec<Arc<dyn Array>> = (0..4)
            .map(|_| Arc::new(StringViewArray::from(vec!["[]"])) as Arc<dyn Array>)
            .collect();
        cols[col_idx] = Arc::new(StringViewArray::from(vec![bad_val]));
        let brb = RecordBatch::try_new(Arc::clone(&bs), cols).unwrap();
        assert!(matches!(bc.encode_batch(&make_cb(brb, 1), &[]), Err(ConnectorError::InvalidInput(_))),
            "col {col_idx} val {bad_val} must fail closed");
    }
}

// ===========================================================================
// R5-SN-2: Protobuf DoS caps isolate single offending row to 1-bit dlq_mask
// ===========================================================================

#[test]
fn r5_sn_2_protobuf_dos_caps_isolate_row_to_dlq() {
    let proto = "syntax = \"proto3\"; message D { repeated bool flags = 1; repeated string strs = 2; map<string, string> kv = 3; }";
    let (codec, schema, _) = compile_proto_text_to_codec(proto, Some("D")).unwrap();

    // Good sibling row: flags=[true]
    let good = vec![(1u8 << 3) | 2, 1, 1];

    // 1) Packed repeated bool > MAX_PROTO_ITEMS (1_000_001 items)
    let mut bomb_items = Vec::with_capacity(1_000_010);
    push_varint(&mut bomb_items, (1 << 3) | 2);
    push_varint(&mut bomb_items, 1_000_001);
    bomb_items.resize(bomb_items.len() + 1_000_001, 0);
    let d1 = codec.decode_batch(&[(bomb_items.as_slice(), 1), (good.as_slice(), 2)], &schema, 1, 1, 1).unwrap();
    assert_eq!(d1.batch.dlq_count(), 1);
    assert!(!d1.batch.is_row_valid(0));
    assert!(d1.batch.is_row_valid(1));

    // 2) JSON > 1 MiB (200_000 false items -> 1_200_001 bytes, well below MAX_PROTO_ITEMS)
    let mut bomb_json = Vec::with_capacity(200_010);
    push_varint(&mut bomb_json, (1 << 3) | 2);
    push_varint(&mut bomb_json, 200_000);
    bomb_json.resize(bomb_json.len() + 200_000, 0);
    let d2 = codec.decode_batch(&[(bomb_json.as_slice(), 1), (good.as_slice(), 2)], &schema, 1, 1, 2).unwrap();
    assert_eq!(d2.batch.dlq_count(), 1);
    assert!(!d2.batch.is_row_valid(0));
    assert!(d2.batch.is_row_valid(1));

    // 3) Oversized single repeated string > 1 MiB
    let big_s = vec![b'x'; 1_048_577];
    let mut bomb_str = Vec::with_capacity(big_s.len() + 10);
    push_varint(&mut bomb_str, (2 << 3) | 2);
    push_varint(&mut bomb_str, big_s.len() as u64);
    bomb_str.extend_from_slice(&big_s);
    let d3 = codec.decode_batch(&[(bomb_str.as_slice(), 1), (good.as_slice(), 2)], &schema, 1, 1, 3).unwrap();
    assert_eq!(d3.batch.dlq_count(), 1);
    assert!(d3.batch.is_row_valid(1));

    // 4) map_entry framed bytes > 1 MiB on decode (DLQ) and encode (Err)
    let big_entry = vec![0x0Au8; 1_048_580];
    let mut bomb_map = Vec::with_capacity(big_entry.len() + 10);
    push_varint(&mut bomb_map, (3 << 3) | 2);
    push_varint(&mut bomb_map, big_entry.len() as u64);
    bomb_map.extend_from_slice(&big_entry);
    let d4 = codec.decode_batch(&[(bomb_map.as_slice(), 1), (good.as_slice(), 2)], &schema, 1, 1, 4).unwrap();
    assert_eq!(d4.batch.dlq_count(), 1);
    assert!(d4.batch.is_row_valid(1));

    let bad_map_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["[]"])),
            Arc::new(StringViewArray::from(vec!["[]"])),
            Arc::new(BinaryViewArray::from(vec![big_entry.as_slice()])),
        ],
    )
    .unwrap();
    assert!(matches!(codec.encode_batch(&make_cb(bad_map_rb, 1), &[]), Err(ConnectorError::InvalidInput(_))));
}

// ===========================================================================
// R5-SN-3: Search doctor & HTTP sink scrub base64(user:pass) + truncate <=512B
// ===========================================================================

#[test]
fn r5_sn_3_search_doctor_and_http_sink_scrub_userinfo_b64_and_truncate() {
    let ephem_user = "svc_r5_u3";
    let ephem_pw = format!("pw_r5_u3_{}", std::process::id());
    let b64 = base64_encode(format!("{ephem_user}:{ephem_pw}").as_bytes());
    let b64_clone = b64.clone();
    let pw_clone = ephem_pw.clone();

    let srv = MockHttpSrv::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockHttpResp {
            status: 200,
            body: serde_json::to_vec(&json!({"cluster_name":"c","version":{"number":"8.15.0"}})).unwrap(),
        },
        ("GET", "/_cluster/health") | ("GET", "/idx/_mapping") => {
            let mut body = format!("err\r\n\x07leak={b64_clone} raw={pw_clone} ").into_bytes();
            body.resize(1_048_576, b'Z');
            MockHttpResp { status: 500, body }
        }
        _ => MockHttpResp { status: 500, body: format!("hook leak={b64_clone}").into_bytes() },
    });

    // Inject user:pass@ into URL (NOT SearchAuthMode::Basic) so URL userinfo b64 path is tested!
    let hp = srv.url.trim_start_matches("http://");
    let url_with_ui = format!("http://{ephem_user}:{ephem_pw}@{hp}");
    let scfg = SearchSourceConfig {
        endpoints: vec![url_with_ui.clone()],
        index: "idx".into(),
        auth_mode: SearchAuthMode::None,
        user: None, password: None, api_key: None, token: None,
        sigv4_service: "es".into(), sigv4_region: "us-east-1".into(),
        aws_access_key_id: None, aws_secret_access_key: None, aws_session_token: None,
        watermark_field: None, pit_keep_alive: "5m".into(), slices: 1, page_size: 10,
        schema: Vec::new(), pk_columns: vec!["_id".into()],
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut checks = Vec::new();
    let noop_scrub = |s: String| s;
    check_search_source(&scfg, &mut checks, &noop_scrub);
    for name in ["source.elasticsearch.health", "source.elasticsearch.index"] {
        let chk = checks.iter().find(|c| c.name == name).expect(name);
        assert_eq!(chk.status, DoctorStatus::Fail);
        assert!(!chk.detail.contains(&b64), "{name} leaked base64(user:pass)");
        assert!(!chk.detail.contains(&ephem_pw), "{name} leaked raw password");
        assert!(!chk.detail.contains('\r') && !chk.detail.contains('\n') && !chk.detail.contains('\t'), "{name} kept raw whitespace ctrl chars");
        assert!(chk.detail.len() < 700, "{name} body snippet not truncated: len={}", chk.detail.len());
    }

    let hcfg = HttpSinkConfig {
        url: format!("{url_with_ui}/hook"),
        health_url: None,
        method: HttpSinkMethod::Post,
        body_format: HttpSinkBodyFormat::JsonArray,
        auth_mode: HttpSinkAuthMode::None,
        user: None, password: None, token: None, api_key: None,
        api_key_header: "X-API-Key".into(), hmac_secret: None,
        hmac_header: "X-Signature".into(), idempotency_header: None,
        headers: Default::default(), max_batch_rows: 10, max_batch_bytes: 65_536,
        parallel_workers: 1, retry_statuses: vec![], max_retries: 0,
        drop_column_policy: Default::default(), require_exact_once: false,
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let mut hsink = HttpBulkSink::from_config(&hcfg, &TableId::new("http", "hook"), &["id".into()], 1).unwrap();
    let rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    ).unwrap();
    hsink.begin_epoch("h1", 1, WriteMode::Append).unwrap();
    hsink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let tok = hsink.prepare_epoch("h1", 1).unwrap();
    let err = hsink.commit_epoch(&tok).unwrap_err().to_string();
    assert!(!err.contains(&b64), "http_sink leaked base64(user:pass): {err}");
    assert!(!err.contains(&ephem_pw), "http_sink leaked raw password: {err}");
}

// ===========================================================================
// R5-SN-4: Kafka checked_sub overflow & i16::MAX client_id/topic rejection
// ===========================================================================

#[test]
fn r5_sn_4_kafka_checked_sub_and_wire_string_length_limits() {
    let items = vec![(Some(b"k".as_slice()), Some(b"v".as_slice()), i64::MAX)];
    assert!(matches!(
        encode_record_batch_v2(-100, &items, &RecordBatchEncodeMeta::default()),
        Err(ConnectorError::InvalidInput(_))
    ));
    let items2 = vec![(Some(b"k".as_slice()), Some(b"v".as_slice()), 0)];
    assert!(matches!(
        encode_record_batch_v2(i64::MIN, &items2, &RecordBatchEncodeMeta::default()),
        Err(ConnectorError::InvalidInput(_))
    ));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        for _ in 0..2 {
            let Ok((_s, _)) = listener.accept() else { break };
            thread::sleep(Duration::from_millis(20));
        }
    });
    let big = "t".repeat(i16::MAX as usize + 1);
    let mut bad_cid = KafkaBrokerConn::connect(&addr.to_string(), &big, Duration::from_secs(2), Duration::from_secs(2), None).unwrap();
    assert!(matches!(bad_cid.metadata_v4(None), Err(ConnectorError::InvalidInput(_))));
    let mut ok_cid = KafkaBrokerConn::connect(&addr.to_string(), "ok-cid", Duration::from_secs(2), Duration::from_secs(2), None).unwrap();
    assert!(matches!(ok_cid.metadata_v4(Some(&[big])), Err(ConnectorError::InvalidInput(_))));
    let _ = srv.join();
}

// ===========================================================================
// R5-SN-5: Avro decimal malformed scale rejected instead of coercing to 0
// ===========================================================================

#[test]
fn r5_sn_5_avro_decimal_rejects_malformed_scale() {
    let omitted = r#"{"type":"record","name":"D","fields":[{"name":"p","type":{"type":"bytes","logicalType":"decimal","precision":10}}]}"#;
    assert_eq!(AvroWireCodec::from_schema_json(omitted).unwrap().arrow_schema().field(0).data_type(), &DataType::Decimal128(10, 0));
    let valid = r#"{"type":"record","name":"D","fields":[{"name":"p","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}}]}"#;
    assert_eq!(AvroWireCodec::from_schema_json(valid).unwrap().arrow_schema().field(0).data_type(), &DataType::Decimal128(10, 2));
    for bad in ["-2", r#""2""#, "1.5", "null", "true"] {
        let s = format!(r#"{{"type":"record","name":"D","fields":[{{"name":"p","type":{{"type":"bytes","logicalType":"decimal","precision":10,"scale":{bad}}}}}]}}"#);
        assert!(matches!(AvroWireCodec::from_schema_json(&s), Err(ConnectorError::InvalidInput(_))),
            "bad Avro decimal scale {bad} must be rejected");
    }
}

// ===========================================================================
// R5-SN-6: NATS doctor filter_subject + Search sink idempotency/noop/__op/64K
// ===========================================================================

#[test]
fn r5_sn_6_nats_doctor_filter_subject_mismatch_fails() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let Ok((mut s, _)) = listener.accept() else { return };
        let info = json!({"server_id":"s1","server_name":"mock","version":"2.10.0","jetstream":true,"max_payload":1048576});
        let _ = write!(s, "INFO {info}\r\n");
        let _ = s.flush();
        let mut rdr = BufReader::new(s.try_clone().unwrap());
        let mut subs: Vec<(String, String)> = Vec::new();
        let mut line = String::new();
        while rdr.read_line(&mut line).unwrap_or(0) > 0 {
            let l = line.trim_end();
            if l.starts_with("PING") {
                let _ = write!(s, "PONG\r\n");
            } else if l.starts_with("SUB ") {
                let mut toks = l.split_whitespace();
                let _ = toks.next();
                let pat = toks.next().unwrap_or("").to_string();
                let sid = toks.next().unwrap_or("1").to_string();
                subs.push((pat, sid));
            } else if l.starts_with("PUB ") {
                let mut toks = l.split_whitespace();
                let _ = toks.next();
                let subj = toks.next().unwrap_or("");
                let reply = toks.next().unwrap_or("");
                let nbytes: usize = toks.next().and_then(|x| x.parse().ok()).unwrap_or(0);
                let mut payload = vec![0u8; nbytes + 2];
                let _ = rdr.read_exact(&mut payload);
                let sid = subs.iter().rev().find(|(pat, _)| {
                    *pat == reply || pat.strip_suffix('>').is_some_and(|p| reply.starts_with(p))
                }).map_or("1", |(_, id)| id.as_str());
                let resp = if subj.contains("STREAM.INFO") {
                    json!({"config":{"name":"ORDERS","subjects":["orders.>"]},"state":{"messages":0,"first_seq":1,"last_seq":0}})
                } else {
                    json!({"stream_name":"ORDERS","name":"c_bad","config":{"durable_name":"c_bad","ack_policy":"explicit","filter_subject":"other.subject"},"ack_floor":{"stream_seq":0},"num_pending":0})
                };
                let b = resp.to_string();
                let _ = write!(s, "MSG {reply} {sid} {}\r\n{b}\r\n", b.len());
            }
            let _ = s.flush();
            line.clear();
        }
    });
    let cfg = NatsSourceConfig {
        servers: vec![format!("nats://{addr}")],
        stream: "ORDERS".into(), subject: "orders.v1".into(), durable_consumer: "c_bad".into(),
        auth_mode: NatsAuthMode::None, user: None, password: None, token: None,
        format: StreamFormatConfig::Jsonl { columns: vec![] },
        namespace: "nats".into(), table: None, pk_columns: vec!["id".into()],
        batch_size: 16, ack_wait_ms: 30_000, connect_timeout_ms: 2_000, io_timeout_ms: 2_000, tls: None,
    };
    let mut checks = Vec::new();
    let noop = |x: String| x;
    check_nats_source(&cfg, &mut checks, &noop);
    let c = checks.iter().find(|c| c.name == "source.nats.consumer").expect("consumer check");
    assert_eq!(c.status, DoctorStatus::Fail);
    assert!(c.detail.contains("filter_subject"), "expected filter_subject error: {}", c.detail);
    let _ = srv.join();
}

#[test]
fn r5_sn_6_search_sink_idempotency_noop_op_mask_and_64k_exists_slice() {
    let bulk_calls = Arc::new(AtomicUsize::new(0));
    let bulk_bodies = Arc::new(Mutex::new(Vec::<String>::new()));
    let bc = Arc::clone(&bulk_calls);
    let bb = Arc::clone(&bulk_bodies);
    let srv = MockHttpSrv::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("POST", p) if p.starts_with("/_bulk") => {
            bc.fetch_add(1, Ordering::SeqCst);
            let txt = String::from_utf8_lossy(&req.body).into_owned();
            let count = txt.lines().filter(|l| l.starts_with(r#"{"update""#) || l.starts_with(r#"{"index""#)).count();
            bb.lock().unwrap().push(txt);
            let items: Vec<Value> = (0..count).map(|_| json!({"update":{"status":200}})).collect();
            MockHttpResp { status: 200, body: serde_json::to_vec(&json!({"errors":false,"items":items})).unwrap() }
        }
        ("PUT", "/big400") => {
            let mut body = vec![b' '; 66_000];
            body.extend_from_slice(br#"resource_already_exists_exception"#);
            MockHttpResp { status: 400, body }
        }
        _ => MockHttpResp { status: 404, body: b"{}".to_vec() },
    });

    let cfg = SearchSinkConfig {
        endpoints: vec![srv.url.clone()], index: Some("orders".into()),
        auth_mode: SearchAuthMode::None, user: None, password: None, api_key: None, token: None,
        sigv4_service: "es".into(), sigv4_region: "us-east-1".into(),
        aws_access_key_id: None, aws_secret_access_key: None, aws_session_token: None,
        id_columns: vec!["id".into()], id_delimiter: "_".into(),
        partial_update: true, refresh: "false".into(),
        max_bulk_docs: 10, max_bulk_bytes: 65_536, parallel_workers: 1,
        drop_column_policy: Default::default(), require_exact_once: false,
        connect_timeout_ms: 2_000, io_timeout_ms: 5_000, tls: None,
    };
    let tid = TableId::new("elasticsearch", "orders");
    let mut sink = ElasticsearchSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();

    // 1) Forged noop token rejected on fresh sink
    let forged = deltaring_connector::PreparedToken(
        serde_json::to_vec(&json!({"txn_label":"forged","epoch_id":99,"overwrite_table":false,"noop":true})).unwrap(),
    );
    assert!(matches!(sink.commit_epoch(&forged), Err(ConnectorError::Transport(_))));

    // 2) Valid empty noop epoch commits and replays as skipped_duplicate=true
    sink.begin_epoch("ep_noop", 1, WriteMode::Append).unwrap();
    let noop_tok = sink.prepare_epoch("ep_noop", 1).unwrap();
    assert!(!sink.commit_epoch(&noop_tok).unwrap().skipped_duplicate);
    assert!(sink.commit_epoch(&noop_tok).unwrap().skipped_duplicate);

    // 3) OrderedChangelog with __op-excluding mask (len=3 for 4-col batch) + idempotent replay
    let ord_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("amount", DataType::Float64, true),
        Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false),
    ]));
    let rb = RecordBatch::try_new(
        ord_schema,
        vec![
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringViewArray::from(vec!["ignored"])),
            Arc::new(Float64Array::from(vec![99.5])),
            Arc::new(UInt8Array::from(vec![0u8])),
        ],
    ).unwrap();
    let mut cb = make_cb(rb, 100);
    cb.changed_cols_mask = Some(vec![true, false, true]);
    sink.begin_epoch("ep_ord", 2, WriteMode::Upsert).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap(), 1);
    let tok = sink.prepare_epoch("ep_ord", 2).unwrap();
    let r1 = sink.commit_epoch(&tok).unwrap();
    assert!(!r1.skipped_duplicate);
    assert_eq!(r1.physical_rows_written, 1);
    let r2 = sink.commit_epoch(&tok).unwrap();
    assert!(r2.skipped_duplicate);
    assert_eq!(r2.physical_rows_written, 0);
    assert_eq!(bulk_calls.load(Ordering::SeqCst), 1, "idempotent replay must not re-POST _bulk");
    let sent = &bulk_bodies.lock().unwrap()[0];
    assert!(sent.contains("99.5") && !sent.contains("ignored"), "expected partial update omitting 'name': {sent}");

    // 4) create_index 400 checks only first 64 KiB for resource_already_exists
    let mut cfg400 = cfg;
    cfg400.index = Some("big400".into());
    let tid400 = TableId::new("elasticsearch", "big400");
    let mut sink400 = ElasticsearchSink::from_config(&cfg400, &tid400, &["id".into()], 1).unwrap();
    let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    assert!(sink400.apply_plan(&tid400, &TableSchemaPlan::CreateTable { schema: sc, pk_columns: vec!["id".into()] }).is_err());
}
