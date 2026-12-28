#![cfg(all(feature = "formats", feature = "kafka"))]
#![forbid(unsafe_code)]

//! Deterministic Offline Mock-HTTP Test Suite for Wave B3 Kafka Schema Registry:
//! - Cached sync HTTP client (`get_by_id`, `get_latest`, `register_schema`, `list_subjects`, failover, auth)
//! - Pure Safe-Rust Avro binary codec (all primitives, nullable unions, logical types, complex JSON)
//! - Pure Safe-Rust `.proto` text schema compiler + Confluent message-index array (`[0x00]` & multi-index)
//! - Unified 5-byte wire framing (`AVRO`, `PROTOBUF`, `JSON` / `CdcJson`) + 1-bit `dlq_mask` isolation
//! - Sink `auto_register` + zero-HTTP hot path + live `check_sr_doctor` / `run_doctor_checks`.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringViewArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    parse_job_yaml_expanded, ChangelogBatch, DoctorCheck, DoctorStatus, RedactedString, RowKind,
    SchemaRegistryAuthMode, SchemaRegistryConfig, SchemaRegistrySubjectStrategy,
    SchemaRegistryType,
};
use deltaring_connectors::formats::proto_text::{
    compile_proto_text_to_codec, compile_proto_text_to_descriptor, decode_message_indexes,
    encode_message_indexes, find_message_index, resolve_message_by_index,
};
use deltaring_connectors::formats::schema_registry::{check_sr_doctor, subject_name};
use deltaring_connectors::formats::sr_codec::{parse_wire_header, write_wire_header};
use deltaring_connectors::{
    run_doctor_checks, AvroWireCodec, SchemaRegistryClient, SchemaRegistryCodec, StreamFormatCodec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use serde_json::{json, Value};

#[derive(Clone)]
struct StoredSchema {
    id: u32,
    schema_type: String,
    schema: String,
}

struct MockSrState {
    next_id: AtomicU32,
    by_id: Mutex<HashMap<u32, StoredSchema>>,
    subjects: Mutex<HashMap<String, Vec<u32>>>,
    get_by_id_hits: AtomicUsize,
    get_by_id_per_id: Mutex<HashMap<u32, usize>>,
    get_latest_hits: AtomicUsize,
    register_hits: AtomicUsize,
    list_subjects_hits: AtomicUsize,
    required_auth: Mutex<Option<String>>,
    force_503: AtomicBool,
    force_status: Mutex<Option<u16>>,
    custom_500_body: Mutex<Option<String>>,
    stop: AtomicBool,
}

struct MockSrServer {
    addr: String,
    state: Arc<MockSrState>,
    handle: Option<JoinHandle<()>>,
}

impl MockSrServer {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock SR");
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(MockSrState {
            next_id: AtomicU32::new(1),
            by_id: Mutex::new(HashMap::new()),
            subjects: Mutex::new(HashMap::new()),
            get_by_id_hits: AtomicUsize::new(0),
            get_by_id_per_id: Mutex::new(HashMap::new()),
            get_latest_hits: AtomicUsize::new(0),
            register_hits: AtomicUsize::new(0),
            list_subjects_hits: AtomicUsize::new(0),
            required_auth: Mutex::new(None),
            force_503: AtomicBool::new(false),
            force_status: Mutex::new(None),
            custom_500_body: Mutex::new(None),
            stop: AtomicBool::new(false),
        });
        let st = Arc::clone(&state);
        let handle = thread::spawn(move || {
            for conn in listener.incoming() {
                if st.stop.load(Ordering::Relaxed) {
                    break;
                }
                if let Ok(stream) = conn {
                    handle_http_conn(stream, &st);
                }
            }
        });
        Self { addr, state, handle: Some(handle) }
    }

    fn url(&self) -> &str {
        &self.addr
    }

    fn set_required_auth(&self, hdr: Option<&str>) {
        *self.state.required_auth.lock().unwrap() = hdr.map(str::to_string);
    }

    fn set_force_503(&self, v: bool) {
        self.state.force_503.store(v, Ordering::Relaxed);
    }

    fn set_force_status(&self, code: Option<u16>) {
        *self.state.force_status.lock().unwrap() = code;
    }

    fn set_custom_500_body(&self, body: Option<String>) {
        *self.state.custom_500_body.lock().unwrap() = body;
    }

    fn seed_schema(&self, subject: Option<&str>, id: u32, schema_type: &str, schema: &str) {
        let cur = self.state.next_id.load(Ordering::Relaxed);
        if id >= cur {
            self.state.next_id.store(id + 1, Ordering::Relaxed);
        }
        self.state.by_id.lock().unwrap().insert(
            id,
            StoredSchema { id, schema_type: schema_type.into(), schema: schema.into() },
        );
        if let Some(subj) = subject {
            self.state.subjects.lock().unwrap().entry(subj.into()).or_default().push(id);
        }
    }

    fn get_by_id_hits_for(&self, id: u32) -> usize {
        self.state.get_by_id_per_id.lock().unwrap().get(&id).copied().unwrap_or(0)
    }

    fn register_hits(&self) -> usize {
        self.state.register_hits.load(Ordering::Relaxed)
    }

    fn list_subjects_hits(&self) -> usize {
        self.state.list_subjects_hits.load(Ordering::Relaxed)
    }
}

impl Drop for MockSrServer {
    fn drop(&mut self) {
        self.state.stop.store(true, Ordering::Relaxed);
        let host_port = self.addr.trim_start_matches("http://");
        let _ = TcpStream::connect(host_port);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_http_conn(mut stream: TcpStream, st: &MockSrState) {
    let mut raw = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = match stream.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        raw.extend_from_slice(&tmp[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head_str = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let mut lines = head_str.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let path = parts.next().unwrap_or("/");
    let mut content_len = 0usize;
    let mut auth_hdr = None;
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_len = v.trim().parse().unwrap_or(0);
            } else if k.eq_ignore_ascii_case("authorization") {
                auth_hdr = Some(v.trim().to_string());
            }
        }
    }
    while raw.len() < header_end + content_len {
        let n = match stream.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        raw.extend_from_slice(&tmp[..n]);
    }
    let body = &raw[header_end..(header_end + content_len).min(raw.len())];

    let (status, resp_body) = if let Some(ref custom) = *st.custom_500_body.lock().unwrap() {
        (500, custom.clone())
    } else if let Some(code) = *st.force_status.lock().unwrap() {
        (code, format!(r#"{{"error_code":{code},"message":"forced status {code}"}}"#))
    } else if st.force_503.load(Ordering::Relaxed) {
        (503, r#"{"error_code":50001,"message":"backend unavailable"}"#.to_string())
    } else if let Some(ref want) = *st.required_auth.lock().unwrap() {
        if auth_hdr.as_deref() != Some(want.as_str()) {
            (401, r#"{"error_code":401,"message":"unauthorized"}"#.to_string())
        } else {
            dispatch_sr_req(method, path, body, st)
        }
    } else {
        dispatch_sr_req(method, path, body, st)
    };
    let reason = match status {
        200 => "OK",
        401 => "Unauthorized",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        resp_body.len(),
        resp_body
    );
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

fn dispatch_sr_req(method: &str, path: &str, body: &[u8], st: &MockSrState) -> (u16, String) {
    if method == "GET" && path == "/subjects" {
        st.list_subjects_hits.fetch_add(1, Ordering::Relaxed);
        let mut names: Vec<String> = st.subjects.lock().unwrap().keys().cloned().collect();
        names.sort();
        return (200, serde_json::to_string(&names).unwrap());
    }
    if method == "GET" && path.starts_with("/schemas/ids/") {
        st.get_by_id_hits.fetch_add(1, Ordering::Relaxed);
        let id: u32 = path.trim_start_matches("/schemas/ids/").parse().unwrap_or(0);
        *st.get_by_id_per_id.lock().unwrap().entry(id).or_insert(0) += 1;
        return match st.by_id.lock().unwrap().get(&id) {
            Some(s) => (200, json!({"schema": s.schema, "schemaType": s.schema_type}).to_string()),
            None => (404, json!({"error_code": 40403, "message": "Schema not found"}).to_string()),
        };
    }
    if method == "GET" && path.starts_with("/subjects/") && path.ends_with("/versions/latest") {
        st.get_latest_hits.fetch_add(1, Ordering::Relaxed);
        let subj = path
            .trim_start_matches("/subjects/")
            .trim_end_matches("/versions/latest");
        let subj_dec = percent_decode(subj);
        let id_opt = st.subjects.lock().unwrap().get(&subj_dec).and_then(|v| v.last().copied());
        return match id_opt.and_then(|id| st.by_id.lock().unwrap().get(&id).cloned()) {
            Some(s) => (
                200,
                json!({"id": s.id, "version": 1, "subject": subj_dec, "schema": s.schema, "schemaType": s.schema_type})
                    .to_string(),
            ),
            None => (404, json!({"error_code": 40401, "message": "Subject not found"}).to_string()),
        };
    }
    if method == "POST" && path.starts_with("/subjects/") && path.ends_with("/versions") {
        st.register_hits.fetch_add(1, Ordering::Relaxed);
        let subj = path.trim_start_matches("/subjects/").trim_end_matches("/versions");
        let subj_dec = percent_decode(subj);
        let req: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        let schema = req.get("schema").and_then(Value::as_str).unwrap_or("").to_string();
        let schema_type = req.get("schemaType").and_then(Value::as_str).unwrap_or("AVRO").to_string();
        let id = st.next_id.fetch_add(1, Ordering::Relaxed);
        st.by_id.lock().unwrap().insert(id, StoredSchema { id, schema_type, schema });
        st.subjects.lock().unwrap().entry(subj_dec).or_default().push(id);
        return (200, json!({"id": id}).to_string());
    }
    (404, r#"{"error_code":404,"message":"route not found"}"#.into())
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn base_sr_cfg(urls: Vec<String>, auto_register: bool) -> SchemaRegistryConfig {
    SchemaRegistryConfig {
        urls,
        auth_mode: SchemaRegistryAuthMode::None,
        user: None,
        password: None,
        token: None,
        subject_strategy: SchemaRegistrySubjectStrategy::TopicName,
        auto_register,
        record_name: None,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 2_000,
        tls: None,
    }
}

fn make_cb(rb: RecordBatch, ts: i64) -> ChangelogBatch {
    let n = rb.num_rows();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, ts, 1, n as u32);
    ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).unwrap())
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8; n]))
}

#[test]
fn avro_binary_roundtrip_all_primitives_logical_unions_and_nested_json() {
    let avro_schema = r#"{
        "type": "record",
        "name": "FullOrder",
        "namespace": "com.acme",
        "fields": [
            {"name": "ok", "type": "boolean"},
            {"name": "i32_val", "type": "int"},
            {"name": "i64_val", "type": "long"},
            {"name": "f32_val", "type": "float"},
            {"name": "f64_val", "type": "double"},
            {"name": "raw_bytes", "type": "bytes"},
            {"name": "label", "type": "string"},
            {"name": "tag4", "type": {"type": "fixed", "name": "Tag4", "size": 4}},
            {"name": "side", "type": {"type": "enum", "name": "Side", "symbols": ["BUY", "SELL", "HOLD"]}},
            {"name": "opt_note", "type": ["null", "string"]},
            {"name": "opt_seq", "type": ["long", "null"]},
            {"name": "order_date", "type": {"type": "int", "logicalType": "date"}},
            {"name": "order_time", "type": {"type": "long", "logicalType": "time-micros"}},
            {"name": "ts_ms", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "ts_us", "type": {"type": "long", "logicalType": "timestamp-micros"}},
            {"name": "price", "type": {"type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2}},
            {"name": "fee", "type": {"type": "fixed", "name": "Dec8", "size": 8, "logicalType": "decimal", "precision": 16, "scale": 4}},
            {"name": "order_uuid", "type": {"type": "string", "logicalType": "uuid"}},
            {"name": "scores", "type": {"type": "array", "items": "int"}},
            {"name": "attrs", "type": {"type": "map", "values": "long"}},
            {"name": "meta", "type": {
                "type": "record",
                "name": "OrderMeta",
                "fields": [
                    {"name": "region", "type": "string"},
                    {"name": "tier", "type": ["null", "int"]}
                ]
            }}
        ]
    }"#;

    let codec = AvroWireCodec::from_schema_json(avro_schema).expect("compile avro");
    assert_eq!(codec.record_name(), "com.acme.FullOrder");
    let schema = codec.arrow_schema();
    assert_eq!(schema.fields().len(), 21);
    assert!(!schema.field(0).is_nullable());
    assert!(schema.field(9).is_nullable());
    assert!(schema.field(10).is_nullable());
    assert_eq!(schema.field(11).data_type(), &DataType::Date32);
    assert_eq!(schema.field(12).data_type(), &DataType::Time64(TimeUnit::Microsecond));
    assert_eq!(schema.field(13).data_type(), &DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))));
    assert_eq!(schema.field(14).data_type(), &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))));
    assert_eq!(schema.field(15).data_type(), &DataType::Decimal128(12, 2));
    assert_eq!(schema.field(16).data_type(), &DataType::Decimal128(16, 4));

    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(BooleanArray::from(vec![true, false])),
            Arc::new(Int32Array::from(vec![i32::MIN, 42])),
            Arc::new(Int64Array::from(vec![i64::MIN, 9_000_000_001])),
            Arc::new(Float32Array::from(vec![1.5f32, -2.25f32])),
            Arc::new(Float64Array::from(vec![123456.789, -0.0001])),
            Arc::new(BinaryViewArray::from(vec![b"\xDE\xAD\xBE\xEF".as_slice(), b"".as_slice()])),
            Arc::new(StringViewArray::from(vec!["BTC-USD", "ETH-USD"])),
            Arc::new(BinaryViewArray::from(vec![b"TAG1".as_slice(), b"TAG2".as_slice()])),
            Arc::new(StringViewArray::from(vec!["BUY", "SELL"])),
            Arc::new(StringViewArray::from(vec![Some("vip"), None])),
            Arc::new(Int64Array::from(vec![None, Some(-77)])),
            Arc::new(Date32Array::from(vec![20_000, -10])),
            Arc::new(Time64MicrosecondArray::from(vec![3_600_123_456, 0])),
            Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_123, 0]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_456, -500]).with_timezone("UTC")),
            Arc::new(Decimal128Array::from(vec![-4_250_075i128, 12_800i128]).with_precision_and_scale(12, 2).unwrap()),
            Arc::new(Decimal128Array::from(vec![123_456_789i128, -5000i128]).with_precision_and_scale(16, 4).unwrap()),
            Arc::new(StringViewArray::from(vec![
                "550e8400-e29b-41d4-a716-446655440000",
                "123e4567-e89b-12d3-a456-426614174000",
            ])),
            Arc::new(StringViewArray::from(vec!["[1,-2,3]", "[]"])),
            Arc::new(StringViewArray::from(vec![r#"{"k":99}"#, "{}"])),
            Arc::new(StringViewArray::from(vec![
                r#"{"region":"us-east","tier":3}"#,
                r#"{"region":"eu-west","tier":null}"#,
            ])),
        ],
    )
    .expect("build avro rb");

    let sr = MockSrServer::start();
    sr.seed_schema(Some("orders-value"), 7, "AVRO", avro_schema);
    let cfg = base_sr_cfg(vec![sr.url().into()], false);
    let (sr_codec, derived) =
        SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Auto, "orders-value", None)
            .expect("build SR avro codec");
    assert_eq!(derived.fields().len(), 21);

    let encoded = sr_codec.encode_batch(&make_cb(rb, 5000), &["label".into()]).expect("encode SR avro");
    assert_eq!(encoded.len(), 2);
    for msg in &encoded {
        let bytes = msg.value.as_deref().unwrap();
        let (sid, _) = parse_wire_header(bytes).expect("5-byte header");
        assert_eq!(sid, 7);
    }

    let recs: Vec<(&[u8], i64)> = encoded.iter().map(|m| (m.value.as_deref().unwrap(), 5000)).collect();
    let dec = sr_codec.decode_batch(&recs, &derived, 1, 1, 2).expect("decode SR avro");
    assert_eq!(dec.batch.num_rows(), 2);
    assert_eq!(dec.batch.dlq_count(), 0);
    let out = &dec.batch.payload;
    assert_eq!(out.column(1).as_any().downcast_ref::<Int32Array>().unwrap().value(0), i32::MIN);
    assert_eq!(out.column(2).as_any().downcast_ref::<Int64Array>().unwrap().value(0), i64::MIN);
    assert_eq!(out.column(7).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), b"TAG1");
    assert_eq!(out.column(8).as_any().downcast_ref::<StringViewArray>().unwrap().value(1), "SELL");
    assert_eq!(out.column(9).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "vip");
    assert!(out.column(9).is_null(1));
    assert!(out.column(10).is_null(0));
    assert_eq!(out.column(10).as_any().downcast_ref::<Int64Array>().unwrap().value(1), -77);
    assert_eq!(out.column(11).as_any().downcast_ref::<Date32Array>().unwrap().value(0), 20_000);
    assert_eq!(out.column(12).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), 3_600_123_456);
    assert_eq!(out.column(14).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(1), -500);
    assert_eq!(out.column(15).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), -4_250_075);
    assert_eq!(out.column(15).as_any().downcast_ref::<Decimal128Array>().unwrap().value(1), 12_800);
    assert_eq!(out.column(16).as_any().downcast_ref::<Decimal128Array>().unwrap().value(1), -5000);
    assert_eq!(
        out.column(17).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        "550e8400-e29b-41d4-a716-446655440000"
    );
    assert_eq!(out.column(18).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "[1,-2,3]");
    assert_eq!(out.column(19).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), r#"{"k":99}"#);
    assert_eq!(
        out.column(20).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        r#"{"region":"us-east","tier":3}"#
    );
    assert_eq!(
        out.column(20).as_any().downcast_ref::<StringViewArray>().unwrap().value(1),
        r#"{"region":"eu-west","tier":null}"#
    );
}

#[test]
fn protobuf_text_parse_5byte_header_and_message_index_roundtrip() {
    let proto_src = r#"
        syntax = "proto3";
        package acme.market;
        // Top-level comment
        /* Multi-line
           block comment */
        enum Side {
            BUY = 0;
            SELL = 1;
        }
        message Order {
            int64 id = 1;
            string symbol = 2;
            double amount = 3;
            optional sint32 delta = 4;
            Side side = 5;
            repeated string notes = 6;
            message Fill {
                int64 fill_id = 1;
                double qty = 2;
                string venue = 3;
            }
        }
        message Heartbeat {
            uint64 seq = 1;
        }
    "#;

    // 1) Message-index array encoding/decoding ([0x00] single-byte fast path + multi-index)
    let mut b0 = Vec::new();
    encode_message_indexes(&[0], &mut b0).unwrap();
    assert_eq!(b0, vec![0x00]);
    assert_eq!(decode_message_indexes(&b0).unwrap(), (vec![0], 1));

    let mut b_nested = Vec::new();
    encode_message_indexes(&[0, 0], &mut b_nested).unwrap();
    assert_eq!(b_nested, vec![0x04, 0x00, 0x00]);
    assert_eq!(decode_message_indexes(&b_nested).unwrap(), (vec![0, 0], 3));

    let mut b_multi = Vec::new();
    encode_message_indexes(&[1, 2, 0], &mut b_multi).unwrap();
    assert_eq!(decode_message_indexes(&b_multi).unwrap(), (vec![1, 2, 0], b_multi.len()));
    assert!(decode_message_indexes(&[0x80]).is_err());

    // 2) Descriptor compilation & nested message resolution
    let desc = compile_proto_text_to_descriptor(proto_src, "market.proto").expect("compile proto");
    assert_eq!(resolve_message_by_index(&desc, &[0]).unwrap(), "acme.market.Order");
    assert_eq!(resolve_message_by_index(&desc, &[0, 0]).unwrap(), "acme.market.Order.Fill");
    assert_eq!(resolve_message_by_index(&desc, &[1]).unwrap(), "acme.market.Heartbeat");
    assert_eq!(find_message_index(&desc, Some("Order.Fill")).unwrap(), ("acme.market.Order.Fill".into(), vec![0, 0]));

    let (_, order_schema, idxs) = compile_proto_text_to_codec(proto_src, None).expect("default codec");
    assert_eq!(idxs, vec![0]);
    assert_eq!(order_schema.fields().len(), 6);

    // 3) Full SchemaRegistryCodec 5-byte + [0x00] fast-path round-trip (Order) AND nested [0, 0] (Order.Fill)
    let sr = MockSrServer::start();
    sr.seed_schema(Some("orders-value"), 11, "PROTOBUF", proto_src);

    let cfg_order = base_sr_cfg(vec![sr.url().into()], false);
    let (order_codec, s_ord) =
        SchemaRegistryCodec::from_config(&cfg_order, SchemaRegistryType::Protobuf, "orders-value", None)
            .expect("build SR proto codec");
    let ord_rb = RecordBatch::try_new(
        Arc::clone(&s_ord),
        vec![
            Arc::new(Int64Array::from(vec![101, 102])),
            Arc::new(StringViewArray::from(vec!["NVDA", "MSFT"])),
            Arc::new(Float64Array::from(vec![880.5, 420.25])),
            Arc::new(Int32Array::from(vec![Some(-15), Some(7)])),
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(StringViewArray::from(vec![Some(r#"["fast"]"#), None])),
        ],
    )
    .unwrap();
    let enc = order_codec.encode_batch(&make_cb(ord_rb, 7000), &["id".into()]).expect("encode SR proto");
    assert_eq!(enc.len(), 2);
    let wire0 = enc[0].value.as_deref().unwrap();
    assert_eq!(&wire0[0..6], &[0x00, 0, 0, 0, 11, 0x00]); // 5B header + single-byte [0x00] index fast path
    let recs: Vec<(&[u8], i64)> = enc.iter().map(|m| (m.value.as_deref().unwrap(), 7000)).collect();
    let dec = order_codec.decode_batch(&recs, &s_ord, 1, 1, 1).expect("decode SR proto");
    assert_eq!(dec.batch.num_rows(), 2);
    assert_eq!(dec.batch.dlq_count(), 0);
    assert_eq!(dec.batch.payload.column(3).as_any().downcast_ref::<Int32Array>().unwrap().value(0), -15);
    assert_eq!(dec.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(1), "MSFT");
    let notes_col = dec.batch.payload.column(5).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(notes_col.value(0), r#"["fast"]"#);
    assert_eq!(notes_col.value(1), "[]");

    // Nested Order.Fill using record_name="Order.Fill" -> multi-index [0, 0]
    let mut cfg_fill = base_sr_cfg(vec![sr.url().into()], false);
    cfg_fill.record_name = Some("Order.Fill".into());
    let (fill_codec, s_fill) =
        SchemaRegistryCodec::from_config(&cfg_fill, SchemaRegistryType::Auto, "orders-value", None)
            .expect("build nested proto codec");
    let fill_rb = RecordBatch::try_new(
        Arc::clone(&s_fill),
        vec![
            Arc::new(Int64Array::from(vec![5001])),
            Arc::new(Float64Array::from(vec![12.5])),
            Arc::new(StringViewArray::from(vec!["NASDAQ"])),
        ],
    )
    .unwrap();
    let f_enc = fill_codec.encode_batch(&make_cb(fill_rb, 7100), &["fill_id".into()]).unwrap();
    let fw = f_enc[0].value.as_deref().unwrap();
    assert_eq!(&fw[0..8], &[0x00, 0, 0, 0, 11, 0x04, 0x00, 0x00]);
    let f_dec = fill_codec.decode_batch(&[(fw, 7100)], &s_fill, 1, 1, 2).unwrap();
    assert_eq!(f_dec.batch.num_rows(), 1);
    assert_eq!(f_dec.batch.dlq_count(), 0);
    assert_eq!(f_dec.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "NASDAQ");
}

#[test]
fn json_schema_5byte_header_flat_and_cdc_roundtrip() {
    let sr = MockSrServer::start();
    let flat_schema = r#"{
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "Payment",
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "amount": {"type": "number"},
            "paid": {"type": "boolean"},
            "note": {"type": ["string", "null"]}
        },
        "required": ["id", "amount", "paid"]
    }"#;
    sr.seed_schema(Some("payments-value"), 21, "JSON", flat_schema);

    let cfg = base_sr_cfg(vec![sr.url().into()], false);
    let (codec, schema) =
        SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Auto, "payments-value", None)
            .expect("build SR JSON Schema codec");
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        schema
            .fields()
            .iter()
            .map(|f| -> Arc<dyn Array> {
                match f.name().as_str() {
                    "id" => Arc::new(Int64Array::from(vec![1, 2])),
                    "amount" => Arc::new(Float64Array::from(vec![19.99, 42.5])),
                    "paid" => Arc::new(BooleanArray::from(vec![true, false])),
                    "note" => Arc::new(StringViewArray::from(vec![Some("ok"), None])),
                    _ => unreachable!(),
                }
            })
            .collect(),
    )
    .unwrap();
    let enc = codec.encode_batch(&make_cb(rb, 8000), &["id".into()]).expect("encode JSON Schema");
    assert_eq!(enc.len(), 2);
    assert_eq!(&enc[0].value.as_deref().unwrap()[0..5], &[0x00, 0, 0, 0, 21]);
    let recs: Vec<(&[u8], i64)> = enc.iter().map(|m| (m.value.as_deref().unwrap(), 8000)).collect();
    let dec = codec.decode_batch(&recs, &schema, 1, 1, 1).expect("decode JSON Schema");
    assert_eq!(dec.batch.num_rows(), 2);
    assert_eq!(dec.batch.dlq_count(), 0);

    // CDC JSON Schema auto-detection (+I / -U / +U / -D preservation)
    let cdc_schema = r#"{
        "type": "object",
        "properties": {
            "op": {"type": "string"},
            "before": {"type": ["object", "null"]},
            "after": {
                "type": ["object", "null"],
                "properties": {"id": {"type": "integer"}, "name": {"type": "string"}},
                "required": ["id", "name"]
            },
            "ts_ms": {"type": "integer"}
        }
    }"#;
    sr.seed_schema(Some("cdc-value"), 22, "JSON", cdc_schema);
    let (cdc_codec, cdc_s) =
        SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::JsonSchema, "cdc-value", None)
            .expect("build SR CDC JSON codec");
    let mut m_del = Vec::new();
    write_wire_header(&mut m_del, 22);
    m_del.extend_from_slice(br#"{"op":"d","before":{"id":9,"name":"gone"},"after":null,"ts_ms":8100}"#);
    let cdc_dec = cdc_codec.decode_batch(&[(m_del.as_slice(), 8100)], &cdc_s, 1, 1, 2).unwrap();
    assert_eq!(cdc_dec.batch.num_rows(), 1);
    assert_eq!(cdc_dec.batch.dlq_count(), 0);
    assert_eq!(cdc_dec.row_kinds.as_ref().unwrap()[0], RowKind::Delete as u8);
    assert_eq!(cdc_dec.batch.z_weights.as_ref().unwrap()[0], -1);
}

#[test]
fn schema_id_immutable_caching_exact_one_http_call_across_1000_messages() {
    let sr = MockSrServer::start();
    let avro_v1 = r#"{"type":"record","name":"Tick","fields":[{"name":"id","type":"long"},{"name":"px","type":"double"}]}"#;
    let avro_v2 = r#"{"type":"record","name":"Tick","fields":[{"name":"id","type":"long"},{"name":"px","type":"double"},{"name":"venue","type":["null","string"]}]}"#;
    sr.seed_schema(Some("ticks-value"), 1, "AVRO", avro_v1);
    // Schema ID 42 is NOT the subject's latest; reader must resolve it via GET /schemas/ids/42 ONCE!
    sr.seed_schema(None, 42, "AVRO", avro_v2);

    let cfg = base_sr_cfg(vec![sr.url().into()], false);
    let explicit = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("px", DataType::Float64, false),
        Field::new("venue", DataType::Utf8View, true),
    ]));
    let (sr_codec, _) = SchemaRegistryCodec::from_config(
        &cfg,
        SchemaRegistryType::Avro,
        "ticks-value",
        Some(Arc::clone(&explicit)),
    )
    .expect("build SR codec");

    let avro2 = AvroWireCodec::from_schema_json(avro_v2).unwrap();
    let one_rb = RecordBatch::try_new(
        Arc::clone(&explicit),
        vec![
            Arc::new(Int64Array::from(vec![777])),
            Arc::new(Float64Array::from(vec![101.25])),
            Arc::new(StringViewArray::from(vec![Some("CME")])),
        ],
    )
    .unwrap();
    let raw_payload = avro2.encode_batch(&make_cb(one_rb, 9000), &[]).unwrap().pop().unwrap().value.unwrap();
    let mut framed = Vec::with_capacity(5 + raw_payload.len());
    write_wire_header(&mut framed, 42);
    framed.extend_from_slice(&raw_payload);

    let msgs: Vec<(&[u8], i64)> = (0..1_000).map(|i| (framed.as_slice(), 9000 + i)).collect();
    let dec = sr_codec.decode_batch(&msgs, &explicit, 1, 1, 1).expect("decode 1000 cached msgs");
    assert_eq!(dec.batch.num_rows(), 1_000);
    assert_eq!(dec.batch.dlq_count(), 0);
    assert_eq!(sr.get_by_id_hits_for(42), 1, "expected EXACTLY 1 HTTP GET /schemas/ids/42 across 1,000 messages");

    // Verify client.get_by_id(42) directly 1,000 more times hits cache with 0 additional HTTP calls
    for _ in 0..1_000 {
        assert_eq!(sr_codec.client().get_by_id(42).unwrap().id, 42);
    }
    assert_eq!(sr.get_by_id_hits_for(42), 1);

    // Mixed v1 (id=1, no venue col) + v2 (id=42, has venue col) interleaved in one decode_batch
    let avro1 = AvroWireCodec::from_schema_json(avro_v1).unwrap();
    let v1_rb = RecordBatch::try_new(
        avro1.arrow_schema(),
        vec![Arc::new(Int64Array::from(vec![111])), Arc::new(Float64Array::from(vec![50.5]))],
    )
    .unwrap();
    let raw_v1 = avro1.encode_batch(&make_cb(v1_rb, 9001), &[]).unwrap().pop().unwrap().value.unwrap();
    let mut framed_v1 = Vec::with_capacity(5 + raw_v1.len());
    write_wire_header(&mut framed_v1, 1);
    framed_v1.extend_from_slice(&raw_v1);
    let mixed = sr_codec
        .decode_batch(&[(framed_v1.as_slice(), 9001), (framed.as_slice(), 9002)], &explicit, 1, 1, 2)
        .expect("mixed v1+v2 avro evolution batch");
    assert_eq!(mixed.batch.num_rows(), 2);
    assert_eq!(mixed.batch.dlq_count(), 0);
    assert_eq!(mixed.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 111);
    assert!(mixed.batch.payload.column(2).is_null(0));
    assert_eq!(mixed.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(1), "CME");
}

#[test]
fn sink_auto_register_and_zero_http_hot_path_encoding() {
    let sr = MockSrServer::start();
    let cfg = base_sr_cfg(vec![sr.url().into()], true);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("price", DataType::Decimal128(10, 2), false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 11])),
            Arc::new(StringViewArray::from(vec![Some("alpha"), None])),
            Arc::new(Decimal128Array::from(vec![12345, -500]).with_precision_and_scale(10, 2).unwrap()),
        ],
    )
    .unwrap();
    let cb = make_cb(rb, 10_000);

    // Lazy sink auto_register with explicit_schema = None (learns Arrow schema on 1st batch)
    let (sink_codec, _) =
        SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Avro, "auto-orders-value", None)
            .expect("build auto_register sink codec");
    assert_eq!(sink_codec.cached_sink_schema_id(), None);
    assert_eq!(sr.register_hits(), 0);

    let mut last_encoded = Vec::new();
    for _ in 0..50 {
        last_encoded = sink_codec.encode_batch(&cb, &["id".into()]).expect("encode batch");
    }
    assert_eq!(sr.register_hits(), 1, "sink must register subject ONCE and cache schema_id");
    let reg_id = sink_codec.cached_sink_schema_id().expect("cached id");
    assert_eq!(parse_wire_header(last_encoded[0].value.as_deref().unwrap()).unwrap().0, reg_id);

    // Fresh reader (auto_register=false) reads back the auto-registered schema & payloads cleanly
    let reader_cfg = base_sr_cfg(vec![sr.url().into()], false);
    let (reader, derived) =
        SchemaRegistryCodec::from_config(&reader_cfg, SchemaRegistryType::Auto, "auto-orders-value", None)
            .expect("build reader");
    let recs: Vec<(&[u8], i64)> = last_encoded.iter().map(|m| (m.value.as_deref().unwrap(), 10_000)).collect();
    let rt = reader.decode_batch(&recs, &derived, 1, 1, 2).expect("decode roundtrip");
    assert_eq!(rt.batch.num_rows(), 2);
    assert_eq!(rt.batch.dlq_count(), 0);
    assert_eq!(rt.batch.payload.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap().value(1), -500);

    // Also verify auto_register round-trip for Protobuf and JSON Schema sinks
    let simple_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8View, true),
    ]));
    let simple_rb = RecordBatch::try_new(
        Arc::clone(&simple_schema),
        vec![Arc::new(Int64Array::from(vec![42])), Arc::new(StringViewArray::from(vec![Some("hello")]))],
    )
    .unwrap();
    let simple_cb = make_cb(simple_rb, 10_500);
    for (subj, sty) in [("auto-pb-value", SchemaRegistryType::Protobuf), ("auto-js-value", SchemaRegistryType::JsonSchema)] {
        let (sc, _) = SchemaRegistryCodec::from_config(&cfg, sty, subj, None).expect("auto sink");
        let enc = sc.encode_batch(&simple_cb, &["id".into()]).expect("encode auto sink");
        let (rc, ds) = SchemaRegistryCodec::from_config(&reader_cfg, SchemaRegistryType::Auto, subj, None).expect("auto reader");
        let dec = rc.decode_batch(&[(enc[0].value.as_deref().unwrap(), 10_500)], &ds, 1, 1, 3).expect("decode auto");
        assert_eq!(dec.batch.num_rows(), 1);
        assert_eq!(dec.batch.dlq_count(), 0);
    }
    assert_eq!(sr.register_hits(), 3);
}

#[test]
fn malformed_magic_truncated_varint_overflow_and_404_dlq_isolation() {
    let sr = MockSrServer::start();
    let avro_schema = r#"{
        "type": "record",
        "name": "StrictRow",
        "fields": [
            {"name": "id", "type": "long"},
            {"name": "amt", "type": {"type": "bytes", "logicalType": "decimal", "precision": 5, "scale": 2}},
            {"name": "flag", "type": "boolean"}
        ]
    }"#;
    sr.seed_schema(Some("strict-value"), 5, "AVRO", avro_schema);
    let cfg = base_sr_cfg(vec![sr.url().into()], false);
    let (codec, schema) =
        SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Avro, "strict-value", None)
            .expect("build strict codec");

    let valid_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Decimal128Array::from(vec![12345]).with_precision_and_scale(5, 2).unwrap()),
            Arc::new(BooleanArray::from(vec![true])),
        ],
    )
    .unwrap();
    let valid_wire = codec.encode_batch(&make_cb(valid_rb, 100), &[]).unwrap().pop().unwrap().value.unwrap();

    let mut bad_magic = valid_wire.clone();
    bad_magic[0] = 0x01;
    let short_hdr = vec![0x00, 0x00, 0x05];
    let mut unknown_404 = valid_wire.clone();
    unknown_404[1..5].copy_from_slice(&9999u32.to_be_bytes());
    let mut trunc_varint = Vec::new();
    write_wire_header(&mut trunc_varint, 5);
    trunc_varint.extend_from_slice(&[0x80, 0x80, 0x80]); // unterminated varint
    // Decimal precision overflow: id=2 (zz=4), bytes len=4 (zz=8), value=999_999 (0x000F423F >= 10^5), flag=1
    let mut dec_overflow = Vec::new();
    write_wire_header(&mut dec_overflow, 5);
    dec_overflow.extend_from_slice(&[0x04, 0x08, 0x00, 0x0F, 0x42, 0x3F, 0x01]);
    // Invalid boolean byte 0x02
    let mut bad_bool = valid_wire.clone();
    *bad_bool.last_mut().unwrap() = 0x02;

    let batch = codec
        .decode_batch(
            &[
                (valid_wire.as_slice(), 100),
                (bad_magic.as_slice(), 101),
                (short_hdr.as_slice(), 102),
                (unknown_404.as_slice(), 103),
                (trunc_varint.as_slice(), 104),
                (dec_overflow.as_slice(), 105),
                (bad_bool.as_slice(), 106),
                (valid_wire.as_slice(), 107),
            ],
            &schema,
            1,
            1,
            1,
        )
        .expect("decode mixed batch never fails");
    assert_eq!(batch.batch.num_rows(), 8);
    assert_eq!(batch.batch.dlq_count(), 6);
    assert!(batch.batch.is_row_valid(0));
    for r in 1..=6 {
        assert!(!batch.batch.is_row_valid(r), "row {r} must be DLQ-isolated");
    }
    assert!(batch.batch.is_row_valid(7));
    assert_eq!(batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(7), 1);

    // Narrowing i64 -> i32 overflow isolation
    let narrow_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("amt", DataType::Decimal128(5, 2), true),
        Field::new("flag", DataType::Boolean, true),
    ]));
    let big_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![i64::from(i32::MAX) + 100])),
            Arc::new(Decimal128Array::from(vec![100]).with_precision_and_scale(5, 2).unwrap()),
            Arc::new(BooleanArray::from(vec![true])),
        ],
    )
    .unwrap();
    let big_wire = codec.encode_batch(&make_cb(big_rb, 200), &[]).unwrap().pop().unwrap().value.unwrap();
    let narrow_out = codec.decode_batch(&[(big_wire.as_slice(), 200)], &narrow_schema, 1, 1, 2).unwrap();
    assert_eq!(narrow_out.batch.num_rows(), 1);
    assert_eq!(narrow_out.batch.dlq_count(), 1);

    // Protobuf & JSON Schema DLQ isolation (bad magic, 404, truncated message-index varint, empty JSON)
    sr.seed_schema(Some("pb-dlq-value"), 15, "PROTOBUF", "syntax = \"proto2\"; message M { required int64 id = 1; optional string s = 2 [default = \"x\"]; oneof ext { string note = 3; } map<string, int64> kv = 4; }");
    let (pb_codec, pb_sch) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Protobuf, "pb-dlq-value", None).unwrap();
    let pb_ok = pb_codec.encode_batch(
        &make_cb(RecordBatch::try_new(Arc::clone(&pb_sch), vec![Arc::new(Int64Array::from(vec![9])), Arc::new(StringViewArray::from(vec![Some("ok")])), Arc::new(StringViewArray::from(vec![Some("n")])), Arc::new(BinaryViewArray::from(vec![None::<&[u8]>]))]).unwrap(), 300),
        &[],
    ).unwrap().pop().unwrap().value.unwrap();
    let mut pb_trunc_idx = Vec::new();
    write_wire_header(&mut pb_trunc_idx, 15);
    pb_trunc_idx.push(0x80); // truncated message-index varint
    let mut pb_oob_idx = Vec::new();
    write_wire_header(&mut pb_oob_idx, 15);
    encode_message_indexes(&[9], &mut pb_oob_idx).unwrap();
    let pb_res = pb_codec.decode_batch(&[(pb_ok.as_slice(), 300), (pb_trunc_idx.as_slice(), 301), (pb_oob_idx.as_slice(), 302), (unknown_404.as_slice(), 303)], &pb_sch, 1, 1, 3).unwrap();
    assert_eq!(pb_res.batch.num_rows(), 4);
    assert_eq!(pb_res.batch.dlq_count(), 3);
    assert!(pb_res.batch.is_row_valid(0));

    sr.seed_schema(Some("js-dlq-value"), 16, "JSON", r#"{"type":"object","properties":{"id":{"type":"integer"}}}"#);
    let (js_codec, js_sch) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::JsonSchema, "js-dlq-value", None).unwrap();
    let mut js_ok = Vec::new(); write_wire_header(&mut js_ok, 16); js_ok.extend_from_slice(br#"{"id":7}"#);
    let mut js_empty = Vec::new(); write_wire_header(&mut js_empty, 16);
    let mut js_bad = Vec::new(); write_wire_header(&mut js_bad, 16); js_bad.extend_from_slice(br#"{"id":"not_int"}"#);
    let js_res = js_codec.decode_batch(&[(js_ok.as_slice(), 400), (js_empty.as_slice(), 401), (js_bad.as_slice(), 402), (bad_magic.as_slice(), 403)], &js_sch, 1, 1, 4).unwrap();
    assert_eq!(js_res.batch.num_rows(), 4);
    assert_eq!(js_res.batch.dlq_count(), 3);
    assert!(js_res.batch.is_row_valid(0));
}

#[test]
fn multi_url_failover_auth_subject_strategies_and_live_doctor() {
    assert_eq!(subject_name(SchemaRegistrySubjectStrategy::TopicName, "orders", None).unwrap(), "orders-value");
    assert_eq!(
        subject_name(SchemaRegistrySubjectStrategy::RecordName, "orders", Some("com.acme.Order")).unwrap(),
        "com.acme.Order"
    );
    assert_eq!(
        subject_name(SchemaRegistrySubjectStrategy::TopicRecordName, "orders", Some("com.acme.Order")).unwrap(),
        "orders-com.acme.Order"
    );
    assert!(subject_name(SchemaRegistrySubjectStrategy::RecordName, "orders", None).is_err());

    let bad_sr = MockSrServer::start();
    bad_sr.set_force_503(true);
    let good_sr = MockSrServer::start();
    good_sr.set_required_auth(Some("Bearer ephem_sr_token_99"));
    good_sr.seed_schema(Some("orders-value"), 1, "AVRO", r#"{"type":"record","name":"O","fields":[{"name":"id","type":"long"}]}"#);

    let mut cfg = base_sr_cfg(vec![bad_sr.url().into(), good_sr.url().into()], false);
    cfg.auth_mode = SchemaRegistryAuthMode::Bearer;
    cfg.token = Some(RedactedString::new("ephem_sr_token_99"));

    let client = SchemaRegistryClient::from_config(&cfg).expect("build failover client");
    let subjects = client.list_subjects().expect("failover list_subjects");
    assert_eq!(subjects, vec!["orders-value".to_string()]);
    assert_eq!(good_sr.list_subjects_hits(), 1);

    // Basic auth verification (base64("sr_user:ephem_sr_pass") == "c3JfdXNlcjplcGhlbV9zcl9wYXNz")
    let basic_sr = MockSrServer::start();
    basic_sr.set_required_auth(Some("Basic c3JfdXNlcjplcGhlbV9zcl9wYXNz"));
    basic_sr.seed_schema(Some("basic-value"), 1, "AVRO", r#"{"type":"record","name":"B","fields":[{"name":"id","type":"long"}]}"#);
    let mut basic_cfg = base_sr_cfg(vec![basic_sr.url().into()], false);
    basic_cfg.auth_mode = SchemaRegistryAuthMode::Basic;
    basic_cfg.user = Some("sr_user".into());
    basic_cfg.password = Some(RedactedString::new("ephem_sr_pass"));
    assert_eq!(SchemaRegistryClient::from_config(&basic_cfg).unwrap().list_subjects().unwrap(), vec!["basic-value".to_string()]);

    // Doctor check: existing subject PASS, missing subject with auto_register=false FAIL, with auto_register=true PASS
    let scrub = |s: String| s.replace("ephem_sr_token_99", "***");
    let mut checks: Vec<DoctorCheck> = Vec::new();
    check_sr_doctor("source", &cfg, &["orders".into(), "missing_topic".into()], &mut checks, &scrub);
    assert_eq!(checks[0].status, DoctorStatus::Pass);
    assert_eq!(checks[1].status, DoctorStatus::Pass);
    assert_eq!(checks[2].status, DoctorStatus::Fail);
    assert!(checks[2].fix_sql.as_deref().unwrap_or("").contains("auto_register"));

    let mut auto_cfg = cfg.clone();
    auto_cfg.auto_register = true;
    let mut auto_checks = Vec::new();
    check_sr_doctor("sink", &auto_cfg, &["missing_topic".into()], &mut auto_checks, &scrub);
    assert!(auto_checks.iter().all(|c| c.status == DoctorStatus::Pass));

    // Auth failure in doctor
    let mut bad_auth_cfg = cfg.clone();
    bad_auth_cfg.token = Some(RedactedString::new("wrong_ephem_tok"));
    let mut auth_checks = Vec::new();
    check_sr_doctor("source", &bad_auth_cfg, &["orders".into()], &mut auth_checks, &scrub);
    assert_eq!(auth_checks.len(), 1);
    assert_eq!(auth_checks[0].status, DoctorStatus::Fail);
    assert!(auth_checks[0].detail.contains("401"));

    // End-to-end run_doctor_checks exercises kafka::sr_wiring::check_kafka_sr_doctor
    let tmp_ckpt = std::env::temp_dir().join(format!("dr_sr_doctor_{}", std::process::id()));
    let yaml = format!(
        r#"
version: 1
name: sr_doctor_e2e
read_mode: snapshot_then_cdc
write_mode: append
source:
  kind: kafka
  brokers: ["127.0.0.1:1"]
  topics: ["orders"]
  connect_timeout_ms: 200
  io_timeout_ms: 200
  schema_registry:
    urls: ["{}"]
    auth_mode: bearer
    token: ephem_sr_token_99
  format:
    type: schema_registry
    schema_type: avro
sink:
  kind: kafka
  brokers: ["127.0.0.1:1"]
  topic: "missing_sink_topic"
  connect_timeout_ms: 200
  io_timeout_ms: 200
  schema_registry:
    urls: ["{}"]
    auth_mode: bearer
    token: ephem_sr_token_99
    auto_register: false
  format:
    type: schema_registry
    schema_type: avro
state:
  checkpoint_dir: "{}"
"#,
        good_sr.url(),
        good_sr.url(),
        tmp_ckpt.display().to_string().replace('\\', "/"),
    );
    let spec = parse_job_yaml_expanded(&yaml).expect("parse doctor yaml");
    let report = run_doctor_checks(&spec);
    let _ = std::fs::remove_dir_all(&tmp_ckpt);
    assert!(report
        .checks
        .iter()
        .any(|c| c.name == "source.kafka.schema_registry" && c.status == DoctorStatus::Pass));
    assert!(report
        .checks
        .iter()
        .any(|c| c.name == "source.kafka.schema_registry.subject.orders-value" && c.status == DoctorStatus::Pass));
    assert!(report.checks.iter().any(|c| {
        c.name == "sink.kafka.schema_registry.subject.missing_sink_topic-value"
            && c.status == DoctorStatus::Fail
    }));
}

#[test]
fn deterministic_fuzz_sr_codecs_never_panic() {
    let sr = MockSrServer::start();
    sr.seed_schema(Some("a-value"), 1, "AVRO", r#"{"type":"record","name":"A","fields":[{"name":"id","type":"long"},{"name":"s","type":["null","string"]}]}"#);
    sr.seed_schema(Some("p-value"), 2, "PROTOBUF", "syntax = \"proto3\"; message P { int64 id = 1; string s = 2; }");
    sr.seed_schema(Some("j-value"), 3, "JSON", r#"{"type":"object","properties":{"id":{"type":"integer"},"s":{"type":"string"}}}"#);

    let cfg = base_sr_cfg(vec![sr.url().into()], false);
    let mut seed = 0xD1B5_4A32_D192_ED03u64;
    for (subj, sid) in [("a-value", 1u32), ("p-value", 2u32), ("j-value", 3u32)] {
        let (codec, schema) =
            SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Auto, subj, None).unwrap();
        let mut payloads = Vec::with_capacity(64);
        for len in 0..64usize {
            let mut buf = Vec::with_capacity(5 + len);
            if len % 3 != 0 {
                write_wire_header(&mut buf, sid);
            }
            for _ in 0..len {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                buf.push((seed & 0xFF) as u8);
            }
            payloads.push(buf);
        }
        let refs: Vec<(&[u8], i64)> = payloads.iter().map(|b| (b.as_slice(), 1234)).collect();
        let out = codec.decode_batch(&refs, &schema, 1, 1, 1).expect("fuzz decode never fails");
        assert!(out.batch.num_rows() <= refs.len() * 2 + 64);
    }
}

#[test]
fn avro_amplification_cap_neg_block_validation_decimal_rescale_3union_and_autoregister_types() {
    use arrow_array::{Date64Array, TimestampNanosecondArray, UInt32Array, UInt64Array};

    // 1) Zero-byte Avro Array(Null) amplification DoS -> capped at 1 MiB -> DLQ isolated
    let amp_schema = r#"{"type":"record","name":"Amp","fields":[{"name":"a","type":{"type":"array","items":"null"}}]}"#;
    let amp_codec = AvroWireCodec::from_schema_json(amp_schema).unwrap();
    // zigzag(500_000) = 1_000_000 = 0xF4240 -> varint [0xC0, 0x84, 0x3D], followed by block terminator 0x00
    let amp_wire = vec![0xC0u8, 0x84, 0x3D, 0x00];
    let amp_dec = amp_codec
        .decode_batch(&[(amp_wire.as_slice(), 1)], &amp_codec.arrow_schema(), 1, 1, 1)
        .expect("amplification must isolate cleanly");
    assert_eq!(amp_dec.batch.num_rows(), 1);
    assert_eq!(amp_dec.batch.dlq_count(), 1, "500k null array > 1 MiB JSON cap must DLQ");

    // 2) Negative-count Avro array block byte_size validation (valid vs mismatched)
    let int_arr_schema = r#"{"type":"record","name":"Arr","fields":[{"name":"xs","type":{"type":"array","items":"int"}}]}"#;
    let int_arr_codec = AvroWireCodec::from_schema_json(int_arr_schema).unwrap();
    // count = -2 -> zigzag(-2)=3 (0x03); items = [1 (zz=2), 2 (zz=4)] => 2 bytes -> byte_size=2 (zz=4=0x04); end=0x00
    let neg_ok = vec![0x03u8, 0x04, 0x02, 0x04, 0x00];
    // same items (2 bytes), but bogus byte_size=99 (zz=198 -> [0xC6, 0x01])
    let neg_bad = vec![0x03u8, 0xC6, 0x01, 0x02, 0x04, 0x00];
    let neg_dec = int_arr_codec
        .decode_batch(
            &[(neg_ok.as_slice(), 1), (neg_bad.as_slice(), 2)],
            &int_arr_codec.arrow_schema(),
            1,
            1,
            2,
        )
        .unwrap();
    assert_eq!(neg_dec.batch.num_rows(), 2);
    assert!(neg_dec.batch.is_row_valid(0));
    assert!(!neg_dec.batch.is_row_valid(1), "mismatched negative block byte_size must DLQ");
    assert_eq!(
        neg_dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        "[1,2]"
    );

    // 3) Decimal128 (p, s) rescaling & precision check on encode
    let dec4_schema = r#"{"type":"record","name":"Dec","fields":[{"name":"amt","type":{"type":"bytes","logicalType":"decimal","precision":12,"scale":4}}]}"#;
    let dec4_codec = AvroWireCodec::from_schema_json(dec4_schema).unwrap();
    let src_s2 = Arc::new(Schema::new(vec![Field::new("amt", DataType::Decimal128(10, 2), false)]));
    let rb_s2 = RecordBatch::try_new(
        Arc::clone(&src_s2),
        vec![Arc::new(Decimal128Array::from(vec![12_345i128]).with_precision_and_scale(10, 2).unwrap())],
    )
    .unwrap();
    let enc_dec = dec4_codec.encode_batch(&make_cb(rb_s2, 10), &[]).expect("rescale scale 2 -> 4");
    let dec_out = dec4_codec
        .decode_batch(&[(enc_dec[0].value.as_deref().unwrap(), 10)], &dec4_codec.arrow_schema(), 1, 1, 3)
        .unwrap();
    assert_eq!(dec_out.batch.dlq_count(), 0);
    assert_eq!(
        dec_out.batch.payload.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0),
        1_234_500,
        "123.45 at scale 2 must rescale to 123.4500 at scale 4"
    );
    // Lossy scale-down (123.45 -> scale 1) must error instead of silently corrupting scale
    let dec1_codec = AvroWireCodec::from_schema_json(
        r#"{"type":"record","name":"Dec1","fields":[{"name":"amt","type":{"type":"bytes","logicalType":"decimal","precision":10,"scale":1}}]}"#,
    )
    .unwrap();
    let rb_lossy = RecordBatch::try_new(
        src_s2,
        vec![Arc::new(Decimal128Array::from(vec![12_345i128]).with_precision_and_scale(10, 2).unwrap())],
    )
    .unwrap();
    assert!(dec1_codec.encode_batch(&make_cb(rb_lossy, 10), &[]).is_err());

    // 4) 3-branch Union(["null", "int", "string"]) decodes Null branch as Arrow NULL (not "null")
    let u3_schema = r#"{"type":"record","name":"U3","fields":[{"name":"v","type":["null","int","string"]}]}"#;
    let u3_codec = AvroWireCodec::from_schema_json(u3_schema).unwrap();
    let wire_null = vec![0x00u8]; // branch 0 = null
    let wire_int = vec![0x02u8, 0x54]; // branch 1 = int 42 (zz=84=0x54)
    let u3_dec = u3_codec
        .decode_batch(
            &[(wire_null.as_slice(), 1), (wire_int.as_slice(), 2)],
            &u3_codec.arrow_schema(),
            1,
            1,
            4,
        )
        .unwrap();
    assert_eq!(u3_dec.batch.dlq_count(), 0);
    assert!(u3_dec.batch.payload.column(0).is_null(0), "Union Null branch must be Arrow NULL");
    assert_eq!(u3_dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(1), "42");

    // 5) auto_register Avro encode succeeds for UInt32, UInt64, Date64, Timestamp(Nanosecond)
    let sr = MockSrServer::start();
    let cfg = base_sr_cfg(vec![sr.url().into()], true);
    let extra_schema = Arc::new(Schema::new(vec![
        Field::new("u32_c", DataType::UInt32, false),
        Field::new("u64_c", DataType::UInt64, false),
        Field::new("d64_c", DataType::Date64, false),
        Field::new("ts_ns", DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))), false),
    ]));
    let extra_rb = RecordBatch::try_new(
        Arc::clone(&extra_schema),
        vec![
            Arc::new(UInt32Array::from(vec![7u32])),
            Arc::new(UInt64Array::from(vec![9_999_999_999u64])),
            Arc::new(Date64Array::from(vec![86_400_000i64])),
            Arc::new(TimestampNanosecondArray::from(vec![1_700_000_000_000_000_123i64]).with_timezone("UTC")),
        ],
    )
    .unwrap();
    let (sc, _) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Avro, "extra-types-value", None).unwrap();
    let enc = sc.encode_batch(&make_cb(extra_rb, 100), &[]).expect("auto_register UInt/Date64/TsNs encode");
    assert_eq!(enc.len(), 1);
}

#[test]
fn sr_non_ascii_error_404_neg_cache_transport_propagation_merge_utf8_and_scrub_url() {
    use std::collections::HashMap as StdMap;

    // 1) Non-ASCII HTTP 500 body straddling byte 200 never panics body_snippet
    let err_sr = MockSrServer::start();
    let long_utf8 = format!("{}中文字符超出两百字节边界测试", "a".repeat(199));
    err_sr.set_custom_500_body(Some(long_utf8));
    let err_client = SchemaRegistryClient::from_config(&base_sr_cfg(vec![err_sr.url().into()], false)).unwrap();
    let err = err_client.list_subjects().expect_err("500 returns Transport error");
    assert!(matches!(err, deltaring_connector::ConnectorError::Transport(_)));

    // 2) Negative cache for 404 schema_id (100 rows across 2 batches -> EXACTLY 1 HTTP GET)
    let sr = MockSrServer::start();
    sr.seed_schema(Some("neg-value"), 1, "AVRO", r#"{"type":"record","name":"N","fields":[{"name":"id","type":"long"}]}"#);
    sr.seed_schema(None, 2, "JSON", r#"{"type":"object","properties":{"id":{"type":"integer"},"name":{"type":"string"}}}"#);
    sr.seed_schema(None, 3, "AVRO", r#"{"type":"record","name":"M","fields":[{"name":"id","type":"long"},{"name":"name","type":"string"}]}"#);
    let cfg = base_sr_cfg(vec![sr.url().into()], false);
    let (codec, schema) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Auto, "neg-value", None).unwrap();

    let mut bad_404 = Vec::new();
    write_wire_header(&mut bad_404, 8888);
    bad_404.extend_from_slice(&[0x02]);
    let rows50: Vec<(&[u8], i64)> = (0..50).map(|i| (bad_404.as_slice(), i)).collect();
    let d1 = codec.decode_batch(&rows50, &schema, 1, 1, 1).unwrap();
    let d2 = codec.decode_batch(&rows50, &schema, 1, 1, 2).unwrap();
    assert_eq!((d1.batch.dlq_count(), d2.batch.dlq_count()), (50, 50));
    assert_eq!(sr.get_by_id_hits_for(8888), 1, "negative TTL cache + per-batch cache must prevent 404 storm");

    // 3) Transient SR 503 outage MUST propagate ConnectorError::Transport (NEVER silently DLQ)
    sr.set_force_503(true);
    let mut uncached = Vec::new();
    write_wire_header(&mut uncached, 7777);
    uncached.extend_from_slice(&[0x02]);
    let t_err = codec
        .decode_batch(&[(uncached.as_slice(), 1)], &schema, 1, 1, 3)
        .expect_err("SR 503 must propagate Transport error");
    assert!(matches!(t_err, deltaring_connector::ConnectorError::Transport(_)));
    sr.set_force_503(false);

    // 4) merge_batches with Utf8/Binary target schema + metadata succeeds without type mismatch
    let mut f_meta = StdMap::new();
    f_meta.insert("pii".into(), "true".into());
    let mut s_meta = StdMap::new();
    s_meta.insert("source".into(), "sr_mixed".into());
    let utf8_target = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true).with_metadata(f_meta),
        ],
        s_meta,
    ));
    let mut m_json = Vec::new();
    write_wire_header(&mut m_json, 2);
    m_json.extend_from_slice(br#"{"id":1,"name":"alice"}"#);
    let mut m_avro = Vec::new();
    write_wire_header(&mut m_avro, 3);
    // id=2 (zz=4), name="bob" (len=3 -> zz=6, b"bob")
    m_avro.extend_from_slice(&[0x04, 0x06, b'b', b'o', b'b']);
    let merged = codec
        .decode_batch(&[(m_json.as_slice(), 10), (m_avro.as_slice(), 11)], &utf8_target, 1, 1, 4)
        .expect("merge_batches with Utf8 schema must normalize to Utf8View and preserve metadata");
    assert_eq!(merged.batch.num_rows(), 2);
    assert_eq!(merged.batch.dlq_count(), 0);
    assert_eq!(merged.batch.payload.schema().metadata().get("source").map(String::as_str), Some("sr_mixed"));
    assert_eq!(merged.batch.payload.schema().field(1).metadata().get("pii").map(String::as_str), Some("true"));

    // 5) Doctor hint scrubs sr.urls[0]
    let mut scrub_cfg = base_sr_cfg(vec![sr.url().into()], false);
    scrub_cfg.auto_register = false;
    let url_tok = sr.url().to_string();
    let scrub = |s: String| s.replace(&url_tok, "http://REDACTED");
    let mut checks = Vec::new();
    check_sr_doctor("source", &scrub_cfg, &["missing_subj".into()], &mut checks, &scrub);
    let fail = checks.iter().find(|c| c.status == DoctorStatus::Fail).expect("missing subject fail");
    assert!(!fail.fix_sql.as_deref().unwrap_or("").contains(&url_tok), "sr.urls[0] must be scrubbed in fix_sql");
}

#[test]
fn sr_http_429_408_failover_and_transport_and_401_403_preflight_never_dlq() {
    use deltaring_connector::ConnectorError;

    let sr_a = MockSrServer::start();
    let sr_b = MockSrServer::start();
    sr_b.seed_schema(Some("orders-value"), 11, "AVRO", r#"{"type":"record","name":"O","fields":[{"name":"id","type":"long"}]}"#);

    // 1) 429 and 408 on primary SR endpoint MUST fail over to healthy secondary SR endpoint
    for transient in [429u16, 408u16] {
        sr_a.set_force_status(Some(transient));
        let cli = SchemaRegistryClient::from_config(&base_sr_cfg(vec![sr_a.url().into(), sr_b.url().into()], false)).unwrap();
        let reg = cli.get_by_id(11).expect("429/408 must failover to backup SR");
        assert_eq!(reg.id, 11);
    }

    // 2) Single SR returning 429 / 408 -> ConnectorError::Transport (NEVER silently DLQ!)
    let sr_single = MockSrServer::start();
    sr_single.seed_schema(Some("t-value"), 1, "AVRO", r#"{"type":"record","name":"T","fields":[{"name":"id","type":"long"}]}"#);
    let cfg = base_sr_cfg(vec![sr_single.url().into()], false);
    let (codec, schema) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Auto, "t-value", None).unwrap();

    for (code, sid) in [(429u16, 201u32), (408u16, 202u32)] {
        sr_single.set_force_status(Some(code));
        let mut msg = Vec::new();
        write_wire_header(&mut msg, sid);
        msg.push(0x02);
        let err = codec.decode_batch(&[(msg.as_slice(), 1)], &schema, 1, 1, 1)
            .expect_err("429/408 must NOT route valid traffic to DLQ");
        assert!(matches!(err, ConnectorError::Transport(_)), "HTTP {code} expected Transport, got {err:?}");
    }

    // 3) Single SR returning 401 / 403 -> ConnectorError::PreflightRejected (NEVER silently DLQ!)
    for (code, sid) in [(401u16, 203u32), (403u16, 204u32)] {
        sr_single.set_force_status(Some(code));
        let mut msg = Vec::new();
        write_wire_header(&mut msg, sid);
        msg.push(0x02);
        let err = codec.decode_batch(&[(msg.as_slice(), 1)], &schema, 1, 1, 2)
            .expect_err("401/403 must NOT route valid traffic to DLQ");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "HTTP {code} expected PreflightRejected, got {err:?}");
    }
    sr_single.set_force_status(None);
}

#[test]
fn sr_protobuf_auto_register_encodes_and_roundtrips_narrow_ints_dates_times_timestamps_decimals() {
    use arrow_array::{
        Date64Array, Int16Array, Int8Array, UInt16Array, UInt8Array,
    };

    let sr = MockSrServer::start();
    let cfg = base_sr_cfg(vec![sr.url().into()], true);
    let rdbms_schema = Arc::new(Schema::new(vec![
        Field::new("i8_c", DataType::Int8, false),
        Field::new("i16_c", DataType::Int16, false),
        Field::new("u8_c", DataType::UInt8, false),
        Field::new("u16_c", DataType::UInt16, false),
        Field::new("d32_c", DataType::Date32, false),
        Field::new("d64_c", DataType::Date64, false),
        Field::new("t64_c", DataType::Time64(TimeUnit::Microsecond), false),
        Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))), false),
        Field::new("ts_us", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("dec_c", DataType::Decimal128(12, 2), false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&rdbms_schema),
        vec![
            Arc::new(Int8Array::from(vec![-12i8])),
            Arc::new(Int16Array::from(vec![-1234i16])),
            Arc::new(UInt8Array::from(vec![200u8])),
            Arc::new(UInt16Array::from(vec![50_000u16])),
            Arc::new(Date32Array::from(vec![20_000i32])),
            Arc::new(Date64Array::from(vec![20_000i64 * 86_400_000])),
            Arc::new(Time64MicrosecondArray::from(vec![3_661_000_500i64])),
            Arc::new(TimestampMillisecondArray::from(vec![1_700_000_000_123i64]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_456i64])),
            Arc::new(Decimal128Array::from(vec![-987_654i128]).with_precision_and_scale(12, 2).unwrap()),
        ],
    )
    .unwrap();

    let (codec, _) = SchemaRegistryCodec::from_config(&cfg, SchemaRegistryType::Protobuf, "rdbms-pb-value", None).unwrap();
    let enc = codec.encode_batch(&make_cb(rb, 1000), &[]).expect("protobuf auto_register encode must support all RDBMS CDC types");
    assert_eq!(enc.len(), 1);
    let wire = enc[0].value.as_deref().unwrap();

    let dec = codec.decode_batch(&[(wire, 1000)], &rdbms_schema, 1, 1, 1).expect("roundtrip decode into original RDBMS schema");
    assert_eq!(dec.batch.num_rows(), 1);
    assert_eq!(dec.batch.dlq_count(), 0);
    assert_eq!(dec.batch.payload.column(0).as_any().downcast_ref::<Int8Array>().unwrap().value(0), -12);
    assert_eq!(dec.batch.payload.column(1).as_any().downcast_ref::<Int16Array>().unwrap().value(0), -1234);
    assert_eq!(dec.batch.payload.column(2).as_any().downcast_ref::<UInt8Array>().unwrap().value(0), 200);
    assert_eq!(dec.batch.payload.column(3).as_any().downcast_ref::<UInt16Array>().unwrap().value(0), 50_000);
    assert_eq!(dec.batch.payload.column(4).as_any().downcast_ref::<Date32Array>().unwrap().value(0), 20_000);
    assert_eq!(dec.batch.payload.column(5).as_any().downcast_ref::<Date64Array>().unwrap().value(0), 20_000 * 86_400_000);
    assert_eq!(dec.batch.payload.column(6).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), 3_661_000_500);
    assert_eq!(dec.batch.payload.column(7).as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(0), 1_700_000_000_123);
    assert_eq!(dec.batch.payload.column(8).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), 1_700_000_000_123_456);
    assert_eq!(dec.batch.payload.column(9).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), -987_654);
}
