//! Tier-1 Real Zero-Mock Tests for Columnar Stream Message Format Codecs (`P2.2`).
//!
//! Exercises all 5 production stream codecs (`CdcJsonCodec`, `JsonlCodec`, `CsvCodec`,
//! `ArrowIpcCodec`, dynamic `ProtobufCodec` driven by real `prost_types::FileDescriptorSet`) plus
//! `RawBytesCodec`, verifying:
//! - Lossless Arrow `ChangelogBatch` round-trip (`+I / -U / +U / -D`, `z_weights`, `Utf8View`/`BinaryView`)
//! - Strict 1-bit `dlq_mask` isolation for malformed/corrupt/overflow/truncated rows (zero batch kills)
//! - Deterministic Iron Ledger row conservation
//! - Deterministic fuzz/truncation resilience across all codecs

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Decimal128Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringViewArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    columns_to_arrow_schema, ChangelogBatch, ColumnSpec, RowKind, StreamFormatConfig,
};
use deltaring_connectors::{
    build_stream_codec, ArrowIpcCodec, CdcJsonCodec, CsvCodec, JsonlCodec, ProtobufCodec,
    StreamFormatCodec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use prost::Message as _;
use prost_types::{
    field_descriptor_proto::{Label, Type as PbType},
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
};

fn order_schema() -> SchemaRef {
    columns_to_arrow_schema(&[
        ColumnSpec::new("id", "i64", false),
        ColumnSpec::new("symbol", "utf8", true),
        ColumnSpec::new("price", "decimal(12,2)", true),
        ColumnSpec::new("active", "bool", true),
    ])
    .expect("order schema")
}

fn build_proto_descriptor_bytes() -> Vec<u8> {
    let field = |name: &str, number: i32, ty: PbType| FieldDescriptorProto {
        name: Some(name.into()),
        number: Some(number),
        label: Some(Label::Optional as i32),
        r#type: Some(ty as i32),
        ..Default::default()
    };
    let msg = DescriptorProto {
        name: Some("TradeEvent".into()),
        field: vec![
            field("trade_id", 1, PbType::Int64),
            field("delta_qty", 2, PbType::Sint32),
            field("price", 3, PbType::Double),
            field("is_buy", 4, PbType::Bool),
            field("symbol", 5, PbType::String),
            field("raw_tag", 6, PbType::Bytes),
        ],
        ..Default::default()
    };
    let fds = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("trade.proto".into()),
            package: Some("acme.market".into()),
            syntax: Some("proto3".into()),
            message_type: vec![msg],
            ..Default::default()
        }],
    };
    fds.encode_to_vec()
}

#[test]
fn cdc_json_roundtrip_and_dlq_isolation() {
    let schema = order_schema();
    let codec = CdcJsonCodec::default();
    let msgs: Vec<(&[u8], i64)> = vec![
        (br#"{"op":"c","before":null,"after":{"id":1,"symbol":"BTC","price":"42500.50","active":true},"ts_ms":1000}"#, 1000),
        (br#"{"op":"u","before":{"id":1,"symbol":"BTC","price":"42500.50","active":true},"after":{"id":1,"symbol":"BTC","price":"43100.75","active":true},"ts_ms":1005}"#, 1005),
        // Debezium schema/payload wrapper
        (br#"{"schema":{"type":"struct"},"payload":{"op":"d","before":{"id":2,"symbol":"ETH","price":"2500.00","active":false},"after":null,"ts_ms":1010}}"#, 1010),
        // Malformed JSON -> 1-bit DLQ isolated
        (br#"{"op":"c","after":{"id":3,"symbol":"BROKEN"#, 1011),
        // Type overflow/parse error on price -> 1-bit DLQ isolated
        (br#"{"op":"c","after":{"id":4,"symbol":"SOL","price":"not_a_decimal","active":true},"ts_ms":1012}"#, 1012),
        // Invalid UTF-8 -> 1-bit DLQ isolated
        (&[0xFF, 0xFE, 0x00], 1013),
    ];

    let batch = codec.decode_batch(&msgs, &schema, 7, 1, 1).expect("decode cdc_json");
    // 1 (+I) + 2 (-U, +U) + 1 (-D) + 3 DLQ rows = 7 rows
    assert_eq!(batch.batch.num_rows(), 7);
    assert_eq!(batch.batch.envelope.watermark_ts, 1013);
    assert_eq!(batch.batch.dlq_count(), 3);
    assert!(batch.batch.is_row_valid(0));
    assert!(batch.batch.is_row_valid(1));
    assert!(batch.batch.is_row_valid(2));
    assert!(batch.batch.is_row_valid(3));
    assert!(!batch.batch.is_row_valid(4));
    assert!(!batch.batch.is_row_valid(5));
    assert!(!batch.batch.is_row_valid(6));

    let kinds = batch.row_kinds.as_ref().expect("row_kinds");
    assert_eq!(kinds[0], RowKind::Insert as u8);
    assert_eq!(kinds[1], RowKind::UpdateBefore as u8);
    assert_eq!(kinds[2], RowKind::UpdateAfter as u8);
    assert_eq!(kinds[3], RowKind::Delete as u8);
    let weights = batch.batch.z_weights.as_ref().expect("z_weights");
    assert_eq!(&weights[0..4], &[1, -1, 1, -1]);

    let prices = batch.batch.payload.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(prices.value(0), 4_250_050);
    assert_eq!(prices.value(2), 4_310_075);

    // Encode back -> skips 3 DLQ rows, pairs (-U, +U) into single "u" envelope -> 3 messages
    let encoded = codec.encode_batch(&batch, &["id".into()]).expect("encode cdc_json");
    assert_eq!(encoded.len(), 3);
    assert_eq!(encoded[0].key.as_deref(), Some(b"1".as_slice()));
    assert_eq!(encoded[2].key.as_deref(), Some(b"2".as_slice()));

    // Decode encoded back -> exact 4 clean rows, 0 DLQ
    let re_in: Vec<(&[u8], i64)> = encoded
        .iter()
        .map(|m| (m.value.as_deref().unwrap(), m.timestamp_ms.unwrap()))
        .collect();
    let rt = codec.decode_batch(&re_in, &schema, 7, 1, 2).expect("roundtrip cdc_json");
    assert_eq!(rt.batch.num_rows(), 4);
    assert_eq!(rt.batch.dlq_count(), 0);
    let rt_kinds = rt.row_kinds.as_ref().expect("rt row_kinds");
    assert_eq!(rt_kinds[1], RowKind::UpdateBefore as u8);
    assert_eq!(rt_kinds[2], RowKind::UpdateAfter as u8);
    assert_eq!(rt_kinds[3], RowKind::Delete as u8);
}

#[test]
fn jsonl_and_csv_roundtrip_and_dlq_isolation() {
    let schema = order_schema();
    // JSONL: single-object, multi-line payload, escaped Unicode + malformed line
    let jsonl = JsonlCodec;
    let j_msgs: Vec<(&[u8], i64)> = vec![
        (br#"{"id":10,"symbol":"A\"B\nC","price":"99.95","active":true}"#, 2000),
        (b"{\"id\":11,\"symbol\":\"D\",\"price\":null,\"active\":false}\n{\"id\":\"bad_i64\",\"symbol\":\"E\",\"price\":\"1.00\",\"active\":true}", 2005),
    ];
    let j_batch = jsonl.decode_batch(&j_msgs, &schema, 1, 1, 1).expect("decode jsonl");
    assert_eq!(j_batch.batch.num_rows(), 3);
    assert_eq!(j_batch.batch.dlq_count(), 1);
    assert!(j_batch.batch.is_row_valid(0));
    assert!(j_batch.batch.is_row_valid(1));
    assert!(!j_batch.batch.is_row_valid(2));
    let syms = j_batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(syms.value(0), "A\"B\nC");
    let j_enc = jsonl.encode_batch(&j_batch, &["id".into()]).expect("encode jsonl");
    assert_eq!(j_enc.len(), 2);
    let j_rt_in: Vec<(&[u8], i64)> = j_enc.iter().map(|m| (m.value.as_deref().unwrap(), 2005)).collect();
    let j_rt = jsonl.decode_batch(&j_rt_in, &schema, 1, 1, 2).expect("rt jsonl");
    assert_eq!(j_rt.batch.num_rows(), 2);
    assert_eq!(j_rt.batch.dlq_count(), 0);
    assert_eq!(j_rt.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "A\"B\nC");

    // CSV: pipe delimiter, header remapping in reversed column order, quoted newlines, bad row
    let csv = CsvCodec { delimiter: b'|', quote: b'"', escape: None, has_header: true, null_literal: Some("\\N".into()) };
    let csv_doc = b"active|symbol|id|price\ntrue|\"hello|\"\"world\"\"\"|101|12.34\nfalse|\\N|102|\\N\ntrue|oops|not_int|5.00\n\"unclosed|quote";
    let c_batch = csv.decode_batch(&[(csv_doc.as_slice(), 3000)], &schema, 1, 1, 1).expect("decode csv");
    assert_eq!(c_batch.batch.num_rows(), 4);
    assert_eq!(c_batch.batch.dlq_count(), 2);
    assert!(c_batch.batch.is_row_valid(0));
    assert!(c_batch.batch.is_row_valid(1));
    assert!(!c_batch.batch.is_row_valid(2));
    assert!(!c_batch.batch.is_row_valid(3));
    assert_eq!(c_batch.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "hello|\"world\"");
    assert!(c_batch.batch.payload.column(1).is_null(1));

    // Encode CSV without header and round-trip
    let csv_no_hdr = CsvCodec { has_header: false, ..csv };
    let c_enc = csv_no_hdr.encode_batch(&c_batch, &["id".into()]).expect("encode csv");
    assert_eq!(c_enc.len(), 2);
    let c_rt_in: Vec<(&[u8], i64)> = c_enc.iter().map(|m| (m.value.as_deref().unwrap(), 3000)).collect();
    let c_rt = csv_no_hdr.decode_batch(&c_rt_in, &schema, 1, 1, 2).expect("rt csv");
    assert_eq!(c_rt.batch.num_rows(), 2);
    assert_eq!(c_rt.batch.dlq_count(), 0);
    assert_eq!(c_rt.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(1), 102);
}

#[test]
fn arrow_ipc_and_dynamic_protobuf_roundtrip_and_dlq_isolation() {
    // 1) Arrow IPC 60.2 round-trip with __op Delete preservation + corrupt frame DLQ
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec![Some("alpha"), Some("beta")])),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 4000, 1, 2);
    let db = DeltaBatch::try_new(env, rb, None, Some(ScalarBuffer::from(vec![1i32, -1]))).unwrap();
    let cb = ChangelogBatch::from_deltaring(db)
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8, RowKind::Delete as u8]));
    let ipc = ArrowIpcCodec;
    let ipc_enc = ipc.encode_batch(&cb, &["id".into()]).expect("encode ipc");
    assert_eq!(ipc_enc.len(), 1);
    let ipc_in = vec![
        (ipc_enc[0].value.as_deref().unwrap(), 4000i64),
        (b"NOT_AN_ARROW_IPC_STREAM".as_slice(), 4001i64),
    ];
    let ipc_dec = ipc.decode_batch(&ipc_in, &schema, 1, 1, 2).expect("decode ipc");
    assert_eq!(ipc_dec.batch.num_rows(), 3);
    assert_eq!(ipc_dec.batch.dlq_count(), 1);
    assert!(ipc_dec.batch.is_row_valid(0));
    assert!(ipc_dec.batch.is_row_valid(1));
    assert!(!ipc_dec.batch.is_row_valid(2));
    assert_eq!(ipc_dec.row_kinds.as_ref().unwrap()[1], RowKind::Delete as u8);
    assert_eq!(ipc_dec.batch.z_weights.as_ref().unwrap()[1], -1);

    // 2) Dynamic Protobuf from FileDescriptorSet (including negative sint32 zigzag, f64, bool, string, bytes + unknown field skip + truncated DLQ)
    let desc_bytes = build_proto_descriptor_bytes();
    let proto = ProtobufCodec::from_descriptor_set_bytes(&desc_bytes, "acme.market.TradeEvent")
        .expect("compile dynamic protobuf codec");
    let p_schema = proto.default_schema();
    let p_rb = RecordBatch::try_new(
        Arc::clone(&p_schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(9001), Some(9002)])),
            Arc::new(Int32Array::from(vec![Some(-42), Some(15)])),
            Arc::new(Float64Array::from(vec![Some(123.456), None])),
            Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
            Arc::new(StringViewArray::from(vec![Some("NVDA"), Some("AAPL")])),
            Arc::new(BinaryViewArray::from(vec![Some(b"\xDE\xAD".as_slice()), None])),
        ],
    )
    .unwrap();
    let p_env = FrameEnvelope::new_data(1, 1, 0, 1, 5000, 1, 2);
    let p_cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(p_env, p_rb, None, None).unwrap());
    let p_enc = proto.encode_batch(&p_cb, &["trade_id".into()]).expect("encode protobuf");
    assert_eq!(p_enc.len(), 2);

    // Append an unknown tag (#99, varint 777) to msg 0 for forward-compat schema evolution test
    let mut with_unknown = p_enc[0].value.clone().unwrap();
    with_unknown.extend_from_slice(&[0x98, 0x06, 0x89, 0x06]); // tag (99<<3)|0 = 792, val 777
    // Corrupt truncated message -> 1-bit DLQ
    let truncated = vec![0x2A, 0x10, b'A', b'B']; // field 5 len=16, only 2 bytes
    let p_dec = proto
        .decode_batch(
            &[
                (with_unknown.as_slice(), 5001),
                (p_enc[1].value.as_deref().unwrap(), 5002),
                (truncated.as_slice(), 5003),
            ],
            &p_schema,
            1,
            1,
            2,
        )
        .expect("decode protobuf");
    assert_eq!(p_dec.batch.num_rows(), 3);
    assert_eq!(p_dec.batch.dlq_count(), 1);
    assert!(p_dec.batch.is_row_valid(0));
    assert!(p_dec.batch.is_row_valid(1));
    assert!(!p_dec.batch.is_row_valid(2));
    assert_eq!(p_dec.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 9001);
    assert_eq!(p_dec.batch.payload.column(1).as_any().downcast_ref::<Int32Array>().unwrap().value(0), -42);
    assert!((p_dec.batch.payload.column(2).as_any().downcast_ref::<Float64Array>().unwrap().value(0) - 123.456).abs() < 1e-9);
    assert!(p_dec.batch.payload.column(3).as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
    assert_eq!(p_dec.batch.payload.column(4).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "NVDA");
    assert_eq!(p_dec.batch.payload.column(5).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), b"\xDE\xAD");

    // Verify build_stream_codec factory with base64 FileDescriptorSet
    let b64 = deltaring_connectors::auth_crypto::base64_encode(&desc_bytes);
    let (built, built_schema) = build_stream_codec(&StreamFormatConfig::Protobuf {
        descriptor_path: None,
        descriptor_b64: Some(b64),
        message_name: "TradeEvent".into(),
        columns: Vec::new(),
    })
    .expect("build protobuf codec via factory");
    assert_eq!(built.name(), "protobuf");
    assert_eq!(built_schema.fields().len(), 6);
}

#[test]
fn deterministic_fuzz_all_codecs_never_panic() {
    let schema = order_schema();
    let desc_bytes = build_proto_descriptor_bytes();
    let proto = ProtobufCodec::from_descriptor_set_bytes(&desc_bytes, "TradeEvent").unwrap();
    let p_schema = proto.default_schema();

    // Deterministic xorshift64 fuzz corpus (64 inputs of lengths 0..64)
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut payloads = Vec::with_capacity(64);
    for len in 0..64usize {
        let mut buf = Vec::with_capacity(len);
        for _ in 0..len {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            buf.push((seed & 0xFF) as u8);
        }
        payloads.push(buf);
    }
    let refs: Vec<(&[u8], i64)> = payloads.iter().map(|b| (b.as_slice(), 999)).collect();

    for codec in [
        &CdcJsonCodec::default() as &dyn StreamFormatCodec,
        &JsonlCodec,
        &CsvCodec::default(),
        &ArrowIpcCodec,
    ] {
        let out = codec.decode_batch(&refs, &schema, 1, 1, 1).expect("fuzz decode never fails");
        assert!(out.batch.num_rows() <= refs.len() * 2 + 64);
    }
    let p_out = proto.decode_batch(&refs, &p_schema, 1, 1, 1).expect("proto fuzz decode never fails");
    assert_eq!(p_out.batch.num_rows(), refs.len());
}

#[test]
fn protobuf_skip_overflow_packed_repeated_nan_inf_and_proto_text_hardening() {
    use arrow_array::Float32Array;
    use deltaring_connectors::formats::proto_text::{
        compile_proto_text_to_codec, compile_proto_text_to_descriptor,
    };

    // 1) Crafted skip_wire_field with unknown tag #99 (wire_type=2) and u64::MAX length -> instant DLQ, no hang/panic
    let desc_bytes = build_proto_descriptor_bytes();
    let proto = ProtobufCodec::from_descriptor_set_bytes(&desc_bytes, "acme.market.TradeEvent").unwrap();
    let p_schema = proto.default_schema();
    // tag=(99<<3)|2 = 794 => [0x9A, 0x06], varint u64::MAX => 9x0xFF + 0x01
    let crafted_len_overflow: Vec<u8> = vec![
        0x9A, 0x06, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01,
    ];
    let crafted_fixed64_eof: Vec<u8> = vec![0x99, 0x06, 0x01, 0x02]; // tag #99 wire_type=1, only 2 bytes
    let res = proto
        .decode_batch(
            &[(crafted_len_overflow.as_slice(), 1), (crafted_fixed64_eof.as_slice(), 2)],
            &p_schema,
            1,
            1,
            1,
        )
        .expect("crafted protobuf overflow must DLQ, never hang or panic");
    assert_eq!(res.batch.num_rows(), 2);
    assert_eq!(res.batch.dlq_count(), 2);

    // 2) Proto3 packed repeated scalars (wire_type=2) + direct typed append preserving NaN/Inf
    let packed_proto = r#"
        syntax = "proto3";
        message Metrics {
            repeated int32 scores = 1;
            double ratio = 2;
            float fval = 3;
        }
    "#;
    let (m_codec, m_schema, _) = compile_proto_text_to_codec(packed_proto, None).expect("compile metrics");
    let mut wire = Vec::new();
    // field 1 packed (tag = (1<<3)|2 = 0x0A), len=3, values=[10, 20, 30]
    wire.extend_from_slice(&[0x0A, 0x03, 10, 20, 30]);
    // field 2 double NaN (tag = (2<<3)|1 = 0x11)
    wire.push(0x11);
    wire.extend_from_slice(&f64::NAN.to_le_bytes());
    // field 3 float +Inf (tag = (3<<3)|5 = 0x1D)
    wire.push(0x1D);
    wire.extend_from_slice(&f32::INFINITY.to_le_bytes());

    let dec_scalar = m_codec.decode_batch(&[(wire.as_slice(), 10)], &m_schema, 1, 1, 1).unwrap();
    assert_eq!(dec_scalar.batch.dlq_count(), 0, "packed repeated + NaN/Inf must decode cleanly");
    assert_eq!(dec_scalar.batch.payload.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 30);
    assert!(dec_scalar.batch.payload.column(1).as_any().downcast_ref::<Float64Array>().unwrap().value(0).is_nan());
    assert!(dec_scalar.batch.payload.column(2).as_any().downcast_ref::<Float32Array>().unwrap().value(0).is_infinite());

    // Packed repeated decoded into Utf8View preserves all elements as JSON array
    let json_schema = Arc::new(Schema::new(vec![
        Field::new("scores", DataType::Utf8View, true),
        Field::new("ratio", DataType::Float64, true),
        Field::new("fval", DataType::Float32, true),
    ]));
    let dec_json = m_codec.decode_batch(&[(wire.as_slice(), 10)], &json_schema, 1, 1, 2).unwrap();
    assert_eq!(dec_json.batch.dlq_count(), 0);
    assert_eq!(
        dec_json.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        "[10,20,30]"
    );

    // 3) proto_text hardening: non-ASCII escape (no slice panic), MAX_PROTO_DEPTH=32, missing '}'
    let non_ascii_proto = "syntax = \"proto3\"; option note = \"hi\\中ok\"; message Ok { int64 id = 1; }";
    assert!(compile_proto_text_to_descriptor(non_ascii_proto, "na.proto").is_ok());

    let mut deep = String::from("syntax = \"proto3\";\n");
    for i in 0..35 {
        deep.push_str(&format!("message M{i} {{\n"));
    }
    deep.push_str("int64 x = 1;\n");
    for _ in 0..35 {
        deep.push_str("}\n");
    }
    assert!(compile_proto_text_to_descriptor(&deep, "deep.proto").is_err(), "depth > 32 must error");

    assert!(
        compile_proto_text_to_descriptor("syntax = \"proto3\"; message Unclosed { int64 id = 1;", "bad.proto").is_err(),
        "missing closing brace on message must error"
    );
    assert!(
        compile_proto_text_to_descriptor("syntax = \"proto3\"; enum E { A = 0; message M { int64 id = 1; }", "bad_enum.proto").is_err(),
        "missing closing brace on enum must error"
    );
}

#[test]
fn arrow_ipc_encode_filters_dlq_mask_and_decode_preserves_deferred_corrupt_frames() {
    use deltaring_core::{DlqErrorCode, LazyDlqBuilder};

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 999, 30])),
            Arc::new(StringViewArray::from(vec![Some("ok0"), Some("DIRTY"), Some("ok2")])),
        ],
    )
    .unwrap();
    let mut dlq = LazyDlqBuilder::new(3);
    dlq.mark_dirty(1, DlqErrorCode::ParseError);
    let (mask, entries) = dlq.finish();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 9000, 1, 3);
    let mut db = DeltaBatch::try_new(env, rb, mask, None).unwrap();
    db.dlq_entries = entries;
    let cb = ChangelogBatch::from_deltaring(db)
        .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8; 3]));

    // Encode MUST filter out DLQ-masked row 1 (id=999)
    let ipc = ArrowIpcCodec;
    let enc = ipc.encode_batch(&cb, &["id".into()]).expect("encode filtered ipc");
    assert_eq!(enc.len(), 1);
    let valid_frame = enc[0].value.as_deref().unwrap();

    // Decode with EMPTY target_schema when corrupt frames arrive BEFORE the first valid IPC frame
    let empty_schema = Arc::new(Schema::empty());
    let dec = ipc
        .decode_batch(
            &[
                (b"CORRUPT_BEFORE_SCHEMA_1".as_slice(), 100),
                (b"CORRUPT_BEFORE_SCHEMA_2".as_slice(), 101),
                (valid_frame, 102),
            ],
            &empty_schema,
            1,
            1,
            2,
        )
        .expect("decode deferred corrupt + valid");
    assert_eq!(dec.batch.num_rows(), 4, "2 leading DLQ rows + 2 valid rows");
    assert_eq!(dec.batch.dlq_count(), 2);
    assert!(!dec.batch.is_row_valid(0));
    assert!(!dec.batch.is_row_valid(1));
    assert!(dec.batch.is_row_valid(2));
    assert!(dec.batch.is_row_valid(3));
    let ids = dec.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ids.value(2), ids.value(3)), (10, 30));

    // Entirely corrupt unschematized batch must return Protocol error instead of silently dropping
    let err = ipc
        .decode_batch(&[(b"ONLY_CORRUPT".as_slice(), 200)], &empty_schema, 1, 1, 3)
        .expect_err("all-corrupt unschematized batch must return error");
    assert!(matches!(err, deltaring_connector::ConnectorError::Protocol(_)));
}

#[test]
fn scalar_parse_non_ascii_utf8_and_signed_tz_suffix_never_panics_and_dlq_isolates() {
    use arrow_array::TimestampMicrosecondArray;
    use arrow_schema::TimeUnit;

    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), true),
    ]));
    // 4-byte emoji (+😀), 3-byte euro + '0' (+€0), negative hour (+-5:00), signed hour (++5:00),
    // signed minute (+05:+00), plus 2 valid ISO-8601 offsets (+08:00 and -0530).
    let rows: Vec<&[u8]> = vec![
        "{\"ts\":\"2026-01-01T00:00:00+😀\"}".as_bytes(),
        "{\"ts\":\"2026-01-01T00:00:00+€0\"}".as_bytes(),
        br#"{"ts":"2026-01-01T00:00:00+-5:00"}"#,
        br#"{"ts":"2026-01-01T00:00:00++5:00"}"#,
        br#"{"ts":"2026-01-01T00:00:00+05:+00"}"#,
        br#"{"ts":"2026-01-01T08:00:00+08:00"}"#,
        br#"{"ts":"2026-01-01T00:00:00-0530"}"#,
    ];
    let slices: Vec<(&[u8], i64)> = rows.iter().enumerate().map(|(i, r)| (*r, i as i64)).collect();
    let dec = JsonlCodec.decode_batch(&slices, &schema, 1, 1, 1).expect("never panic on UTF-8 tz");
    assert_eq!(dec.batch.num_rows(), 7);
    assert_eq!(dec.batch.dlq_count(), 5, "all 5 malformed tz timestamps must route to dlq_mask");
    for i in 0..5 {
        assert!(!dec.batch.is_row_valid(i), "row {i} must be marked dirty");
    }
    assert!(dec.batch.is_row_valid(5) && dec.batch.is_row_valid(6));
    let ts_col = dec.batch.payload.column(0).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
    // 2026-01-01T08:00:00+08:00 == 2026-01-01T00:00:00Z; -0530 adds 5h30m = 19_800s.
    assert_eq!(ts_col.value(6) - ts_col.value(5), 19_800 * 1_000_000);
}

#[test]
fn arrow_ipc_corrupt_frame_isolates_dlq_for_utf8_binary_and_nested_list_struct_schemas() {
    use std::collections::HashMap;
    use arrow_array::{
        BinaryArray, FixedSizeBinaryArray, LargeBinaryArray, LargeStringArray, ListArray,
        StringArray, StructArray,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Fields;

    let mut f_meta = HashMap::new();
    f_meta.insert("logical".into(), "utf8_strict".into());
    let mut s_meta = HashMap::new();
    s_meta.insert("origin".into(), "ipc_nested".into());

    let list_item = Arc::new(Field::new("item", DataType::Int32, true));
    let struct_fields = Fields::from(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ]);
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("s", DataType::Utf8, false).with_metadata(f_meta),
            Field::new("ls", DataType::LargeUtf8, false),
            Field::new("b", DataType::Binary, false),
            Field::new("lb", DataType::LargeBinary, false),
            Field::new("fsb", DataType::FixedSizeBinary(4), false),
            Field::new("lst", DataType::List(Arc::clone(&list_item)), false),
            Field::new("st", DataType::Struct(struct_fields.clone()), false),
        ],
        s_meta,
    ));

    let lst_arr = ListArray::try_new(
        list_item,
        OffsetBuffer::from_lengths([2]),
        Arc::new(Int32Array::from(vec![10, 20])),
        None,
    )
    .unwrap();
    let st_arr = StructArray::try_new(
        struct_fields,
        vec![
            Arc::new(Int64Array::from(vec![Some(7)])),
            Arc::new(StringArray::from(vec![Some("nested")])),
        ],
        None,
    )
    .unwrap();
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec!["hello"])),
            Arc::new(LargeStringArray::from(vec!["large_hello"])),
            Arc::new(BinaryArray::from(vec![b"bin".as_slice()])),
            Arc::new(LargeBinaryArray::from(vec![b"lbin".as_slice()])),
            Arc::new(FixedSizeBinaryArray::try_from_iter(std::iter::once(b"ABCD")).unwrap()),
            Arc::new(lst_arr),
            Arc::new(st_arr),
        ],
    )
    .unwrap();

    let mut frame_bytes = Vec::new();
    {
        let mut w = arrow_ipc::writer::StreamWriter::try_new(&mut frame_bytes, schema.as_ref()).unwrap();
        w.write(&rb).unwrap();
        w.finish().unwrap();
    }

    let ipc = ArrowIpcCodec;
    // 1) With explicit schema (Utf8/LargeUtf8/Binary/LargeBinary/FixedSizeBinary/List/Struct):
    let dec = ipc
        .decode_batch(
            &[(frame_bytes.as_slice(), 1), (b"CORRUPT_FRAME".as_slice(), 2), (frame_bytes.as_slice(), 3)],
            &schema,
            1,
            1,
            1,
        )
        .expect("corrupt IPC frame must isolate via dlq_mask without DataType mismatch");
    assert_eq!(dec.batch.num_rows(), 3);
    assert_eq!(dec.batch.dlq_count(), 1);
    assert!(dec.batch.is_row_valid(0) && !dec.batch.is_row_valid(1) && dec.batch.is_row_valid(2));
    assert_eq!(dec.batch.payload.schema().field(0).data_type(), &DataType::Utf8View);
    assert_eq!(dec.batch.payload.schema().field(1).data_type(), &DataType::Utf8View);
    assert_eq!(dec.batch.payload.schema().field(2).data_type(), &DataType::BinaryView);
    assert_eq!(dec.batch.payload.schema().field(3).data_type(), &DataType::BinaryView);
    assert_eq!(dec.batch.payload.schema().field(4).data_type(), &DataType::FixedSizeBinary(4));
    assert!(matches!(dec.batch.payload.schema().field(5).data_type(), DataType::List(_)));
    assert!(matches!(dec.batch.payload.schema().field(6).data_type(), DataType::Struct(_)));
    assert_eq!(dec.batch.payload.schema().metadata().get("origin").map(String::as_str), Some("ipc_nested"));
    assert_eq!(dec.batch.payload.schema().field(0).metadata().get("logical").map(String::as_str), Some("utf8_strict"));
    assert_eq!(dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "hello");
    assert_eq!(dec.batch.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(2), "hello");

    // 2) Deferred corrupt frame arriving BEFORE valid frame with empty target schema:
    let empty = Arc::new(Schema::empty());
    let dec2 = ipc
        .decode_batch(&[(b"BAD_FIRST".as_slice(), 1), (frame_bytes.as_slice(), 2)], &empty, 1, 1, 2)
        .expect("deferred corrupt frame before valid nested IPC frame must succeed");
    assert_eq!(dec2.batch.num_rows(), 2);
    assert_eq!(dec2.batch.dlq_count(), 1);
    assert!(!dec2.batch.is_row_valid(0) && dec2.batch.is_row_valid(1));
}
