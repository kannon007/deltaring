//! Deterministic Fuzz & Malformed-Input Resilience Tests for `deltaring-plan` Parsers.
//!
//! Exercises 6,000+ mutated, truncated, length-bomb, deeply-nested, and adversarial inputs against:
//! 1. `decode_topology` (Protobuf DAG decoder)
//! 2. `compile_json_spec` (Declarative JSON pipeline spec compiler)
//! 3. `StringViewJsonExtractCartridge` (Zero-copy JSON scanner: depth bombs, bad escapes, UTF-8/surrogates)
//!
//! Invariant: ZERO panics, ZERO OOMs; bad rows in JSON extract route cleanly to 1-bit `dlq_mask`.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{FrameEnvelope, DeltaBatch};
use deltaring_plan::{
    compile_json_spec, decode_topology, encode_topology, ChannelEdge, JsonExtractField,
    OperatorNode, PartitionStrategy, PipelineTopology, StringViewJsonExtractCartridge,
    StringViewJsonExtractConfig,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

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
            match self.next_usize(4) {
                0 if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] ^= (self.next_u64() as u8) | 1;
                }
                1 if !buf.is_empty() => {
                    let cut = self.next_usize(buf.len());
                    buf.truncate(cut);
                }
                2 => {
                    let extra = self.random_bytes(16);
                    buf.extend_from_slice(&extra);
                }
                _ if !buf.is_empty() => {
                    let idx = self.next_usize(buf.len());
                    buf[idx] = b'\\';
                }
                _ => {}
            }
        }
        buf
    }
}

#[test]
fn fuzz_protobuf_topology_and_json_spec_never_panic() {
    let mut rng = XorShift64::new(0xBEEF_1234_5678_0001);
    let topo = PipelineTopology {
        pipeline_id: 7,
        name: "fuzz_seed".into(),
        schema_version: 1,
        nodes: vec![
            OperatorNode {
                node_id: 1,
                operator_kind: "min_volume_filter".into(),
                contract: None,
                config_payload: br#"{"min_volume":10.0}"#.to_vec(),
                wasm_module: None,
            },
            OperatorNode {
                node_id: 2,
                operator_kind: "causal_vwap".into(),
                contract: None,
                config_payload: b"{}".to_vec(),
                wasm_module: None,
            },
        ],
        edges: vec![ChannelEdge {
            from_node_id: 1,
            to_node_id: 2,
            partition: PartitionStrategy::Forward as i32,
        }],
    };
    let proto_seed = encode_topology(&topo);
    let spec_seed = br#"{"pipeline_id":1,"name":"s","schema_version":1,"nodes":[{"node_id":1,"operator_kind":"causal_vwap","config":{}}],"edges":[]}"#;

    for i in 0..3_000 {
        let p_in = if i % 2 == 0 { rng.mutate(&proto_seed) } else { rng.random_bytes(256) };
        let _ = decode_topology(&p_in);

        let s_in = if i % 2 == 0 { rng.mutate(spec_seed) } else { rng.random_bytes(256) };
        let s_str = String::from_utf8_lossy(&s_in);
        let _ = compile_json_spec(&s_str);
    }
}

#[test]
fn fuzz_string_view_json_scanner_routes_adversarial_rows_to_dlq_without_panic() {
    let mut rng = XorShift64::new(0xBEEF_1234_5678_0002);
    let cfg = StringViewJsonExtractConfig {
        source_column: "raw".into(),
        fields: vec![
            JsonExtractField { path: "$.user.id".into(), alias: "uid".into(), redact: false, redact_replacement: None },
            JsonExtractField { path: "$.px".into(), alias: "px".into(), redact: false, redact_replacement: None },
            JsonExtractField { path: "$.tag".into(), alias: "tag".into(), redact: true, redact_replacement: Some("[REDACTED]".into()) },
        ],
        drop_source: false,
    };
    let mut cart = StringViewJsonExtractCartridge::new(cfg).expect("cartridge");
    let schema = Arc::new(Schema::new(vec![Field::new("raw", DataType::Utf8View, true)]));

    let depth_bomb_obj = format!("{}{}", "{\"a\":".repeat(512), "1".to_string() + &"}".repeat(512));
    let depth_bomb_arr = format!("{}{}", "[".repeat(512), "]".repeat(512));
    let seeds: Vec<String> = vec![
        r#"{"user":{"id":42},"px":12.5,"tag":"ok"}"#.into(),
        r#"{"user":{"id":999999999999999999999999999},"px":1e999,"tag":"\uD800\u0000"}"#.into(),
        r#"{"user":{"id":1},"px":"NaN","tag":"esc\"\\\/\b\f\n\r\t"} trailing"#.into(),
        depth_bomb_obj,
        depth_bomb_arr,
    ];

    let mut rows: Vec<Option<String>> = Vec::with_capacity(2_048);
    for i in 0..2_048 {
        if i % 31 == 0 {
            rows.push(None);
        } else {
            let mutated = rng.mutate(seeds[i % seeds.len()].as_bytes());
            rows.push(Some(String::from_utf8_lossy(&mutated).into_owned()));
        }
    }

    let rb = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringViewArray::from(
            rows.iter().map(|o| o.as_deref()).collect::<Vec<_>>(),
        ))],
    )
    .expect("rb");
    let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2_048), rb, None, None)
        .expect("qb");
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let mut state = VNodeState::new(0);

    // Must NEVER return Err or panic on malformed JSON rows; dirty rows isolate cleanly into 1-bit dlq_mask.
    let out = cart.process(&mut ctx, qb, &mut state).expect("json_extract must never abort batch");
    assert_eq!(out.num_rows(), 2_048);
    assert!(out.dlq_count() > 0, "mutated/depth-bomb JSON corpus must route dirty rows to DLQ");
}
