//! Wire-compatible Prost definitions matching `proto/deltaring_plan.proto` (`deltaring.plan.v3`) 1:1.
//!
//! Hand-authored `#[derive(::prost::Message)]` types avoid build-time `protoc` fragility
//! across Windows/Linux developer machines while maintaining exact Proto3 wire compatibility.

use prost::Message;

use crate::error::PlanError;

/// Unified physical operator DAG compiled on client/control-plane from YAML, ANSI SQL, Python, or Rust SDK.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct PipelineTopology {
    #[prost(uint32, tag = "1")]
    pub pipeline_id: u32,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(uint32, tag = "3")]
    pub schema_version: u32,
    #[prost(message, repeated, tag = "4")]
    pub nodes: Vec<OperatorNode>,
    #[prost(message, repeated, tag = "5")]
    pub edges: Vec<ChannelEdge>,
}

/// Single physical operator node in the compiled pipeline DAG.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct OperatorNode {
    #[prost(uint32, tag = "1")]
    pub node_id: u32,
    #[prost(string, tag = "2")]
    pub operator_kind: String,
    #[prost(message, optional, tag = "3")]
    pub contract: Option<CartridgeSpec>,
    #[prost(bytes = "vec", tag = "4")]
    pub config_payload: Vec<u8>,
    #[prost(bytes = "vec", optional, tag = "5")]
    pub wasm_module: Option<Vec<u8>>,
}

/// Grey-box operator contract metadata transported alongside each DAG node.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct CartridgeSpec {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, repeated, tag = "2")]
    pub read_columns: Vec<String>,
    #[prost(string, repeated, tag = "3")]
    pub write_columns: Vec<String>,
    #[prost(bool, tag = "4")]
    pub is_associative: bool,
    #[prost(bool, tag = "5")]
    pub is_deterministic: bool,
}

/// Directed dataflow channel between two operator nodes.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ChannelEdge {
    #[prost(uint32, tag = "1")]
    pub from_node_id: u32,
    #[prost(uint32, tag = "2")]
    pub to_node_id: u32,
    #[prost(enumeration = "PartitionStrategy", tag = "3")]
    pub partition: i32,
}

/// Data routing strategy across VNode shards on a channel edge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum PartitionStrategy {
    Unspecified = 0,
    Forward = 1,
    VnodeHash = 2,
    Broadcast = 3,
}

/// Encodes a `PipelineTopology` into standard Proto3 binary wire bytes.
pub fn encode_topology(topology: &PipelineTopology) -> Vec<u8> {
    topology.encode_to_vec()
}

/// Decodes standard Proto3 binary wire bytes into a `PipelineTopology`.
pub fn decode_topology(bytes: &[u8]) -> Result<PipelineTopology, PlanError> {
    PipelineTopology::decode(bytes).map_err(PlanError::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proto_roundtrip_preserves_all_fields_and_wire_tags() {
        let topology = PipelineTopology {
            pipeline_id: 7,
            name: "tick_alpha_v1".to_string(),
            schema_version: 3,
            nodes: vec![
                OperatorNode {
                    node_id: 1,
                    operator_kind: "min_volume_filter".to_string(),
                    contract: Some(CartridgeSpec {
                        name: "min_volume_filter".to_string(),
                        read_columns: vec!["volume".to_string()],
                        write_columns: vec![],
                        is_associative: true,
                        is_deterministic: true,
                    }),
                    config_payload: br#"{"min_volume":5.0}"#.to_vec(),
                    wasm_module: None,
                },
                OperatorNode {
                    node_id: 2,
                    operator_kind: "causal_vwap".to_string(),
                    contract: Some(CartridgeSpec {
                        name: "causal_vwap_alpha".to_string(),
                        read_columns: vec![
                            "symbol".to_string(),
                            "price".to_string(),
                            "volume".to_string(),
                        ],
                        write_columns: vec!["vwap_factor".to_string()],
                        is_associative: false,
                        is_deterministic: true,
                    }),
                    config_payload: b"{}".to_vec(),
                    wasm_module: Some(vec![0x00, 0x61, 0x73, 0x6d]),
                },
            ],
            edges: vec![
                ChannelEdge {
                    from_node_id: 1,
                    to_node_id: 2,
                    partition: PartitionStrategy::Forward as i32,
                },
                ChannelEdge {
                    from_node_id: 2,
                    to_node_id: 3,
                    partition: PartitionStrategy::VnodeHash as i32,
                },
                ChannelEdge {
                    from_node_id: 3,
                    to_node_id: 4,
                    partition: PartitionStrategy::Broadcast as i32,
                },
                ChannelEdge {
                    from_node_id: 4,
                    to_node_id: 5,
                    partition: PartitionStrategy::Unspecified as i32,
                },
            ],
        };

        let wire = encode_topology(&topology);
        assert!(!wire.is_empty());

        // Verify exact Proto3 wire tag bytes for PipelineTopology leading fields:
        // field 1 (uint32 pipeline_id = 7): key = (1 << 3) | 0 = 0x08, val = 0x07
        // field 2 (string name):            key = (2 << 3) | 2 = 0x12
        assert_eq!(wire[0], 0x08);
        assert_eq!(wire[1], 0x07);
        assert_eq!(wire[2], 0x12);

        let decoded = decode_topology(&wire).expect("valid protobuf wire bytes");
        assert_eq!(decoded, topology);
        assert_eq!(
            decoded.nodes[1].wasm_module.as_deref(),
            Some(&[0x00, 0x61, 0x73, 0x6d][..])
        );
    }

    #[test]
    fn proto_wire_tags_for_operator_node_and_channel_edge_match_schema() {
        let node = OperatorNode {
            node_id: 10,
            operator_kind: "op".to_string(),
            contract: Some(CartridgeSpec {
                name: "c".to_string(),
                read_columns: vec!["a".to_string()],
                write_columns: vec!["b".to_string()],
                is_associative: true,
                is_deterministic: true,
            }),
            config_payload: vec![0x7b, 0x7d],
            wasm_module: Some(vec![0xaa]),
        };
        let node_wire = node.encode_to_vec();
        // field 1 (varint) = 0x08, field 2 (len) = 0x12, field 3 (len) = 0x1a,
        // field 4 (len) = 0x22, field 5 (len) = 0x2a
        assert_eq!(node_wire[0], 0x08);
        assert_eq!(node_wire[1], 10);
        assert_eq!(node_wire[2], 0x12);
        assert!(node_wire.windows(4).any(|w| w == [0x22, 0x02, 0x7b, 0x7d]));
        assert!(node_wire.windows(3).any(|w| w == [0x2a, 0x01, 0xaa]));

        let edge = ChannelEdge {
            from_node_id: 1,
            to_node_id: 2,
            partition: PartitionStrategy::VnodeHash as i32,
        };
        let edge_wire = edge.encode_to_vec();
        // field 1 (varint 1) = [0x08, 0x01], field 2 (varint 2) = [0x10, 0x02], field 3 (varint 2) = [0x18, 0x02]
        assert_eq!(edge_wire, vec![0x08, 0x01, 0x10, 0x02, 0x18, 0x02]);
    }

    #[test]
    fn corrupt_protobuf_bytes_return_proto_decode_error() {
        // Field 2 (length-delimited string) claiming length 100 with only 2 trailing bytes.
        let corrupt = vec![0x12, 0x64, 0x41, 0x42];
        let err = decode_topology(&corrupt).expect_err("corrupt bytes must fail");
        assert!(matches!(err, PlanError::ProtoDecode(_)));
    }
}
