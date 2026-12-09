//! Unconditional declarative JSON pipeline specification compiler.
//!
//! Compiles human-authored JSON pipeline specs into deterministic `PipelineTopology` Protobuf
//! DAGs with zero DataFusion dependencies.

use serde::{Deserialize, Serialize};

use crate::dag_validate::validate_and_order_dag;
use crate::error::PlanError;
use crate::proto::{
    CartridgeSpec, ChannelEdge, OperatorNode, PartitionStrategy, PipelineTopology,
};

/// Declarative JSON pipeline specification compiled into a `PipelineTopology` Protobuf DAG.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclarativePipelineSpec {
    pub pipeline_id: u32,
    pub name: String,
    pub schema_version: u32,
    pub nodes: Vec<DeclarativeNodeSpec>,
    #[serde(default)]
    pub edges: Vec<DeclarativeEdgeSpec>,
}

/// Single operator node in a [`DeclarativePipelineSpec`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclarativeNodeSpec {
    pub node_id: u32,
    pub operator_kind: String,
    #[serde(default)]
    pub config: serde_json::Value,
    #[serde(default)]
    pub contract: Option<DeclarativeContractSpec>,
}

/// Optional grey-box contract metadata in a [`DeclarativeNodeSpec`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclarativeContractSpec {
    pub name: String,
    #[serde(default)]
    pub read_columns: Vec<String>,
    #[serde(default)]
    pub write_columns: Vec<String>,
    #[serde(default)]
    pub is_associative: bool,
    #[serde(default = "default_true")]
    pub is_deterministic: bool,
}

/// Directed edge in a [`DeclarativePipelineSpec`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclarativeEdgeSpec {
    pub from_node_id: u32,
    pub to_node_id: u32,
    #[serde(default = "default_forward")]
    pub partition: String,
}

fn default_true() -> bool {
    true
}

fn default_forward() -> String {
    "forward".to_string()
}

/// Parses and validates a declarative JSON pipeline spec into a deterministic `PipelineTopology`.
pub fn compile_json_spec(json: &str) -> Result<PipelineTopology, PlanError> {
    let spec: DeclarativePipelineSpec = serde_json::from_str(json)
        .map_err(|e| PlanError::SqlCompile(format!("invalid JSON pipeline spec: {e}")))?;

    if spec.nodes.is_empty() {
        return Err(PlanError::SqlCompile(
            "JSON pipeline spec must define at least one node".to_string(),
        ));
    }

    let mut nodes = Vec::with_capacity(spec.nodes.len());
    for node in spec.nodes {
        let config_payload = if node.config.is_null() {
            b"{}".to_vec()
        } else {
            serde_json::to_vec(&node.config).map_err(|e| {
                PlanError::SqlCompile(format!(
                    "failed to serialize config for node {}: {e}",
                    node.node_id
                ))
            })?
        };
        let contract = node.contract.map(|c| CartridgeSpec {
            name: c.name,
            read_columns: c.read_columns,
            write_columns: c.write_columns,
            is_associative: c.is_associative,
            is_deterministic: c.is_deterministic,
        });
        nodes.push(OperatorNode {
            node_id: node.node_id,
            operator_kind: node.operator_kind,
            contract,
            config_payload,
            wasm_module: None,
        });
    }

    let mut edges = Vec::with_capacity(spec.edges.len());
    for edge in spec.edges {
        let partition = match edge.partition.as_str() {
            "forward" => PartitionStrategy::Forward as i32,
            "vnode_hash" => PartitionStrategy::VnodeHash as i32,
            "broadcast" => PartitionStrategy::Broadcast as i32,
            "unspecified" => PartitionStrategy::Unspecified as i32,
            other => {
                return Err(PlanError::SqlCompile(format!(
                    "unsupported edge partition strategy '{other}' (expected forward|vnode_hash|broadcast)"
                )))
            }
        };
        edges.push(ChannelEdge {
            from_node_id: edge.from_node_id,
            to_node_id: edge.to_node_id,
            partition,
        });
    }

    let topology = PipelineTopology {
        pipeline_id: spec.pipeline_id,
        name: spec.name,
        schema_version: spec.schema_version,
        nodes,
        edges,
    };
    validate_and_order_dag(&topology)?;
    Ok(topology)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assembler::PipelineAssembler;

    #[test]
    fn declarative_json_spec_compiles_and_assembles_cleanly() {
        let json = r#"{
            "pipeline_id": 99,
            "name": "json_filter_vwap",
            "schema_version": 1,
            "nodes": [
                {
                    "node_id": 1,
                    "operator_kind": "min_volume_filter",
                    "config": { "min_volume": 5.0 },
                    "contract": {
                        "name": "min_volume_filter",
                        "read_columns": ["volume"],
                        "write_columns": [],
                        "is_associative": true,
                        "is_deterministic": true
                    }
                },
                {
                    "node_id": 2,
                    "operator_kind": "causal_vwap",
                    "config": {}
                }
            ],
            "edges": [
                {
                    "from_node_id": 1,
                    "to_node_id": 2,
                    "partition": "forward"
                }
            ]
        }"#;

        let topo = compile_json_spec(json).expect("valid json spec");
        let assembled = PipelineAssembler::with_builtins()
            .assemble(&topo)
            .expect("assembler accepts compiled json topology");
        assert_eq!(assembled.ordered_node_ids, vec![1, 2]);
        assert_eq!(assembled.contracts[0].name, "min_volume_filter");
        assert_eq!(assembled.contracts[1].name, "causal_vwap_alpha");
    }

    #[test]
    fn compile_json_spec_rejects_invalid_dag_and_schema() {
        let empty = r#"{"pipeline_id":1,"name":"e","schema_version":1,"nodes":[]}"#;
        assert!(matches!(compile_json_spec(empty), Err(PlanError::SqlCompile(_))));

        let dup_id = r#"{"pipeline_id":1,"name":"d","schema_version":1,"nodes":[
            {"node_id":1,"operator_kind":"causal_vwap"},
            {"node_id":1,"operator_kind":"causal_vwap"}
        ]}"#;
        assert!(matches!(compile_json_spec(dup_id), Err(PlanError::DuplicateNodeId(1))));

        let dangling = r#"{"pipeline_id":1,"name":"x","schema_version":1,"nodes":[
            {"node_id":1,"operator_kind":"causal_vwap"}
        ],"edges":[{"from_node_id":1,"to_node_id":99}]}"#;
        assert!(matches!(compile_json_spec(dangling), Err(PlanError::UnknownNodeRef { node_id: 99, .. })));

        let cycle = r#"{"pipeline_id":1,"name":"c","schema_version":1,"nodes":[
            {"node_id":1,"operator_kind":"causal_vwap"},
            {"node_id":2,"operator_kind":"causal_vwap"}
        ],"edges":[
            {"from_node_id":1,"to_node_id":2},
            {"from_node_id":2,"to_node_id":1}
        ]}"#;
        assert!(matches!(compile_json_spec(cycle), Err(PlanError::CycleDetected { .. })));

        let branching = r#"{"pipeline_id":1,"name":"b","schema_version":1,"nodes":[
            {"node_id":1,"operator_kind":"causal_vwap"},
            {"node_id":2,"operator_kind":"causal_vwap"},
            {"node_id":3,"operator_kind":"causal_vwap"}
        ],"edges":[
            {"from_node_id":1,"to_node_id":2},
            {"from_node_id":1,"to_node_id":3}
        ]}"#;
        assert!(matches!(compile_json_spec(branching), Err(PlanError::NonLinearTopology { .. })));

        let bad_part = r#"{"pipeline_id":1,"name":"p","schema_version":1,"nodes":[
            {"node_id":1,"operator_kind":"causal_vwap"}
        ],"edges":[{"from_node_id":1,"to_node_id":1,"partition":"random"}]}"#;
        assert!(matches!(compile_json_spec(bad_part), Err(PlanError::SqlCompile(_))));
    }
}
