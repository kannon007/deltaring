//! Deterministic Kahn topological sort & linear-chain DAG validator for `PipelineTopology`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero wall-clock reads, zero `.await`.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use crate::error::PlanError;
use crate::proto::{OperatorNode, PartitionStrategy, PipelineTopology};

/// Validates a `PipelineTopology` DAG (non-empty, unique node IDs, valid edge endpoints &
/// partition strategies, acyclic, connected linear chain) and returns `(node_map, ordered_ids)`.
pub(crate) fn validate_and_order_dag(
    topology: &PipelineTopology,
) -> Result<(BTreeMap<u32, &OperatorNode>, Vec<u32>), PlanError> {
    if topology.nodes.is_empty() {
        return Err(PlanError::EmptyTopology);
    }
    if topology.nodes.len() > deltaring_state::MAX_PIPELINE_SLOTS {
        return Err(PlanError::NonLinearTopology {
            reason: format!(
                "pipeline operator count {} exceeds MAX_PIPELINE_SLOTS ({})",
                topology.nodes.len(),
                deltaring_state::MAX_PIPELINE_SLOTS
            ),
        });
    }

    let mut node_map: BTreeMap<u32, &OperatorNode> = BTreeMap::new();
    let mut in_degree: BTreeMap<u32, usize> = BTreeMap::new();
    let mut out_degree: BTreeMap<u32, usize> = BTreeMap::new();
    let mut adjacency: BTreeMap<u32, Vec<u32>> = BTreeMap::new();

    for node in &topology.nodes {
        if node_map.insert(node.node_id, node).is_some() {
            return Err(PlanError::DuplicateNodeId(node.node_id));
        }
        in_degree.insert(node.node_id, 0);
        out_degree.insert(node.node_id, 0);
        adjacency.insert(node.node_id, Vec::new());
    }

    for (edge_index, edge) in topology.edges.iter().enumerate() {
        if !node_map.contains_key(&edge.from_node_id) {
            return Err(PlanError::UnknownNodeRef {
                edge_index,
                node_id: edge.from_node_id,
            });
        }
        if !node_map.contains_key(&edge.to_node_id) {
            return Err(PlanError::UnknownNodeRef {
                edge_index,
                node_id: edge.to_node_id,
            });
        }
        if PartitionStrategy::try_from(edge.partition).is_err() {
            return Err(PlanError::InvalidPartitionStrategy {
                edge_index,
                raw_value: edge.partition,
            });
        }

        if let Some(deg) = in_degree.get_mut(&edge.to_node_id) {
            *deg += 1;
        }
        if let Some(deg) = out_degree.get_mut(&edge.from_node_id) {
            *deg += 1;
        }
        if let Some(neighbors) = adjacency.get_mut(&edge.from_node_id) {
            neighbors.push(edge.to_node_id);
        }
    }

    // Deterministic Kahn's topological sort using BTreeSet ready queue.
    let mut kahn_in_degree = in_degree.clone();
    let mut ready: BTreeSet<u32> = kahn_in_degree
        .iter()
        .filter_map(|(&id, &deg)| (deg == 0).then_some(id))
        .collect();

    let mut ordered_node_ids = Vec::with_capacity(node_map.len());
    while let Some(node_id) = ready.pop_first() {
        ordered_node_ids.push(node_id);
        if let Some(neighbors) = adjacency.get(&node_id) {
            for &next_id in neighbors {
                if let Some(deg) = kahn_in_degree.get_mut(&next_id) {
                    *deg -= 1;
                    if *deg == 0 {
                        ready.insert(next_id);
                    }
                }
            }
        }
    }

    if ordered_node_ids.len() != node_map.len() {
        return Err(PlanError::CycleDetected {
            unresolved_nodes: node_map.len() - ordered_node_ids.len(),
        });
    }

    // Enforce strict linear chain invariant for DeterministicRingRuntime.
    if node_map.len() > 1 {
        let expected_edges = node_map.len() - 1;
        if topology.edges.len() != expected_edges {
            return Err(PlanError::NonLinearTopology {
                reason: format!(
                    "linear chain of {} nodes requires {} edge(s), got {}",
                    node_map.len(),
                    expected_edges,
                    topology.edges.len()
                ),
            });
        }

        let mut roots = 0usize;
        let mut sinks = 0usize;
        for (&node_id, &in_deg) in &in_degree {
            let out_deg = out_degree[&node_id];
            if in_deg > 1 || out_deg > 1 {
                return Err(PlanError::NonLinearTopology {
                    reason: format!(
                        "node {node_id} has fan-in={in_deg}, fan-out={out_deg}; branching is unsupported"
                    ),
                });
            }
            if in_deg == 0 {
                roots += 1;
            }
            if out_deg == 0 {
                sinks += 1;
            }
        }
        if roots != 1 || sinks != 1 {
            return Err(PlanError::NonLinearTopology {
                reason: format!(
                    "expected 1 root and 1 sink for connected chain, got roots={roots}, sinks={sinks}"
                ),
            });
        }
    }

    Ok((node_map, ordered_node_ids))
}
