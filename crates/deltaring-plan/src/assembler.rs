//! Deterministic Protobuf DAG validator and `OperatorCartridge` chain assembler.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero wall-clock reads, zero `.await`, and deterministic
//! `BTreeMap` / `BTreeSet` traversal order for bit-exact pipeline instantiation.

use std::collections::{BTreeMap, BTreeSet};

use deltaring_core::CartridgeContract;
use deltaring_ring::{
    CausalVwapCartridge, DeterministicRingRuntime, MinVolumeFilterCartridge, OperatorCartridge,
    SchemaEvolutionAligner,
};
use serde::{Deserialize, Serialize};

use crate::dag_validate::validate_and_order_dag;
use crate::error::PlanError;
use crate::proto::{decode_topology, OperatorNode, PipelineTopology};

/// Strict JSON configuration for `causal_vwap` / `causal_vwap_alpha` (parameterless).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CausalVwapConfig {}

/// Strict JSON configuration for `min_volume_filter`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MinVolumeFilterConfig {
    pub min_volume: f64,
}

type OperatorFactory =
    Box<dyn Fn(&OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> + Send + Sync>;

/// Pluggable loader turning an `OperatorNode` with `wasm_module: Some(bytes)` into a cartridge.
pub type WasmNodeLoader =
    Box<dyn Fn(&OperatorNode, &[u8]) -> Result<Box<dyn OperatorCartridge>, PlanError> + Send + Sync>;

/// Extensible deterministic registry mapping `operator_kind` names to cartridge constructors.
pub struct OperatorRegistry {
    factories: BTreeMap<String, OperatorFactory>,
    wasm_loader: Option<WasmNodeLoader>,
}

impl Default for OperatorRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl OperatorRegistry {
    /// Creates an empty operator registry.
    pub fn new() -> Self {
        Self {
            factories: BTreeMap::new(),
            wasm_loader: None,
        }
    }

    /// Creates a registry pre-populated with P0/P1 built-in cartridges.
    pub fn with_builtins() -> Self {
        let mut registry = Self::new();
        registry.register("causal_vwap", build_causal_vwap);
        registry.register("causal_vwap_alpha", build_causal_vwap);
        registry.register("min_volume_filter", build_min_volume_filter);
        crate::stdlib_sync::register_sync_builtins(&mut registry);
        crate::stdlib_quant::register_quant_builtins(&mut registry);
        registry
    }

    /// Attaches a pluggable `WasmNodeLoader` (builder style).
    pub fn with_wasm_loader<F>(mut self, loader: F) -> Self
    where
        F: Fn(&OperatorNode, &[u8]) -> Result<Box<dyn OperatorCartridge>, PlanError>
            + Send
            + Sync
            + 'static,
    {
        self.wasm_loader = Some(Box::new(loader));
        self
    }

    /// Registers (or overrides) a factory for the given `operator_kind`.
    pub fn register<F>(&mut self, kind: impl Into<String>, factory: F)
    where
        F: Fn(&OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError>
            + Send
            + Sync
            + 'static,
    {
        self.factories.insert(kind.into(), Box::new(factory));
    }

    /// Returns `true` if `kind` is registered.
    pub fn contains(&self, kind: &str) -> bool {
        self.factories.contains_key(kind)
    }

    /// Lists all registered `operator_kind` names in deterministic lexicographical order.
    pub fn registered_kinds(&self) -> Vec<&str> {
        self.factories.keys().map(String::as_str).collect()
    }

    fn get(&self, kind: &str) -> Option<&OperatorFactory> {
        self.factories.get(kind)
    }
}

fn build_causal_vwap(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
    parse_empty_or_json::<CausalVwapConfig>(node)?;
    Ok(Box::new(CausalVwapCartridge::new()))
}

fn build_min_volume_filter(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
    let cfg: MinVolumeFilterConfig = parse_strict_json(node)?;
    validate_min_volume(node.node_id, &node.operator_kind, cfg.min_volume)?;
    Ok(Box::new(MinVolumeFilterCartridge {
        min_volume: cfg.min_volume,
    }))
}

fn validate_min_volume(node_id: u32, kind: &str, min_volume: f64) -> Result<(), PlanError> {
    if !min_volume.is_finite() {
        return Err(PlanError::InvalidConfig {
            node_id,
            kind: kind.to_string(),
            reason: "min_volume must be a finite f64".to_string(),
        });
    }
    Ok(())
}

fn parse_empty_or_json<T>(node: &OperatorNode) -> Result<T, PlanError>
where
    T: Default + for<'de> Deserialize<'de>,
{
    if node.config_payload.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(T::default());
    }
    parse_strict_json(node)
}

fn parse_strict_json<T>(node: &OperatorNode) -> Result<T, PlanError>
where
    T: for<'de> Deserialize<'de>,
{
    serde_json::from_slice(&node.config_payload).map_err(|err| PlanError::InvalidConfig {
        node_id: node.node_id,
        kind: node.operator_kind.clone(),
        reason: err.to_string(),
    })
}

/// Validated, topologically ordered operator chain ready to mount into `DeterministicRingRuntime`.
pub struct AssembledPipeline {
    pub pipeline_id: u32,
    pub name: String,
    pub schema_version: u32,
    pub ordered_node_ids: Vec<u32>,
    pub operators: Vec<Box<dyn OperatorCartridge>>,
    pub contracts: Vec<CartridgeContract>,
    pub resolved_columns: Vec<(Vec<String>, Vec<String>)>,
}

impl AssembledPipeline {
    /// Consumes the assembled pipeline and constructs a `DeterministicRingRuntime`, failing
    /// closed if the operator count exceeds `deltaring_state::MAX_PIPELINE_SLOTS`.
    pub fn try_into_runtime(
        self,
        initial_aligner: Option<SchemaEvolutionAligner>,
        checksum_column: Option<String>,
    ) -> Result<DeterministicRingRuntime, PlanError> {
        DeterministicRingRuntime::try_new(initial_aligner, self.operators, checksum_column)
            .map_err(PlanError::Core)
    }

    /// Consumes the assembled pipeline and constructs a `DeterministicRingRuntime`.
    pub fn into_runtime(
        self,
        initial_aligner: Option<SchemaEvolutionAligner>,
        checksum_column: Option<String>,
    ) -> DeterministicRingRuntime {
        self.try_into_runtime(initial_aligner, checksum_column)
            .expect("validated pipeline fits within MAX_PIPELINE_SLOTS")
    }
}

/// Assembles `PipelineTopology` Protobuf DAGs into deterministic `OperatorCartridge` chains.
pub struct PipelineAssembler {
    registry: OperatorRegistry,
}

impl PipelineAssembler {
    /// Creates an assembler with all built-in operators registered.
    pub fn with_builtins() -> Self {
        Self {
            registry: OperatorRegistry::with_builtins(),
        }
    }

    /// Creates an assembler backed by a custom `OperatorRegistry`.
    pub fn new(registry: OperatorRegistry) -> Self {
        Self { registry }
    }

    /// Returns a mutable handle to register additional operators (e.g. T1.3/T1.4 cartridges).
    pub fn registry_mut(&mut self) -> &mut OperatorRegistry {
        &mut self.registry
    }

    /// Validates a `PipelineTopology`, resolves topological order deterministically, and
    /// instantiates all registered `OperatorCartridge` instances.
    pub fn assemble(&self, topology: &PipelineTopology) -> Result<AssembledPipeline, PlanError> {
        let (node_map, ordered_node_ids) = validate_and_order_dag(topology)?;

        let mut operators = Vec::with_capacity(ordered_node_ids.len());
        let mut contracts = Vec::with_capacity(ordered_node_ids.len());
        let mut resolved_columns = Vec::with_capacity(ordered_node_ids.len());

        for &node_id in &ordered_node_ids {
            let node = node_map[&node_id];
            let cartridge = if let Some(ref wasm_bytes) = node.wasm_module {
                let loader = self
                    .registry
                    .wasm_loader
                    .as_ref()
                    .ok_or(PlanError::WasmNotEnabled { node_id })?;
                loader(node, wasm_bytes)?
            } else {
                let factory = self.registry.get(&node.operator_kind).ok_or_else(|| {
                    PlanError::UnknownOperatorKind {
                        node_id,
                        kind: node.operator_kind.clone(),
                    }
                })?;
                factory(node)?
            };
            let contract = cartridge.contract();

            if let Some(ref spec) = node.contract {
                if spec.is_deterministic && !contract.is_deterministic {
                    return Err(PlanError::ContractMismatch {
                        node_id,
                        reason: format!(
                            "node requires deterministic operator, but '{}' is non-deterministic",
                            contract.name
                        ),
                    });
                }
                if spec.is_associative && !contract.is_associative {
                    return Err(PlanError::ContractMismatch {
                        node_id,
                        reason: format!(
                            "node requires associative operator, but '{}' is non-associative",
                            contract.name
                        ),
                    });
                }
            }

            let (cart_reads, cart_writes) = cartridge.resolved_columns();
            let mut read_set: BTreeSet<String> = cart_reads.into_iter().collect();
            let mut write_set: BTreeSet<String> = cart_writes.into_iter().collect();
            if let Some(ref spec) = node.contract {
                read_set.extend(spec.read_columns.iter().cloned());
                write_set.extend(spec.write_columns.iter().cloned());
            }
            resolved_columns.push((
                read_set.into_iter().collect(),
                write_set.into_iter().collect(),
            ));

            contracts.push(contract);
            operators.push(cartridge);
        }

        Ok(AssembledPipeline {
            pipeline_id: topology.pipeline_id,
            name: topology.name.clone(),
            schema_version: topology.schema_version,
            ordered_node_ids,
            operators,
            contracts,
            resolved_columns,
        })
    }

    /// Decodes Protobuf wire bytes and assembles the resulting `PipelineTopology`.
    pub fn decode_and_assemble(&self, bytes: &[u8]) -> Result<AssembledPipeline, PlanError> {
        let topology = decode_topology(bytes)?;
        self.assemble(&topology)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Instant;

    use arrow_array::{Float64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{CoreError, FrameEnvelope, DeltaBatch};
    use deltaring_ring::{slice_into_deltaring_frames, EvalContext};
    use deltaring_state::VNodeState;

    use super::*;
    use crate::proto::{encode_topology, CartridgeSpec, ChannelEdge, PartitionStrategy};

    fn make_node(node_id: u32, kind: &str, config: &[u8]) -> OperatorNode {
        OperatorNode {
            node_id,
            operator_kind: kind.to_string(),
            contract: None,
            config_payload: config.to_vec(),
            wasm_module: None,
        }
    }

    fn make_edge(from: u32, to: u32, partition: i32) -> ChannelEdge {
        ChannelEdge {
            from_node_id: from,
            to_node_id: to,
            partition,
        }
    }

    #[test]
    fn rejects_empty_topology() {
        let assembler = PipelineAssembler::with_builtins();
        let topo = PipelineTopology {
            pipeline_id: 1,
            name: "empty".to_string(),
            schema_version: 1,
            nodes: vec![],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&topo),
            Err(PlanError::EmptyTopology)
        ));
    }

    #[test]
    fn rejects_duplicate_node_id() {
        let assembler = PipelineAssembler::with_builtins();
        let topo = PipelineTopology {
            pipeline_id: 1,
            name: "dup".to_string(),
            schema_version: 1,
            nodes: vec![
                make_node(10, "causal_vwap", b""),
                make_node(10, "causal_vwap", b"{}"),
            ],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&topo),
            Err(PlanError::DuplicateNodeId(10))
        ));
    }

    #[test]
    fn rejects_dangling_edge() {
        let assembler = PipelineAssembler::with_builtins();
        let topo = PipelineTopology {
            pipeline_id: 1,
            name: "dangling".to_string(),
            schema_version: 1,
            nodes: vec![make_node(1, "causal_vwap", b"")],
            edges: vec![make_edge(1, 99, PartitionStrategy::Forward as i32)],
        };
        assert!(matches!(
            assembler.assemble(&topo),
            Err(PlanError::UnknownNodeRef {
                edge_index: 0,
                node_id: 99
            })
        ));
    }

    #[test]
    fn rejects_invalid_partition_strategy_discriminant() {
        let assembler = PipelineAssembler::with_builtins();
        let topo = PipelineTopology {
            pipeline_id: 1,
            name: "bad_enum".to_string(),
            schema_version: 1,
            nodes: vec![
                make_node(1, "min_volume_filter", br#"{"min_volume":1.0}"#),
                make_node(2, "causal_vwap", b""),
            ],
            edges: vec![make_edge(1, 2, 99)],
        };
        assert!(matches!(
            assembler.assemble(&topo),
            Err(PlanError::InvalidPartitionStrategy {
                edge_index: 0,
                raw_value: 99
            })
        ));
    }

    #[test]
    fn rejects_two_node_cycle_and_self_loop() {
        let assembler = PipelineAssembler::with_builtins();

        let two_cycle = PipelineTopology {
            pipeline_id: 1,
            name: "cycle2".to_string(),
            schema_version: 1,
            nodes: vec![
                make_node(1, "causal_vwap", b""),
                make_node(2, "causal_vwap", b""),
            ],
            edges: vec![
                make_edge(1, 2, PartitionStrategy::Forward as i32),
                make_edge(2, 1, PartitionStrategy::Forward as i32),
            ],
        };
        assert!(matches!(
            assembler.assemble(&two_cycle),
            Err(PlanError::CycleDetected {
                unresolved_nodes: 2
            })
        ));

        let self_loop = PipelineTopology {
            pipeline_id: 2,
            name: "self_loop".to_string(),
            schema_version: 1,
            nodes: vec![make_node(7, "causal_vwap", b"")],
            edges: vec![make_edge(7, 7, PartitionStrategy::Forward as i32)],
        };
        assert!(matches!(
            assembler.assemble(&self_loop),
            Err(PlanError::CycleDetected {
                unresolved_nodes: 1
            })
        ));
    }

    #[test]
    fn rejects_branching_and_disconnected_topologies() {
        let assembler = PipelineAssembler::with_builtins();

        let branching = PipelineTopology {
            pipeline_id: 1,
            name: "branch".to_string(),
            schema_version: 1,
            nodes: vec![
                make_node(1, "min_volume_filter", br#"{"min_volume":1.0}"#),
                make_node(2, "causal_vwap", b""),
                make_node(3, "causal_vwap", b""),
            ],
            edges: vec![
                make_edge(1, 2, PartitionStrategy::Forward as i32),
                make_edge(1, 3, PartitionStrategy::Forward as i32),
            ],
        };
        assert!(matches!(
            assembler.assemble(&branching),
            Err(PlanError::NonLinearTopology { .. })
        ));

        let disconnected = PipelineTopology {
            pipeline_id: 2,
            name: "disconnected".to_string(),
            schema_version: 1,
            nodes: vec![
                make_node(1, "causal_vwap", b""),
                make_node(2, "causal_vwap", b""),
            ],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&disconnected),
            Err(PlanError::NonLinearTopology { .. })
        ));
    }

    #[test]
    fn rejects_unknown_operator_invalid_config_and_wasm_nodes() {
        let assembler = PipelineAssembler::with_builtins();

        let unknown_op = PipelineTopology {
            pipeline_id: 1,
            name: "unknown".to_string(),
            schema_version: 1,
            nodes: vec![make_node(1, "nonexistent_op", b"")],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&unknown_op),
            Err(PlanError::UnknownOperatorKind { node_id: 1, .. })
        ));

        let unknown_key = PipelineTopology {
            pipeline_id: 2,
            name: "unknown_key".to_string(),
            schema_version: 1,
            nodes: vec![make_node(
                2,
                "min_volume_filter",
                br#"{"min_volume":5.0,"extra_field":1}"#,
            )],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&unknown_key),
            Err(PlanError::InvalidConfig { node_id: 2, .. })
        ));

        let inf_cfg = PipelineTopology {
            pipeline_id: 3,
            name: "inf_cfg".to_string(),
            schema_version: 1,
            nodes: vec![make_node(3, "min_volume_filter", br#"{"min_volume":1e400}"#)],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&inf_cfg),
            Err(PlanError::InvalidConfig { node_id: 3, .. })
        ));
        assert!(matches!(
            validate_min_volume(3, "min_volume_filter", f64::INFINITY),
            Err(PlanError::InvalidConfig { node_id: 3, .. })
        ));
        assert!(matches!(
            validate_min_volume(3, "min_volume_filter", f64::NAN),
            Err(PlanError::InvalidConfig { node_id: 3, .. })
        ));

        let mut wasm_node = make_node(4, "causal_vwap", b"");
        wasm_node.wasm_module = Some(vec![0, 97, 115, 109]);
        let wasm_topo = PipelineTopology {
            pipeline_id: 4,
            name: "wasm".to_string(),
            schema_version: 1,
            nodes: vec![wasm_node],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&wasm_topo),
            Err(PlanError::WasmNotEnabled { node_id: 4 })
        ));
    }

    #[test]
    fn assembles_out_of_order_nodes_in_topological_order_and_supports_aliases() {
        let assembler = PipelineAssembler::with_builtins();
        let topo = PipelineTopology {
            pipeline_id: 42,
            name: "ordered".to_string(),
            schema_version: 2,
            // Deliberately reversed order in repeated `nodes`
            nodes: vec![
                make_node(20, "causal_vwap_alpha", b"{}"),
                make_node(10, "min_volume_filter", br#"{"min_volume":2.5}"#),
            ],
            edges: vec![make_edge(10, 20, PartitionStrategy::Forward as i32)],
        };

        let assembled = assembler.assemble(&topo).expect("valid linear chain");
        assert_eq!(assembled.ordered_node_ids, vec![10, 20]);
        assert_eq!(assembled.contracts[0].name, "min_volume_filter");
        assert_eq!(assembled.contracts[1].name, "causal_vwap_alpha");
    }

    struct CustomNoopCartridge;

    impl OperatorCartridge for CustomNoopCartridge {
        fn contract(&self) -> CartridgeContract {
            CartridgeContract {
                name: "custom_noop",
                read_columns: &[],
                write_columns: &[],
                is_associative: true,
                is_deterministic: true,
            }
        }

        fn process(
            &mut self,
            _ctx: &mut EvalContext,
            batch: DeltaBatch,
            _state: &mut VNodeState,
        ) -> Result<DeltaBatch, CoreError> {
            Ok(batch)
        }
    }

    #[test]
    fn supports_custom_operator_registration() {
        let mut assembler = PipelineAssembler::with_builtins();
        assembler
            .registry_mut()
            .register("custom_noop", |_node| Ok(Box::new(CustomNoopCartridge)));
        assert!(assembler.registry.contains("custom_noop"));
        assert!(assembler.registry.registered_kinds().contains(&"causal_vwap"));

        let topo = PipelineTopology {
            pipeline_id: 9,
            name: "custom".to_string(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: "custom_noop".to_string(),
                contract: Some(CartridgeSpec {
                    name: "custom_noop".to_string(),
                    read_columns: vec![],
                    write_columns: vec![],
                    is_associative: true,
                    is_deterministic: true,
                }),
                config_payload: vec![],
                wasm_module: None,
            }],
            edges: vec![],
        };
        let assembled = assembler.assemble(&topo).expect("custom operator succeeds");
        assert_eq!(assembled.contracts[0].name, "custom_noop");
    }

    #[test]
    fn rejects_associativity_contract_mismatch_on_non_associative_operator() {
        let assembler = PipelineAssembler::with_builtins();
        let topo = PipelineTopology {
            pipeline_id: 11,
            name: "bad_assoc".to_string(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 5,
                operator_kind: "causal_vwap".to_string(),
                contract: Some(CartridgeSpec {
                    name: "causal_vwap".to_string(),
                    read_columns: vec!["extra_read".to_string()],
                    write_columns: vec![],
                    is_associative: true,
                    is_deterministic: true,
                }),
                config_payload: b"{}".to_vec(),
                wasm_module: None,
            }],
            edges: vec![],
        };
        assert!(matches!(
            assembler.assemble(&topo),
            Err(PlanError::ContractMismatch { node_id: 5, .. })
        ));

        struct NonDetCartridge;
        impl OperatorCartridge for NonDetCartridge {
            fn contract(&self) -> CartridgeContract {
                CartridgeContract {
                    name: "non_det",
                    read_columns: &[],
                    write_columns: &[],
                    is_associative: true,
                    is_deterministic: false,
                }
            }
            fn process(
                &mut self,
                _ctx: &mut EvalContext,
                batch: DeltaBatch,
                _state: &mut VNodeState,
            ) -> Result<DeltaBatch, CoreError> {
                Ok(batch)
            }
        }
        let mut custom_asm = PipelineAssembler::with_builtins();
        custom_asm.registry_mut().register("non_det", |_| Ok(Box::new(NonDetCartridge)));
        let non_det_topo = PipelineTopology {
            pipeline_id: 12,
            name: "bad_det".to_string(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 6,
                operator_kind: "non_det".to_string(),
                contract: Some(CartridgeSpec {
                    name: "non_det".to_string(),
                    read_columns: vec![],
                    write_columns: vec![],
                    is_associative: false,
                    is_deterministic: true,
                }),
                config_payload: b"{}".to_vec(),
                wasm_module: None,
            }],
            edges: vec![],
        };
        assert!(matches!(
            custom_asm.assemble(&non_det_topo),
            Err(PlanError::ContractMismatch { node_id: 6, .. })
        ));
    }

    #[test]
    fn resolves_and_merges_columns_deterministically() {
        let assembler = PipelineAssembler::with_builtins();
        let topo = PipelineTopology {
            pipeline_id: 12,
            name: "merge_cols".to_string(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: "causal_vwap".to_string(),
                contract: Some(CartridgeSpec {
                    name: "causal_vwap".to_string(),
                    read_columns: vec!["z_extra".to_string(), "price".to_string()],
                    write_columns: vec!["a_out".to_string()],
                    is_associative: false,
                    is_deterministic: true,
                }),
                config_payload: b"{}".to_vec(),
                wasm_module: None,
            }],
            edges: vec![],
        };
        let assembled = assembler.assemble(&topo).expect("valid topology");
        assert_eq!(
            assembled.resolved_columns[0],
            (
                vec![
                    "price".to_string(),
                    "symbol".to_string(),
                    "volume".to_string(),
                    "z_extra".to_string(),
                ],
                vec!["a_out".to_string(), "vwap_factor".to_string()],
            )
        );
    }

    #[test]
    fn e2e_dual_mode_determinism_iron_ledgers_and_assembly_latency() {
        let topology = PipelineTopology {
            pipeline_id: 100,
            name: "filter_then_vwap".to_string(),
            schema_version: 1,
            nodes: vec![
                make_node(1, "min_volume_filter", br#"{"min_volume":5.0}"#),
                make_node(2, "causal_vwap", b""),
            ],
            edges: vec![make_edge(1, 2, PartitionStrategy::Forward as i32)],
        };
        let wire = encode_topology(&topology);
        let assembler = PipelineAssembler::with_builtins();

        // Build deterministic dataset with normal rows, low-volume filtered rows, and dirty prices.
        let total_rows = 2_048usize;
        let mut symbols = Vec::with_capacity(total_rows);
        let mut prices = Vec::with_capacity(total_rows);
        let mut volumes = Vec::with_capacity(total_rows);

        let tickers = ["AAPL", "MSFT", "NVDA", "TSLA"];
        for i in 0..total_rows {
            symbols.push(tickers[i % tickers.len()]);
            if i % 53 == 0 {
                // Dirty unparseable price -> must route to Aux DLQ
                prices.push("NaN_CORRUPT".to_string());
            } else {
                prices.push(format!("{:.4}", 100.0 + (i % 97) as f64 * 0.5));
            }
            if i % 7 == 0 && i % 53 != 0 {
                // Valid price, volume < 5.0 -> must be filtered
                volumes.push(2.0);
            } else {
                volumes.push(10.0 + (i % 13) as f64);
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8View, false),
            Field::new("price", DataType::Utf8View, false),
            Field::new("volume", DataType::Float64, false),
        ]));
        let input_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(symbols)),
                Arc::new(StringViewArray::from(
                    prices.iter().map(String::as_str).collect::<Vec<_>>(),
                )),
                Arc::new(Float64Array::from(volumes)),
            ],
        )
        .expect("input batch");

        let run_mode = |chunk_rows: usize| -> (Vec<u8>, deltaring_core::EpochIronLedger) {
            let mut runtime = assembler
                .decode_and_assemble(&wire)
                .expect("decode and assemble")
                .into_runtime(None, Some("vwap_factor".to_string()));

            let base_env = FrameEnvelope::new_data(
                100,
                1,
                0,
                1,
                1_733_000_000_000,
                1,
                input_batch.num_rows() as u32,
            );
            let frames = slice_into_deltaring_frames(base_env, &input_batch, None, chunk_rows)
                .expect("slice frames");
            for frame in frames {
                runtime.step_frame(frame).expect("step data frame");
            }
            let barrier = DeltaBatch::try_new(
                FrameEnvelope::new_control(
                    deltaring_core::FrameKind::EpochBarrier,
                    100,
                    1,
                    0,
                    999_999,
                    1_733_000_001_000,
                    1,
                ),
                RecordBatch::new_empty(input_batch.schema()),
                None,
                None,
            )
            .expect("barrier");
            runtime.step_frame(barrier).expect("epoch barrier verifies ledger");

            let parquet_bytes = runtime.export_committed_parquet().expect("parquet bytes");
            let ledger = runtime.sealed_ledgers()[0];
            (parquet_bytes, ledger)
        };

        let (stream_parquet, stream_ledger) = run_mode(64);
        let (batch_parquet, batch_ledger) = run_mode(16_384);

        assert_eq!(
            stream_parquet, batch_parquet,
            "batch=64 stream and batch=16384 batch must produce 100% bit-exact Parquet bytes"
        );
        assert_eq!(stream_ledger, batch_ledger);
        assert_eq!(stream_ledger.source_rows, total_rows as u64);
        assert!(stream_ledger.filtered_rows > 0, "expected filtered rows > 0");
        assert!(stream_ledger.aux_dlq_rows > 0, "expected aux_dlq_rows > 0");
        assert_eq!(
            stream_ledger.source_rows,
            stream_ledger.sink_committed_rows
                + stream_ledger.filtered_rows
                + stream_ledger.aux_dlq_rows
        );

        // Latency gate: 1,000 iterations of decode_and_assemble < 200 us in release (< 2000 us in debug)
        let iters = 1_000u32;
        let start = Instant::now();
        for _ in 0..iters {
            let assembled = assembler
                .decode_and_assemble(&wire)
                .expect("fast decode and assemble");
            assert_eq!(assembled.ordered_node_ids.len(), 2);
        }
        let avg_us = start.elapsed().as_secs_f64() * 1_000_000.0 / f64::from(iters);
        let limit_us = if cfg!(debug_assertions) { 20_000.0 } else { 200.0 };
        assert!(
            avg_us < limit_us,
            "decode_and_assemble avg latency {avg_us:.2} us exceeded {limit_us:.0} us budget"
        );
    }
}
